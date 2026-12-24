# Catatan perubahan Vega

## 2026-12-24: feed Bitget v2 dicoba lalu dikembalikan ke SBE

- Ditambahkan feed `bitget-v2` (JSON publik, channel `books1`, maksimum 49 simbol per koneksi, maksimum 90 koneksi).
- Hasil uji di server (jam 02-04 UTC):

| Ukuran | SBE (`bitget`) | v2 (`bitget-v2`) |
|---|---|---|
| Simbol unik per jam | 1.300-3.630 | sekitar 552 |
| lag p99 (recv_us - ev_us) | 315-537 ms | 43-50 ms |

- Keputusan: kembali ke `--feed bitget` karena semua simbol harus terekam. Kode `bitget-v2` tetap ada tetapi tidak aktif.
- Dampak data: simbol Bitget yang jarang bergerak tidak lengkap sejak 2026-12-24 01:42 UTC sampai service direstart ke SBE.
- Penyebab v2 hanya mengalirkan sebagian simbol belum diketahui. Server tidak mengirim pesan error.

## 2026-12-23: pengukuran latensi

- Status collector menampilkan `parse_med`, `parse_p99`, `parse_max` (waktu parse per pesan).
- Bitget SBE menampilkan baris `split:`:
  - `bursa` = `sts - ts`, waktu di dalam Bitget.
  - `jaringan` = `recv_us - sts`, jaringan sampai selesai parse.
- `lat_probe` hanya membaca bagian log yang baru. Jeda baca bawaan 2 ms.
- Hasil: ekor lag Bitget (bursa p99 sekitar 400-500 ms) berasal dari sisi Bitget. Menambah koneksi dari 12 menjadi 24 tidak mengubahnya.

## 2026-12-22: log event biner menggantikan SQLite

### Alur

    bursa (WebSocket) -> antrean per koneksi -> thread pump
      -> siaran TCP 127.0.0.1 (9510 binance, 9511 bybit, 9512 okx, 9513 bitget)
      -> log biner per jam: data/<bursa>/log/ev-YYYYMMDDHH-NNN.evl
      -> exporter tiap jam: data/<bursa>/events/date=YYYY-MM-DD/hour=HH/part-N.parquet

### Yang berubah

- SQLite `hot.db` dan `hot_store.hpp` dihapus.
- Data yang disimpan adalah setiap perubahan best bid/ask, bukan snapshot per detik.
- Kolom Parquet: `recv_us, ev_us, symbol, bid_px, ask_px, bid_qty, ask_qty, flags`. Harga dan qty berskala 1e-8, waktu dalam mikrodetik.
- `flags & 255`: 0 quote, 1 koneksi naik, 2 koneksi turun, 3 event terbuang, 4 keyframe. `flags >> 8` = nomor koneksi.
- Keyframe ditulis tiap jam untuk simbol yang pernah mendapat update sejak proses berjalan.
- Opsi collector `--db`, `--live-port`, dan `--sample-delay-ms` tidak dipakai lagi.
- Alat baru: `evlog` (baca log biner) dan `tools/tail.py` (gabungkan Parquet dengan jam berjalan).

### Sifat yang perlu diketahui

- Event terlihat di log paling lambat sekitar 53 ms (jeda flush 50 ms). Jalur TCP sekitar 0,3 ms (median).
- `fdatasync` sekali per detik.
- Model live memakai jalur TCP. Untuk keputusan dan backtest gunakan `recv_us`.
- Parquet disimpan 7 hari (`--keep-days 7`).

## Operasi

Ganti feed Bitget (`bitget` atau `bitget-v2`):

    sudo sed -i '/^VEGA_ARGS=/ s/--feed [a-z0-9-]*/--feed bitget/' /etc/vega/bitget.env
    sudo systemctl restart vega-collector@bitget

Hitung koneksi hidup hanya dari proses yang sedang berjalan:

    P=$(systemctl show -p MainPID --value vega-collector@bitget)
    journalctl _PID=$P --since "-1min" --no-pager | grep "UP syms" | sed -E 's/.*(conn[0-9]+) UP.*/\1/' | sort -u | wc -l

Berkas `/etc/vega/*.env` berisi API key. Jangan ditampilkan penuh, disalin, atau dimasukkan ke git.

## Belum selesai

- Batas memori unit exporter di server (1,5 GB pada pemeriksaan 23 Desember) lebih kecil dari `--mem-mb 2000`. `tools/install-native.sh` di repo sudah menetapkan 2500 MB, sehingga unit di server perlu dipasang ulang.
- `pairs_scan.py` belum disesuaikan dengan data event.
- Belum ada salinan data di luar VPS.
