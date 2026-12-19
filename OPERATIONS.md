# Vega: panduan operasional

Dokumen ini untuk pekerjaan harian: cek kesehatan, restart, reset data, dan pemecahan masalah.
Gambaran sistem dan opsi ada di [README](../README.md).

## Ringkasan sistem

| Komponen | Jalan sebagai | Kapan |
|---|---|---|
| `vega-collector@<bursa>` | service tetap | terus-menerus, `Restart=always` |
| `vega-export@<bursa>` | timer | tiap jam (binance :05, bybit :20, okx :30, bitget :40) |
| `vega-compact@<bursa>` | timer | harian 03:00, 03:30, 04:00, 04:30 UTC |

Alur data: bursa, collector, `hot.db` (SQLite), ekspor jam ke `hour=HH`, pemadatan harian ke `day-NNN.parquet`.
Ekspor dan pemadatan memakai `flock` di `data/.export.lock`, jadi tidak pernah berjalan bersamaan.

Semua perintah `systemctl` dan `journalctl` memakai `sudo` bila dijalankan sebagai user biasa.
Gunakan `sudo bash -c "..."` untuk perintah yang memakai glob ke `/etc/vega/*.env`, karena folder itu hanya bisa dibaca root.

## Cek kesehatan

```bash
for ex in binance bybit okx bitget; do
  printf '%-8s %s NRestarts=%s sejak=%s\n' "$ex" \
    "$(systemctl is-active vega-collector@$ex)" \
    "$(systemctl show vega-collector@$ex -p NRestarts --value)" \
    "$(systemctl show vega-collector@$ex -p ActiveEnterTimestamp --value)"
done
systemctl list-timers 'vega-export@*' 'vega-compact@*' --no-pager
sudo journalctl -u 'vega-collector@*' --since "-15min" --no-pager | grep -E 'GAP|fatal|WARN' || echo "bersih"
sudo journalctl -u 'vega-export@*' --since "-2hours" --no-pager | grep -E 'exported|fatal|memory peak|swap'
du -sh ~/vega/data/*/hot.db* ~/vega/data/*/parquet 2>/dev/null
df -h /
free -h
```

Tanda sehat:

1. Keempat collector `active` dan `NRestarts=0`.
2. Tidak ada `fatal`. `GAP` hanya muncul tepat setelah restart.
3. Baris `exported ...` muncul tiap jam untuk tiap bursa, dengan `memory peak` di bawah `MemoryMax` (1500M) dan tanpa `swap`.
4. `hot.db` stabil, tidak tumbuh terus. Ukuran `hot.db-wal` di bawah sekitar 20 MB.
5. Setelah 04:30 UTC, hari kemarin hanya berisi `day-*.parquet` tanpa folder `hour=`.

Cek isi data:

```bash
python3 - <<'PY'
import sqlite3, time
now = time.time()
for ex in ("binance", "bybit", "okx", "bitget"):
    c = sqlite3.connect(f"file:/home/rocky/vega/data/{ex}/hot.db?mode=ro", uri=True, timeout=10)
    n, mn, mx, ds = c.execute("select count(*), min(ts), max(ts), count(distinct ts) from ticks").fetchone()
    if not n:
        print(ex, "kosong")
        continue
    sy = c.execute("select count(*) from ticks where ts=?", (mx,)).fetchone()[0]
    g = c.execute("select count(*) from gaps").fetchone()[0]
    print(f"{ex:8s} rows={n:>11,} detik_hilang={(mx - mn) // 10**9 + 1 - ds:>3} simbol_terakhir={sy:>5} umur={now - mx / 1e9:5.2f}s gaps={g}")
PY
```

Jumlah simbol per detik yang normal: binance sekitar 1393, bybit 492, okx 1247, bitget 3634. Jumlah koneksi WebSocket `up`: 3, 3, 5, dan sekitar 3 sampai 15.

## Restart

```bash
sudo systemctl restart vega-collector@bybit
sudo systemctl restart vega-collector@binance vega-collector@bybit vega-collector@okx vega-collector@bitget
```

Restart menghasilkan satu baris `GAP` sepanjang downtime. Data sebelum dan sesudahnya aman.

## Hentikan dan nyalakan semuanya

```bash
sudo bash -s <<'EOF'
set -euo pipefail
systemctl stop 'vega-compact@*.timer' 'vega-export@*.timer'
systemctl stop 'vega-compact@*.service' 'vega-export@*.service' 'vega-collector@*.service' || true
pkill -x collector || true
pkill -x exporter || true
sleep 3
pgrep -a -x 'collector|exporter' && exit 1
systemctl reset-failed || true
systemctl start vega-collector@binance vega-collector@bybit vega-collector@okx vega-collector@bitget
systemctl start vega-export@binance.timer vega-export@bybit.timer vega-export@okx.timer vega-export@bitget.timer
systemctl start vega-compact@binance.timer vega-compact@bybit.timer vega-compact@okx.timer vega-compact@bitget.timer
EOF
```

Aktifkan permanen (hidup lagi setelah reboot) dengan `systemctl enable --now` untuk unit dan timer yang sama.

## Reset total (hapus semua data)

**Permanen.** Menghapus `hot.db` dan semua Parquet semua bursa.

```bash
sudo bash -s <<'EOF'
set -euo pipefail
D=/home/rocky/vega/data
systemctl stop 'vega-compact@*.timer' 'vega-export@*.timer'
systemctl stop 'vega-compact@*.service' 'vega-export@*.service' 'vega-collector@*.service' || true
pkill -x collector || true
pkill -x exporter || true
sleep 3
for ex in binance bybit okx bitget; do
  rm -f "$D/$ex"/hot.db "$D/$ex"/hot.db-wal "$D/$ex"/hot.db-shm
  rm -rf "$D/$ex/parquet"
done
rm -rf "$D"/tmp/duck
mkdir -p "$D"/binance "$D"/bybit "$D"/okx "$D"/bitget "$D"/tmp/duck
chown -R rocky:rocky "$D"
restorecon -RF "$D" || true
systemctl reset-failed || true
systemctl start vega-collector@binance vega-collector@bybit vega-collector@okx vega-collector@bitget
systemctl start vega-export@binance.timer vega-export@bybit.timer vega-export@okx.timer vega-export@bitget.timer
systemctl start vega-compact@binance.timer vega-compact@bybit.timer vega-compact@okx.timer vega-compact@bitget.timer
EOF
```

Aturan penting: **jangan menghapus folder `data/` itu sendiri** (`rm -rf data`). Collector butuh `data/<bursa>/` dan `data/tmp/duck/`
dengan pemilik dan label SELinux yang benar. Tanpa itu muncul `fatal: sqlite open: unable to open database file` dan unit crash-loop.
Bila sudah terlanjur, perbaiki dengan:

```bash
cd ~/vega
sudo bash tools/install-native.sh
D=/home/rocky/vega/data
sudo mkdir -p $D/binance $D/bybit $D/okx $D/bitget $D/tmp/duck
sudo chown -R rocky:rocky $D
sudo restorecon -RF $D
sudo systemctl reset-failed
sudo systemctl restart vega-collector@binance vega-collector@bybit vega-collector@okx vega-collector@bitget
```

Setelah reset: Parquet pertama muncul sekitar jam berikutnya (jam penuh ditambah `--grace-sec` 120 detik), sesuai menit ekspor tiap bursa.
Pemadatan pertama yang bermakna baru terjadi setelah satu hari UTC lengkap.

## Memasang unit pemadatan

Unit dan timer `vega-compact@` belum dipasang oleh `install-native.sh`. Pasang sekali:

```bash
sudo bash -s <<'EOF'
set -euo pipefail
U=$(systemctl show vega-export@binance.service -p User --value)
G=$(systemctl show vega-export@binance.service -p Group --value)
{
echo "[Unit]"
echo "Description=Vega pemadatan harian Parquet (%i)"
echo
echo "[Service]"
echo "Type=oneshot"
[ -n "$U" ] && echo "User=$U"
[ -n "$G" ] && echo "Group=$G"
echo "EnvironmentFile=/etc/vega/%i.env"
echo "Environment=LD_LIBRARY_PATH=/opt/vega/lib HOME=/home/rocky/vega/data"
echo "ExecStart=/usr/bin/flock /home/rocky/vega/data/.export.lock /opt/vega/bin/exporter \$EXPORT_ARGS --compact-day --compact-rows 10000000"
echo "Nice=10"
echo "MemoryMax=1500M"
echo "TimeoutStartSec=6h"
} > /etc/systemd/system/vega-compact@.service

i=0
for ex in binance bybit okx bitget; do
  t=$(printf '%02d:%02d:00' $((3 + i/2)) $(( (i%2)*30 )))
  cat > /etc/systemd/system/vega-compact@$ex.timer <<UNIT
[Unit]
Description=Jadwal pemadatan harian Parquet ($ex)

[Timer]
OnCalendar=*-*-* $t
Persistent=true
RandomizedDelaySec=0

[Install]
WantedBy=timers.target
UNIT
  i=$((i+1))
done
systemctl daemon-reload
systemctl enable --now vega-compact@binance.timer vega-compact@bybit.timer vega-compact@okx.timer vega-compact@bitget.timer
EOF
```

Untuk menjalankan sekarang pada satu bursa: `sudo systemctl start vega-compact@bybit.service`.
Hasil yang benar: baris `compacted ... N baris`, dan hari itu hanya berisi `day-000.parquet` dan seterusnya.

## Pasang ulang setelah build baru

```bash
cd ~/vega
git pull --ff-only origin native
cmake --build build -j2
strings build/exporter | grep -E 'compact-day|compact-rows'
sudo install -m 755 build/exporter /opt/vega/bin/exporter.new
sudo mv -f /opt/vega/bin/exporter.new /opt/vega/bin/exporter
sudo restorecon -F /opt/vega/bin/exporter
```

Bila yang berubah `collector`, jalankan `sudo bash tools/install-native.sh` lalu restart collector (menghasilkan satu `GAP`).
Bila `cmake --build` hanya mencetak `Built target` tanpa baris `Building CXX`, tidak ada yang dikompilasi: pastikan `git pull` sudah mengambil commit barunya.

Setelah mengubah unit atau override, selalu `sudo systemctl daemon-reload`.
Memasang ulang override timer ekspor (stagger dan interval 1 jam): `sudo bash tools/install-overrides.sh --enable`.

## Konfigurasi

Argumen ekspor ada di `/etc/vega/<bursa>.env` pada baris `EXPORT_ARGS=`. Nilai terpasang:

```
--keep-days 0 --mem-mb 800 --threads 2 --shard-rows 1000000
```

Ubah semua bursa sekaligus (lalu tidak perlu restart collector):

```bash
sudo bash -c "sed -i -E '/^EXPORT_ARGS=/ s/--mem-mb [0-9]+/--mem-mb 800/' /etc/vega/*.env; grep -h '^EXPORT_ARGS=' /etc/vega/*.env"
```

Panduan:

- `--keep-days 0` berarti arsip Parquet tidak pernah dihapus. Angka lebih dari 0 menghapus **partisi Parquet** lama. Nilai ini tidak memengaruhi `hot.db`.
- `--shard-rows` lebih kecil berarti memori ekspor lebih rendah tetapi file per jam lebih banyak. Pemadatan harian merapikan jumlah file itu.
- Batas memori unit (`MemoryMax=1500M`) harus di atas `--mem-mb` ditambah overhead. Puncak yang tercatat: 480 sampai 870 MB pada kondisi normal.

## Log

```bash
journalctl -u vega-collector@bybit -f
sudo journalctl -u 'vega-export@*' --since today | grep exported
sudo journalctl -u 'vega-compact@*' --since today | grep -E 'compacted|gagal|fatal'
```

Membersihkan journal tidak memengaruhi data. `hot.db` dan Parquet disimpan terpisah dari journal.
Journal tidak bisa dihapus per unit atau per baris. `sudo journalctl --rotate && sudo journalctl --vacuum-time=1s` menghapus **semua** log lama,
termasuk riwayat `exported` dan `memory peak`. Simpan dulu bila perlu:

```bash
sudo journalctl -u 'vega-export@*' --no-pager > ~/vega/export-history.log
```

Perintah yang membaca log (seperti hitungan `koneksi up`) bisa menunjukkan 0 sebentar setelah vacuum. Itu bukan tanda collector bermasalah.
Saat mencari error sesudah perbaikan, pakai `--since "HH:MM"` supaya baris lama sebelum perbaikan tidak ikut.

## Pemecahan masalah

| Gejala | Penyebab umum | Tindakan |
|---|---|---|
| `fatal: sqlite open: unable to open database file`, `NRestarts` naik | folder `data/<bursa>` tidak ada atau pemilik/label salah, biasanya setelah `rm -rf data` | langkah perbaikan di bagian Reset total |
| `GAP` besar (puluhan ribu detik) di awal | `hot.db` lama menyimpan `ts` terakhir, collector baru menyala jauh sesudahnya | wajar bila memang mati selama itu. Kalau data memang sudah dikosongkan, pastikan `hot.db` ikut terhapus |
| `GAP` setelah restart | downtime collector | normal |
| Parquet kosong atau folder `parquet` belum ada | belum ada jam penuh. Ekspor menunggu jam penuh ditambah 120 detik | tunggu jam berikutnya |
| Ekspor selesai instan tanpa baris `exported` | tidak ada jam yang layak diekspor | normal pada jam-jam pertama setelah reset |
| `vega-export@*` mati dengan `status=15/TERM` | dihentikan oleh `systemctl stop` saat restart atau reset | normal, bukan OOM |
| Memori ekspor mendekati 1,4 GB atau ada swap | jam besar (bitget), shard terlalu besar | turunkan `--shard-rows` atau `--mem-mb`, periksa `free -h` |
| Semua timer ekspor jatuh di menit yang sama | override stagger terhapus | `sudo bash tools/install-overrides.sh --enable` |
| `gagal memadatkan ...: verifikasi gagal` | jumlah baris gabungan tidak sama dengan sumber | folder `hour=` dibiarkan utuh. Kirim barisnya untuk dianalisis, jangan hapus manual |
| `.tmp-compact` atau `.old-compact-date=...` tersisa di `parquet/` | pemadatan terputus | run pemadatan berikutnya memulihkan sendiri |
| `text file busy` saat memasang binary | binary sedang berjalan | pasang lewat `exporter.new` lalu `mv -f` |
| `sed: can't read /etc/vega/*.env` | glob dibuka oleh shell user biasa | pakai `sudo bash -c "..."` |
| `lat_probe` atau `soak_check` malah langsung jalan | keduanya tidak punya `--help` | lihat opsi di komentar atas `src/lat_probe.cpp` dan `src/soak_check.cpp`, atau README |

## Kapasitas disk

Perkiraan dari pengukuran (empat bursa): sekitar 6.800 baris per detik, sekitar 41 byte per baris di SQLite,
Parquet sekitar 1 GB per hari. `hot.db` hanya menahan jam yang belum diekspor, jadi stabil di sekitar 1 sampai 3 GB.
Dengan `--keep-days 0` Parquet tumbuh terus: pantau `df -h /` dan pindahkan arsip lama ke penyimpanan lain sebelum penuh.

## Yang aman dan yang berbahaya

Aman: restart collector, `daemon-reload`, `systemctl start vega-compact@...`, membersihkan journal, membaca `hot.db` dengan `mode=ro`.

Berbahaya: `rm -rf data`, mengubah `--keep-days` ke angka kecil tanpa sadar arsip Parquet ikut terhapus, menghapus folder `hour=` tangan sebelum pemadatan terverifikasi,
menjalankan dua exporter tanpa `flock`, menimpa binary yang sedang berjalan langsung dengan `cp`.