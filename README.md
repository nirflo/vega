# Vega

Collector kuotasi best bid/ask multi-bursa berlatensi rendah, ditulis dalam C++20.
Vega merekam kuotasi spot dari Binance, Bybit, OKX, dan Bitget sebagai snapshot per detik,
menyiarkannya ke model lewat TCP lokal, menyimpannya ke SQLite (tier panas), mengarsipkannya
per jam ke Parquet lewat DuckDB (tier dingin), lalu memadatkan partisi jam menjadi file harian.

Dokumentasi operasional (prosedur, reset data, pemecahan masalah) ada di [docs/OPERATIONS.md](docs/OPERATIONS.md).

## Fitur

- **Satu proses per bursa.** Binance (SBE `bestBidAsk`), Bybit, OKX, dan Bitget, ditambah simulator untuk uji.
- **Snapshot per detik per simbol.** Satu bucket = satu detik, satu baris per simbol.
- **Siaran live tanpa menunggu disk.** Bucket disiarkan ke model sebelum ditulis ke SQLite. Hambatan disk hanya menambah antrean di thread DB.
- **Deteksi gap.** Detik yang terlewat, termasuk downtime saat restart, dicatat ke tabel `gaps`.
- **Tier panas-dingin.** SQLite (WAL) untuk data terbaru, Parquet (zstd) per jam untuk arsip, dan satu view DuckDB yang menyatukan keduanya.
- **Ekspor tahan crash.** Urutan tulis-rename-watermark-hapus aman diulang di titik mana pun.
- **Pemadatan harian.** Partisi `hour=HH` dari hari UTC yang sudah lengkap digabung menjadi beberapa file `day-NNN.parquet` setelah jumlah barisnya diverifikasi.
- **Berjalan sebagai service systemd native** dengan hardening, batas memori, dan timer ekspor per jam.
- **Alat ukur terpisah** untuk latency, kesehatan data, jam sistem, dan memori.

## Arsitektur

```
  WebSocket bursa (n koneksi)
          |
     thread Feed --> antrean SPSC --> thread Publisher --+--> LiveServer (TCP 127.0.0.1:PORT) --> model
                                                         |
                                                         +--> antrean job --> thread DB --> SQLite hot.db (WAL)
                                                                                                |
                                                          vega-export (tiap jam, via DuckDB) <--+
                                                                      |
                                                       parquet/date=YYYY-MM-DD/hour=HH/part-*.parquet
                                                                      |
                                              vega-compact (harian, exporter --compact-day)
                                                                      |
                                                       parquet/date=YYYY-MM-DD/day-NNN.parquet
```

Publisher mengirim bucket begitu barisnya lengkap, atau antrean diam 10 ms, atau paling lambat 1 detik.
Kuotasi diambil sebagai snapshot kuotasi terakhir tiap simbol sekitar 30 ms setelah batas detik.
Kuotasi di dalam bucket bisa lebih tua dari label detiknya bila bursa lambat mengirim.
Lag per koneksi dilaporkan di log (`[sbe] conn...`).

## Format data

Harga dan kuantitas disimpan sebagai `int64` skala tetap 1e-8, bukan `double`.

```cpp
struct Tick {
  int64_t ts;
  int32_t sym;
  int64_t bid_px, ask_px, bid_qty, ask_qty;
};
```

`ts` adalah epoch nanodetik yang dibulatkan ke detik. `sizeof(Tick)` adalah 48 byte dan dipakai langsung di protokol siaran.

**SQLite (`hot.db`)**

| Tabel | Isi |
|---|---|
| `ticks` | `ts, sym, bid_px, ask_px, bid_qty, ask_qty`, primary key `(ts, sym)`, `WITHOUT ROWID` |
| `symbols` | `id, name`. ID stabil antar restart dan tidak pernah dipakai ulang |
| `meta` | `k, v`. Kunci `wm` adalah watermark: data di bawahnya sudah ada di Parquet |
| `gaps` | `sym, from_ts, to_ts` (inklusif, ns). `sym = -1` berarti semua simbol |

**Parquet**

Kolom `ts, symbol, bid_px, ask_px, bid_qty, ask_qty`, diurutkan menurut `symbol, ts`, kompresi zstd level 3,
UTC. Hari berjalan dan hari yang belum dipadatkan berbentuk
`parquet/date=YYYY-MM-DD/hour=HH/part-N.parquet` (dipecah per rentang simbol menurut `--shard-rows`).
Hari yang sudah dipadatkan berbentuk `parquet/date=YYYY-MM-DD/day-NNN.parquet` tanpa folder `hour=`.

## Persyaratan

- Linux dengan systemd. Pemasangan native ditargetkan ke Rocky 9 / keluarga RHEL.
- Kompiler C++20, CMake 3.20 atau lebih baru.
- SQLite3, OpenSSL, Boost (header-only: Asio, Beast, JSON), pthread.
- DuckDB (`libduckdb.so` dan `duckdb.hpp`) untuk target `exporter`. Tanpa itu, `exporter` dilewati saat build.
- `chrony` untuk sinkronisasi jam. Dipasang dan diaktifkan oleh `install-native.sh`.

```bash
sudo dnf install gcc-c++ cmake sqlite-devel openssl-devel boost-devel
```

Letakkan `libduckdb.so` dan `duckdb.hpp` (dari rilis `libduckdb-linux-amd64.zip` di GitHub DuckDB) di `third_party/duckdb/`.

## Build

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j2
```

Hasilnya di `build/`: `collector`, `exporter`, `soak_check`, `lat_probe`, `live_reader`, `loop_probe`.

## Mulai cepat

```bash
sudo bash tools/install-native.sh
sudo systemctl enable --now vega-collector@bybit vega-export@bybit.timer
journalctl -u vega-collector@bybit -f
```

Untuk Binance, taruh `BINANCE_API_KEY=...` di `~/vega/.env` sebelum menjalankan `install-native.sh`,
atau isi `/etc/vega/binance.env` setelahnya. Nilainya tidak pernah dicetak.
Bybit, OKX, dan Bitget memakai data publik tanpa key.

Uji tanpa bursa dengan simulator:

```bash
./build/collector --feed sim --symbols 10 --db /tmp/smoke.db --live-port 9500
./build/live_reader --port 9500 --symbol SYM0000USDT --count 5
```

## Pemasangan native

`tools/install-native.sh` bersifat idempoten dan aman diulang. File `/etc/vega/*.env` yang sudah ada tidak ditimpa.

```bash
sudo bash tools/install-native.sh [--bin-dir DIR] [--duckdb-lib /path/libduckdb.so]
```

| Lokasi | Isi |
|---|---|
| `/opt/vega/bin`, `/opt/vega/lib` | binary dan `libduckdb.so` hasil pasang |
| `/etc/vega/<bursa>.env` | argumen service dan API key (mode 0600) |
| `~/vega/data` | semua keluaran runtime (ubah dengan `VEGA_DATA`) |
| `/etc/systemd/system/vega-*` | unit collector, export, dan timer |

Service berjalan sebagai user yang memanggil `sudo`, bukan root. Skrip menolak dijalankan sebagai root langsung.

Tata letak `data/`:

```
data/
  binance/  bybit/  okx/  bitget/
    hot.db                          (+ hot.db-wal, hot.db-shm)
    parquet/date=YYYY-MM-DD/hour=HH/part-N.parquet   (hari berjalan)
    parquet/date=YYYY-MM-DD/day-NNN.parquet          (hari yang sudah dipadatkan)
  reports/                          laporan latency_*.txt dan soak_*.txt
  tmp/duck/                         file sementara DuckDB
  .duckdb/                          extension DuckDB
```

**Unit systemd**

| Unit | Keterangan |
|---|---|
| `vega-collector@<bursa>.service` | `Restart=always`, `MemoryMax=400M`, `LimitNOFILE=4096`, `OOMScoreAdjust=-300` |
| `vega-export@<bursa>.service` | oneshot, `MemoryMax=1500M`, `TimeoutStartSec=3h`, dibungkus `flock` pada `data/.export.lock` supaya ekspor dan pemadatan tidak pernah berjalan bersamaan |
| `vega-export@<bursa>.timer` | tiap jam, menit dibedakan per bursa (stagger) |
| `vega-compact@<bursa>.service` | oneshot, memanggil `exporter --compact-day`, memakai `EXPORT_ARGS` yang sama, `flock` yang sama, `MemoryMax=1500M` |
| `vega-compact@<bursa>.timer` | harian, `Persistent=true` |

Jadwal (UTC):

| Bursa | Ekspor tiap jam, menit ke | Pemadatan harian |
|---|---|---|
| binance | :05 | 03:00 |
| bybit | :20 | 03:30 |
| okx | :30 | 04:00 |
| bitget | :40 | 04:30 |

Jadwal ekspor dipasang oleh `tools/install-overrides.sh --enable` dari `deploy/systemd/` (`hourly.conf` dan `stagger.conf`).
Unit dan timer `vega-compact@` belum dipasang oleh installer. Cara memasangnya ada di [docs/OPERATIONS.md](docs/OPERATIONS.md#memasang-unit-pemadatan).

Semua unit memakai `NoNewPrivileges`, `ProtectSystem=strict`, `ProtectHome=read-only`, `PrivateTmp`, dan `PrivateDevices`.
Hanya folder `data` yang bisa ditulis. Journal dibatasi 200 MB dan 14 hari.

Port siaran live per bursa:

| Bursa | Port | Env file |
|---|---|---|
| binance | 9500 | `/etc/vega/binance.env` |
| bybit | 9501 | `/etc/vega/bybit.env` |
| okx | 9502 | `/etc/vega/okx.env` |
| bitget | 9503 | `/etc/vega/bitget.env` |

## Menjalankan manual

```bash
./build/collector --feed bybit --db data/bybit/hot.db --live-port 9501
```

| Opsi | Keterangan | Default |
|---|---|---|
| `--feed` | `sim`, `binance`, `bybit`, `okx`, atau `bitget` | `sim` |
| `--db PATH` | file SQLite | `hot.db` |
| `--symbols N` | sim: jumlah simbol. Bursa: ambil N simbol merata | sim 2500, bursa semua simbol aktif |
| `--conns N` | jumlah minimum koneksi WebSocket. Bertambah otomatis bila simbol melebihi batas per koneksi | 3 |
| `--rest-host H` | host REST. Binance: `data-api.binance.vision` | bawaan bursa |
| `--sbe-host H` | host WebSocket. Binance: `stream-sbe.binance.com` | bawaan bursa |
| `--live-port P` | siaran TCP lokal `127.0.0.1:P`. 0 = mati | 0 |

Variabel lingkungan `BINANCE_API_KEY` wajib untuk `--feed binance` dan harus berupa API key Ed25519 (header `X-MBX-APIKEY`).
Gagal bind port siaran tidak menghentikan collector. `SIGINT` dan `SIGTERM` menutup dengan rapi dan menulis sisa antrean ke SQLite.

## Ekspor ke Parquet

Binary `exporter` memindahkan jam penuh dari SQLite ke Parquet. Urutannya aman terhadap crash di titik mana pun:

1. `COPY` jam `[h0, h1)` ke file sementara, lalu rename atomik (idempoten, menimpa file yang sama).
2. Majukan watermark ke `h1`. Sejak saat ini view mengabaikan baris panas di bawahnya.
3. Hapus baris panas di bawah watermark per potongan 60 detik.
4. Opsional: hapus partisi tanggal yang lebih tua dari `--keep-days`.

Hanya jam yang sudah penuh dan lewat masa tunggu (`--grace-sec`) yang diekspor.
Ekspor mengubah data dari panas ke dingin, bukan menyalin, jadi `hot.db` hanya memegang jam-jam terbaru.

| Opsi | Keterangan | Default |
|---|---|---|
| `--db PATH` | SQLite hot | `hot.db` |
| `--out DIR` | direktori Parquet | `data` |
| `--grace-sec N` | toleransi data telat sebelum jam dianggap penuh | 120 |
| `--loop-sec N` | 0 = sekali jalan, lebih dari 0 = ulangi tiap N detik | 0 |
| `--keep-days N` | simpan N tanggal UTC terakhir. 0 = tanpa penghapusan | 0 |
| `--mem-mb N` | batas memori DuckDB | 2048 |
| `--threads N` | thread DuckDB. 0 = bawaan DuckDB | 0 |
| `--tmp-dir DIR` | file sementara DuckDB saat melebihi batas memori | |
| `--shard-rows N` | 0 = satu file per jam. N lebih dari 0 = pecah jam menjadi beberapa file sekitar N baris per rentang simbol. Makin kecil, puncak memori makin kecil dan file makin banyak | 0 |
| `--compact-day` | mode pemadatan: gabungkan partisi `hour=` hari yang sudah lengkap menjadi `day-NNN.parquet`, lalu keluar | mati |
| `--compact-rows N` | target baris per file hasil pemadatan | 10000000 |

Konfigurasi terpasang (`EXPORT_ARGS` di `/etc/vega/<bursa>.env`) memakai `--keep-days 0 --mem-mb 800 --threads 2 --shard-rows 1000000`.
`--keep-days` menghapus **partisi Parquet** yang lebih tua dari N hari, bukan baris di `hot.db`. Pembersihan `hot.db` dikerjakan exporter sendiri setelah tiap jam berhasil diekspor.
Ekspor manual satu bursa:

```bash
sudo systemctl start vega-export@bybit.service
journalctl -u vega-export@bybit -n 30 --no-pager
```

## Pemadatan harian

Mode `exporter --compact-day` menggabungkan semua partisi `hour=HH` satu hari menjadi beberapa file `day-NNN.parquet`
(rentang simbol berurutan, sekitar `--compact-rows` baris per file). Jumlah file turun dari ratusan per hari menjadi sekitar sepuluh.

Aturan:

1. Hanya hari UTC yang sudah lewat dan yang watermark-nya sudah melewati awal hari berikutnya.
2. File gabungan ditulis ke `.tmp-compact`, lalu jumlah barisnya harus sama persis dengan jumlah baris semua `hour=` hari itu. Bila beda, hari itu dilewati, `hour=` dibiarkan, dan exit code 1.
3. Penukaran lewat `.old-compact-date=...`. Bila crash di tengah, run berikutnya memulihkan folder lama.
4. Memakai `flock` yang sama dengan ekspor jam, jadi keduanya bergantian.

Mode ini tidak menghapus apa pun selain folder `hour=` yang sudah terverifikasi, dan tidak menjalankan `--keep-days`.

```bash
sudo systemctl start vega-compact@bybit.service
journalctl -u vega-compact@bybit --since today --no-pager | grep -E 'compacted|gagal|fatal'
```

## Query data

`query.sql` membuat view `ticks` yang menggabungkan Parquet (di bawah watermark) dan SQLite (di atasnya),
sehingga hasilnya utuh dan tanpa duplikat. Glob Parquet-nya `date=*/**/*.parquet`, jadi hari yang sudah dipadatkan (`day-*.parquet`) dan hari berjalan (`hour=*`) sama-sama terbaca. Selama pemadatan satu hari sedang menukar folder, hari itu bisa terbaca dua kali sesaat. Jalankan dari dalam folder bursa:

```bash
cd ~/vega/data/bybit
duckdb -init ~/vega/query.sql
```

```sql
SELECT symbol, arg_max((bid_px+ask_px)/2e8, ts) AS mid FROM ticks GROUP BY symbol;
```

Harga berskala 1e-8, jadi harga mid adalah `(bid_px + ask_px) / 2e8`.

## Siaran live

Collector menyiarkan tiap bucket ke klien lokal lewat TCP di `127.0.0.1`, segera setelah tiba dan sebelum ditulis ke SQLite.
Klien yang lambat diputus. Siaran tidak pernah menahan penulis.

Protokol (little-endian), tiap frame: `u32 tipe`, `u32 panjang payload`, payload.

| Tipe | Isi |
|---|---|
| 1 | tabel simbol, dikirim sekali saat klien terhubung: JSON `{"names":[...],"ids":[...]}` |
| 2 | array struct `Tick` mentah, 48 byte per baris |

Contoh klien Python:

```python
import json
import socket
import struct

TICK = struct.Struct("<qi4xqqqq")


def read_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("koneksi ditutup")
        buf.extend(chunk)
    return bytes(buf)


sock = socket.create_connection(("127.0.0.1", 9501))
names = {}
while True:
    kind, length = struct.unpack("<II", read_exact(sock, 8))
    payload = read_exact(sock, length)
    if kind == 1:
        meta = json.loads(payload)
        names = dict(zip(meta["ids"], meta["names"]))
    elif kind == 2:
        for ts, sym, bid, ask, bid_qty, ask_qty in TICK.iter_unpack(payload):
            print(ts // 10**9, names[sym], bid / 1e8, ask / 1e8)
```

Satu bucket kadang tiba dalam lebih dari satu frame, jadi klien sebaiknya menggabungkan frame menurut `ts`.

## Alat ukur dan uji

Semua alat ukur terpisah dari collector. Binary-nya dipasang ke `/opt/vega/bin`.

| Alat | Fungsi |
|---|---|
| `tools/latency.sh [detik]` | laporan latency end-to-end satu bursa (bagian A sampai G). Variabel: `EX` (bursa), `SAMPLE_MS` (samakan dengan `kSampleDelayNs`, 30), `WITH_SQLITE`, `WITH_LOOP`. Kode keluar 3 = jam sistem melompat, hasil tidak valid |
| `tools/soak.sh [menit] [warmup]` | uji ketahanan satu bursa dengan `EX=...`. **Menghapus** `hot.db` dan Parquet bursa itu setelah konfirmasi `YA` |
| `soak_check` | periksa kesehatan data di jendela tetap. Lulus bila tidak ada detik hilang, baris per detik di atas 94% dari yang diharapkan, dan tanpa gap. Kode keluar 0 lulus, 2 gagal, 1 error |
| `live_reader` | ukur siaran: `bucket_to_arrival_ms`, `bucket_complete_ms`, `post_sample_ms`, bucket terpecah atau tidak lengkap |
| `lat_probe` | ukur berapa lama bucket baru terlihat di SQLite. Polling rapat bisa memicu stall sistem, jalankan terpisah dari pengukuran jalur model |
| `loop_probe` | kontrol loopback TCP tanpa collector, untuk membedakan stall sistem dari stall collector |
| `tools/clock_probe.py` | selisih jam lokal terhadap Binance dan RTT. Ketelitian sekitar setengah RTT |
| `tools/preflight.sh` | pastikan jam sinkron (batas `MAXMS=1000`), coba `chronyc makestep` bila menyimpang. `PREFLIGHT=0` melewati |
| `tools/memcheck.sh` | memori (RSS anonim, puncak cgroup), CPU, dan ukuran data tiap unit |
| `tools/probe.py`, `tools/scale_probe.py` | probe stream SBE Binance: akses, framing, exponent, laju pesan, simbol diam |

Contoh:

```bash
EX=bybit SAMPLE_MS=30 tools/latency.sh 120
tools/memcheck.sh
```

Cara membaca laporan latency: `post_sample_ms` adalah biaya antre dan siaran di collector.
Kejadian `loop_probe` pada detik yang sama dengan bucket lambat berarti penyebabnya stall sistem.
Bila `bucket_complete_ms` ikut flush yang lambat, penyebabnya disk. Bila tidak, penyebabnya hulu atau jam.

## Operasional

```bash
systemctl status vega-collector@bybit
journalctl -u vega-collector@bybit -f
systemctl list-timers 'vega-export@*'
sudo journalctl -u 'vega-export@*' --since today | grep exported
```

Pasang ulang setelah build baru:

```bash
cmake --build build -j2
sudo bash tools/install-native.sh
sudo systemctl restart vega-collector@binance vega-collector@bybit vega-collector@okx vega-collector@bitget
```

Restart menghasilkan satu baris `GAP` untuk lamanya downtime. Itu perilaku yang diharapkan.

Binary `exporter` yang sedang dipakai ditimpa lewat file sementara supaya tidak kena "text file busy":

```bash
sudo install -m 755 build/exporter /opt/vega/bin/exporter.new
sudo mv -f /opt/vega/bin/exporter.new /opt/vega/bin/exporter
sudo restorecon -F /opt/vega/bin/exporter
```

Prosedur lengkap (cek kesehatan, reset total, pemulihan) ada di [docs/OPERATIONS.md](docs/OPERATIONS.md).

Baris log yang perlu dikenali:

| Log | Arti |
|---|---|
| `flush N rows in X ms` | satu bucket ditulis ke SQLite |
| `GAP a..b (n detik)` | detik yang terlewat, tercatat di tabel `gaps` |
| `WARN db backlog N bucket...` | thread DB tertinggal |
| `[sbe] connN ... lag_med=... lag_p99=...` | laporan berkala per koneksi. `WARN` muncul bila lag median di atas 500 ms |

## Jaringan dan jam

- Jam sistem harus sinkron. Jalankan `tools/preflight.sh` sebelum pengukuran.
- Bila ISP membelokkan host bursa, `tools/pin_hosts.sh host...` menyematkan IP asli ke `/etc/hosts` lewat DNS-over-HTTPS Google. Contoh: `tools/pin_hosts.sh api.bybit.com stream.bybit.com`. Skrip ini mengubah `/etc/hosts` dengan `sudo`. IP CDN bisa berganti, jadi ulangi bila koneksi gagal atau TLS lambat.
- Siaran live hanya mendengarkan `127.0.0.1`.

## Hasil ukur

Diukur pada satu mesin Rocky 9 (RAM sekitar 3,7 GB) dengan keempat collector berjalan bersamaan, 7 Desember 2026.
Angka ini gambaran, bukan jaminan.

| Metrik | Hasil |
|---|---|
| Biaya antre dan siaran di collector (`post_sample_ms`) | median sekitar 1 ms, p95 di bawah 10 ms |
| Bucket lengkap | semua bucket lengkap, tanpa yang hilang, dalam jendela 120 detik per bursa |
| Outlier | sekitar 1% bucket (bybit, okx) tiba 150 sampai 600 ms. Bukan disk (flush sekitar 4 ms) dan bukan stall sistem (`loop_probe` maksimum 2,8 ms) |
| RSS anonim per collector | 11 sampai 88 MB |
| CPU per collector (steady) | sekitar 12 sampai 20% satu core |
| `hot.db` | 85 sampai 518 MB. Tumbuh sampai sekitar satu sampai dua jam data lalu mendatar |
| Parquet | sekitar 3 sampai 11 MB per bursa per jam |
| Ekspor satu jam, empat bursa berurutan | sekitar 4 menit. File sementara DuckDB sempat 1,3 GB lalu kembali kosong |

## Isu yang diketahui

- Pengukuran 7 Desember 2026 menunjukkan `lag_med` event Binance mencapai puluhan detik, sedangkan bursa lain 40 sampai 200 ms. Jam sistem sudah dipastikan sinkron. Penyebabnya (antrean baca atau jalur jaringan) belum diselesaikan.
- Ekspor jam bitget pada 19 Desember 2026 tercatat 574 detik untuk 3,2 juta baris, dengan memori puncak 1,4 GB dan swap 775 MB. Sebelumnya 5,3 juta baris selesai dalam 54 detik dan 870 MB. Penyebabnya belum dipastikan. Pantau `memory peak` dan `swap` di journal `vega-export@*`. Bila berulang, turunkan `--shard-rows` atau `--mem-mb`.
- Exporter menulis file Parquet kosong (sekitar 171 byte) untuk jam tanpa data. File itu aman diabaikan atau dihapus.

## Struktur repositori

```
vega/
  CMakeLists.txt
  query.sql
  docs/                 OPERATIONS.md (prosedur operasional)
  deploy/systemd/       override timer dan batas unit ekspor
  src/                  collector, exporter, feed, penyimpanan, alat ukur C++
  tools/                skrip pemasangan dan pengukuran
  third_party/duckdb/   libduckdb.so dan duckdb.hpp (tidak di-commit)
  data/                 semua keluaran runtime (tidak di-commit)
```

Kode sumber utama:

| File | Peran |
|---|---|
| `collector.cpp` | alur Feed, SPSC, Publisher, siaran, dan thread DB |
| `binance_feed.hpp`, `exch_feed.hpp` | feed Binance (SBE) dan adapter Bybit, OKX, Bitget |
| `feed.hpp`, `spsc_queue.hpp`, `types.hpp` | antarmuka feed dan simulator, antrean tanpa lock, struktur `Tick` |
| `hot_store.hpp` | tier panas SQLite |
| `live_server.hpp` | siaran TCP lokal |
| `exporter.cpp` | ekspor Parquet, watermark, pemadatan harian, dan retensi |
| `shard_plan.hpp` | pembagi rentang simbol untuk shard ekspor dan pemadatan |

## Keamanan

- API key hanya ada di `/etc/vega/binance.env` (mode 0600) dan `~/vega/.env`. Keduanya tidak pernah dicetak dan tidak boleh di-commit.
- `data/` dan `.env` harus masuk `.gitignore` supaya database dan key tidak ikut ter-commit.