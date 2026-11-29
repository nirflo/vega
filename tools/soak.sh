#!/usr/bin/env bash
# Uji ketahanan Vega: reset, nyalakan collector produksi, ukur dengan soak_check (C++),
# lalu rangkum waktu flush, lag, dan kejadian dari log.
# PERINGATAN: menghapus data/hot.db* dan data/parquet.
# Pemakaian: tools/soak.sh [menit_ukur=30] [menit_warmup=3]
set -uo pipefail
cd "$(dirname "$0")/.."
sh tools/preflight.sh || exit 1

MIN=${1:-30}
WARM=${2:-3}
OUT=soak_$(date -u +%Y%m%d_%H%M).txt
RAW=$OUT.raw

# n, min, median, p95, max dari angka di stdin
stats() {
  sort -n | awk '{a[NR]=$1} END{
    if (NR==0) { print "n=0"; exit }
    p=int(NR*0.95); if (p<1) p=1
    printf "n=%d min=%s med=%s p95=%s max=%s\n", NR, a[1], a[int((NR+1)/2)], a[p], a[NR] }'
}
iso() { date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ; }

docker compose down >/dev/null 2>&1
rm -rf data/hot.db data/hot.db-wal data/hot.db-shm data/parquet
docker compose up -d collector
S=$(date +%s)

docker compose run --rm --no-deps -T --entrypoint /app/soak_check collector \
  --db /data/hot.db --warmup-min "$WARM" --duration-min "$MIN" 2>&1 | tee "$RAW"
RC=${PIPESTATUS[0]}

W0=$((S + WARM * 60))
W1=$((W0 + MIN * 60))
WIN=$(docker compose logs --no-log-prefix --since "$(iso $W0)" --until "$(iso $W1)" collector 2>&1)
ALL=$(docker compose logs --no-log-prefix --since "$(iso $S)" collector 2>&1)

{
  echo "=== Vega soak test: ${MIN} menit ukur, ${WARM} menit warm-up ==="
  grep '^soak ' "$RAW"
  echo
  echo "--- Waktu flush SQLite (ms), jendela ukur ---"
  echo "$WIN" | awk '/^flush /{print $5}' | stats
  echo
  echo "--- Lag Binance -> lokal (ms), laporan 30 detik di jendela ukur ---"
  echo -n "lag_med: "; echo "$WIN" | grep '\[sbe\] conn' | grep -o 'lag_med=-\?[0-9.]*' | cut -d= -f2 | stats
  echo -n "lag_p99: "; echo "$WIN" | grep '\[sbe\] conn' | grep -o 'lag_p99=-\?[0-9.]*' | cut -d= -f2 | stats
  echo -n "msg/s  : "; echo "$WIN" | grep '\[sbe\] conn' | grep -o 'msg/s=[0-9.]*' | cut -d= -f2 | stats
  echo
  echo "--- Kejadian (sejak reset) ---"
  echo "baris GAP        : $(echo "$ALL" | grep -c '^GAP')"
  echo "reconnect        : $(echo "$ALL" | grep -c 'reconnect dalam')"
  echo "koneksi DOWN     : $(echo "$ALL" | grep -c '\[sbe\] conn[0-9] DOWN')"
  echo "WARN jam         : $(echo "$ALL" | grep -c 'WARN conn')"
  echo "restart container: $(docker compose ps -q collector | xargs docker inspect -f '{{.RestartCount}}' 2>/dev/null)"
  echo
  echo "--- Laporan koneksi terakhir ---"
  echo "$ALL" | grep '\[sbe\] conn' | tail -3
  echo
  echo "--- Jam sistem ---"
  chronyc tracking 2>/dev/null | grep -E "System time|Frequency|Skew"
  python3 tools/clock_probe.py 2>/dev/null | head -2
  echo
  echo "--- Disk ---"
  du -sh data/hot.db* 2>/dev/null
} | tee "$OUT"

echo "tersimpan: $OUT (log mentah: $RAW)" >&2
exit "$RC"