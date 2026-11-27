#!/bin/sh
# tools/latency.sh [detik]
# Ukur latency end-to-end tanpa mengubah collector. Collector harus sedang berjalan
# (docker compose up -d collector) dengan --live-port 9500. Tidak menghapus data apa pun.
set -eu
SEC="${1:-120}"
cd "$(dirname "$0")/.."
OUT="latency_$(date +%Y%m%d_%H%M).txt"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# ringkasan angka (satu angka per baris di stdin)
stats() {
  sort -n | awk '{a[NR]=$1}
    END{ if(!NR){print "n=0"; exit}
         printf "n=%d min=%.1f med=%.1f p95=%.1f max=%.1f\n",
                NR, a[1], a[int((NR+1)/2)], a[int(0.95*(NR-1))+1], a[NR] }'
}

echo "ukur selama ${SEC} detik (SQLite dan siaran TCP diukur bersamaan)"

# 1. bucket -> terlihat di SQLite (proses terpisah, read-only)
docker compose run --rm --no-deps -T --entrypoint /app/lat_probe collector \
  --db /data/hot.db --seconds "$SEC" > "$TMP/sqlite.txt" 2>&1 &
SQL_PID=$!

# 2. bucket -> tiba di model lewat TCP
sleep 3
./build/live_reader --quiet --count $((SEC - 6)) --sample-ms "${SAMPLE_MS:-60}" > "$TMP/live.txt" 2>&1 || true
wait "$SQL_PID" || true
END="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# 3. log collector pada jendela yang sama
docker compose logs --no-log-prefix --since "$START" --until "$END" collector > "$TMP/collector.log" 2>&1 || true
grep -o 'in [0-9.]* ms' "$TMP/collector.log" | awk '{print $2}' | stats > "$TMP/flush.txt"
grep -o 'lag_med=-\{0,1\}[0-9.]*' "$TMP/collector.log" | cut -d= -f2 | stats > "$TMP/lagmed.txt"
grep -o 'lag_p99=-\{0,1\}[0-9.]*' "$TMP/collector.log" | cut -d= -f2 | stats > "$TMP/lagp99.txt"
EVENTS="$(grep -cE '^GAP|\] conn[0-9]+ DOWN|WARN' "$TMP/collector.log" || true)"
RECONN="$(grep -o 'reconnect=[0-9]*' "$TMP/collector.log" | cut -d= -f2 | sort -n | tail -n 1)"

# 4. jam dan RTT (alat terpisah)
if [ -f tools/clock_probe.py ]; then
  python3 tools/clock_probe.py > "$TMP/probe.txt" 2>&1 || true
else
  echo "tools/clock_probe.py tidak ada" > "$TMP/probe.txt"
fi

{
  echo "latency report $(date '+%F %T')  durasi=${SEC}s"
  echo
  echo "[A] jaringan ke Binance (clock_probe, 5 baris terakhir)"
  tail -n 5 "$TMP/probe.txt"
  echo
  echo "[B] event Binance -> collector, ms (laporan [sbe] per koneksi; bergantung jam)"
  echo "    lag_med  $(cat "$TMP/lagmed.txt")"
  echo "    lag_p99  $(cat "$TMP/lagp99.txt")"
  echo
  echo "[C] label bucket -> tiba di model via TCP, ms"
  grep '^live' "$TMP/live.txt" || cat "$TMP/live.txt"
  echo
  echo "[D] label bucket -> terlihat di SQLite, ms"
  grep '^lat' "$TMP/sqlite.txt" || cat "$TMP/sqlite.txt"
  echo
  echo "[E] flush batch ke SQLite, ms"
  echo "    $(cat "$TMP/flush.txt")"
  echo
  echo "kejadian (GAP/DOWN/WARN): $EVENTS   reconnect tertinggi: ${RECONN:-0}"
  echo
  echo "Cara baca:"
  echo "  C - sample-ms (post_sample_ms) = biaya antre + siaran di collector; target hanya beberapa ms."
  echo "  D - C = berapa lama model mendahului SQLite."
} | tee "$OUT"
echo "tersimpan: $OUT"