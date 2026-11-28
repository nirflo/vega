#!/bin/sh
# tools/latency.sh [detik]
# Ukur latency end-to-end tanpa mengubah collector. Collector harus sedang berjalan
# (docker compose up -d collector) dengan --live-port 9500. Tidak menghapus data apa pun.
#
# Variabel lingkungan:
#   SAMPLE_MS  nilai kSampleDelayNs dalam ms (default 60); samakan dengan binance_feed.hpp.
#
# Kode keluar: 0 = pengukuran valid, 3 = jam sistem melompat saat pengukuran (hasil tidak valid).
set -eu
SEC="${1:-120}"
SAMPLE_MS="${SAMPLE_MS:-60}"
cd "$(dirname "$0")/.."
OUT="latency_$(date +%Y%m%d_%H%M).txt"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

# selisih jam dinding terhadap jam monoton (detik, 3 desimal). Berubah bila jam sistem melompat.
clock_delta() {
  awk -v w="$(date +%s.%N)" '{ printf "%.3f\n", w - $1 }' /proc/uptime
}

# ringkasan angka (satu angka per baris di stdin)
stats() {
  sort -n | awk '{a[NR]=$1}
    END{ if(!NR){print "n=0"; exit}
         printf "n=%d min=%.1f med=%.1f p95=%.1f max=%.1f\n",
                NR, a[1], a[int((NR+1)/2)], a[int(0.95*(NR-1))+1], a[NR] }'
}

# proses collector yang sedang berjalan vs binary di build/: build baru tanpa restart tidak ikut terukur
CID="$(docker compose ps -q collector 2>/dev/null || true)"
CSTART="$( [ -n "$CID" ] && docker inspect -f '{{.State.StartedAt}}' "$CID" 2>/dev/null || true)"
CSTART_EPOCH="$(date -d "$CSTART" +%s 2>/dev/null || echo 0)"
BIN_EPOCH="$(stat -c %Y build/collector 2>/dev/null || echo 0)"
STALE=0
[ "$CSTART_EPOCH" -gt 0 ] && [ "$BIN_EPOCH" -gt "$CSTART_EPOCH" ] && STALE=1

echo "ukur selama ${SEC} detik, sample-ms=${SAMPLE_MS} (SQLite dan siaran TCP diukur bersamaan)"
CLK0="$(clock_delta)"
START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# 1. bucket -> terlihat di SQLite (proses terpisah, read-only)
docker compose run --rm --no-deps -T --entrypoint /app/lat_probe collector \
  --db /data/hot.db --seconds "$SEC" > "$TMP/sqlite.txt" 2>&1 &
SQL_PID=$!

# 2. bucket -> tiba di model lewat TCP
sleep 3
./build/live_reader --quiet --count $((SEC - 6)) --sample-ms "$SAMPLE_MS" > "$TMP/live.txt" 2>&1 || true
wait "$SQL_PID" || true
END="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
CLK1="$(clock_delta)"
CLK_JUMP="$(awk -v a="$CLK0" -v b="$CLK1" 'BEGIN{ printf "%.3f\n", b - a }')"
CLK_BAD="$(awk -v j="$CLK_JUMP" 'BEGIN{ if (j > 0.2 || j < -0.2) print 1; else print 0 }')"

# 3. log collector pada jendela yang sama
docker compose logs -t --no-log-prefix --since "$START" --until "$END" collector > "$TMP/collector_t.log" 2>&1 || true
cut -d' ' -f2- "$TMP/collector_t.log" > "$TMP/collector.log"
grep -o 'in [0-9.]* ms' "$TMP/collector.log" | awk '{print $2}' | stats > "$TMP/flush.txt"
grep -o 'lag_med=-\{0,1\}[0-9.]*' "$TMP/collector.log" | cut -d= -f2 | stats > "$TMP/lagmed.txt"
grep -o 'lag_p99=-\{0,1\}[0-9.]*' "$TMP/collector.log" | cut -d= -f2 | stats > "$TMP/lagp99.txt"
EVENTS="$(grep -cE '^GAP|\] conn[0-9]+ DOWN|WARN' "$TMP/collector.log" || true)"
RECONN="$(grep -o 'reconnect=[0-9]*' "$TMP/collector.log" | cut -d= -f2 | sort -n | tail -n 1)"
BACKLOG="$(grep -c 'WARN db backlog' "$TMP/collector.log" || true)"

# bucket yang terpecah atau lambat, dari live_reader (jam UTC), dicocokkan ke log collector
grep '^live event' "$TMP/live.txt" > "$TMP/events.txt" || true
NEV="$(wc -l < "$TMP/events.txt" | tr -d ' ')"
: > "$TMP/around.txt"
head -n 6 "$TMP/events.txt" | while read -r line; do
  EP="$(echo "$line" | sed -n 's/.*bucket=\([0-9]*\).*/\1/p')"
  [ -n "$EP" ] || continue
  FROM="$(date -u -d "@$((EP - 1))" +%H:%M:%S)"
  TO="$(date -u -d "@$((EP + 2))" +%H:%M:%S)"
  {
    echo "  $line"
    awk -v a="$FROM" -v b="$TO" 'substr($1,12,8) >= a && substr($1,12,8) <= b { print "    " $0 }' \
      "$TMP/collector_t.log" | cut -c1-120 | head -n 14
  } >> "$TMP/around.txt"
done

# 4. jam dan RTT (alat terpisah)
if [ -f tools/clock_probe.py ]; then
  python3 tools/clock_probe.py > "$TMP/probe.txt" 2>&1 || true
else
  echo "tools/clock_probe.py tidak ada" > "$TMP/probe.txt"
fi

{
  echo "latency report $(date '+%F %T')  durasi=${SEC}s  sample-ms=${SAMPLE_MS}"
  echo
  echo "collector berjalan sejak: ${CSTART:-tidak diketahui}"
  echo "binary build/collector   : $(date -d "@$BIN_EPOCH" '+%F %T' 2>/dev/null || echo tidak ada)"
  if [ "$STALE" = "1" ]; then
    echo "PERINGATAN: binary lebih baru dari proses yang berjalan. Yang terukur adalah proses LAMA."
    echo "            Jalankan: docker compose restart collector, tunggu 30 detik, lalu ukur lagi."
  fi
  echo
  if [ "$CLK_BAD" = "1" ]; then
    echo "STATUS: TIDAK VALID. Jam sistem melompat ${CLK_JUMP} s selama pengukuran."
    echo "        Perbaiki jam (chronyc makestep) lalu ulangi. Angka di bawah hanya untuk referensi."
  else
    echo "STATUS: valid (lompatan jam selama pengukuran: ${CLK_JUMP} s)"
  fi
  echo
  echo "[A] jaringan ke Binance (clock_probe, 5 baris terakhir)"
  tail -n 5 "$TMP/probe.txt"
  echo
  echo "[B] event Binance -> collector, ms (laporan [sbe] per koneksi; bergantung jam)"
  echo "    lag_med  $(cat "$TMP/lagmed.txt")"
  echo "    lag_p99  $(cat "$TMP/lagp99.txt")"
  echo
  echo "[C] label bucket -> tiba di model via TCP, ms"
  grep '^live' "$TMP/live.txt" | grep -v '^live event' || cat "$TMP/live.txt"
  echo
  echo "[D] label bucket -> terlihat di SQLite, ms"
  grep '^lat' "$TMP/sqlite.txt" || cat "$TMP/sqlite.txt"
  echo
  echo "[E] flush batch ke SQLite, ms"
  echo "    $(cat "$TMP/flush.txt")"
  echo
  echo "[F] bucket terpecah atau lambat: $NEV (enam pertama beserta log collector di sekitarnya, jam UTC)"
  if [ "$NEV" -gt 0 ]; then cat "$TMP/around.txt"; else echo "  tidak ada"; fi
  echo
  echo "kejadian (GAP/DOWN/WARN): $EVENTS   reconnect tertinggi: ${RECONN:-0}   peringatan db backlog: $BACKLOG"
  echo
  echo "Cara baca:"
  echo "  C - sample-ms (post_sample_ms) = biaya antre + siaran di collector; target hanya beberapa ms."
  echo "  D - C = berapa lama model mendahului SQLite."
  echo "  Bila max di C ikut flush max di E, penyebabnya disk; bila tidak, penyebabnya dari hulu atau jam."
  echo "  F - lihat apakah kejadian jatuh bersamaan dengan baris [sbe] (laporan tiap 10 detik) atau flush lambat."
} | tee "$OUT"
echo "tersimpan: $OUT"
[ "$CLK_BAD" = "0" ] || exit 3