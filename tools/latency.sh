#!/bin/sh
# tools/latency.sh [detik]
# Ukur latency end-to-end tanpa mengubah collector. Collector harus sedang berjalan.
# Tidak menghapus data apa pun.
#
# Variabel lingkungan:
#   EX           binance | bybit | okx | bitget (default binance). Menentukan service compose,
#                port live, dan file DB:
#                  binance  collector         9500  /data/hot.db
#                  bybit    collector-bybit   9501  /data/bybit.db
#                  okx      collector-okx     9502  /data/okx.db
#                  bitget   collector-bitget  9503  /data/bitget.db
#   SAMPLE_MS    nilai kSampleDelayNs dalam ms (default 60); samakan dengan binance_feed.hpp.
#   WITH_SQLITE  1 = ukur juga "bucket terlihat di SQLite" dengan lat_probe (default 0).
#                lat_probe memantau DB tiap 10 ms dan terbukti memicu stall sistem ~1 detik, jadi
#                jalankan terpisah dari pengukuran jalur model.
#   WITH_LOOP    1 = jalankan loop_probe sebagai kontrol stall sistem (default 1).
#
# Kode keluar: 0 = pengukuran valid, 3 = jam sistem melompat saat pengukuran (hasil tidak valid).
set -eu
SEC="${1:-120}"
EX="${EX:-binance}"
case "$EX" in
  binance) SVC=collector;        PORT=9500; DBF=/data/hot.db ;;
  bybit)   SVC=collector-bybit;  PORT=9501; DBF=/data/bybit.db ;;
  okx)     SVC=collector-okx;    PORT=9502; DBF=/data/okx.db ;;
  bitget)  SVC=collector-bitget; PORT=9503; DBF=/data/bitget.db ;;
  *) echo "EX harus binance, bybit, okx, atau bitget" >&2; exit 1 ;;
esac
SAMPLE_MS="${SAMPLE_MS:-60}"
RUNTIME_IMAGE="${RUNTIME_IMAGE:-vega-runtime}"
WITH_SQLITE="${WITH_SQLITE:-0}"
WITH_LOOP="${WITH_LOOP:-1}"
cd "$(dirname "$0")/.."
[ -x tools/preflight.sh ] && { ./tools/preflight.sh || exit 3; }
# live_reader dan loop_probe dijalankan di kontainer runtime (jaringan host), bukan langsung di host:
# binary dibuat di ubuntu:24.04, sedangkan glibc host bisa lebih lama (mis. Rocky 9).
hostrun() {
  docker run --rm --network host --user "$(id -u):$(id -g)" -v "$PWD/build:/app:ro,z" \
    "$RUNTIME_IMAGE" "$@"
}
OUT="latency_${EX}_$(date +%Y%m%d_%H%M).txt"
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
CID="$(docker compose ps -q "$SVC" 2>/dev/null || true)"
CSTART="$( [ -n "$CID" ] && docker inspect -f '{{.State.StartedAt}}' "$CID" 2>/dev/null || true)"
CSTART_EPOCH="$(date -d "$CSTART" +%s 2>/dev/null || echo 0)"
BIN_EPOCH="$(stat -c %Y build/collector 2>/dev/null || echo 0)"
STALE=0
[ "$CSTART_EPOCH" -gt 0 ] && [ "$BIN_EPOCH" -gt "$CSTART_EPOCH" ] && STALE=1

echo "bursa=${EX} service=${SVC} port=${PORT}"
echo "ukur selama ${SEC} detik, sample-ms=${SAMPLE_MS}, sqlite=${WITH_SQLITE}, kontrol loopback=${WITH_LOOP}"
CLK0="$(clock_delta)"
START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# 1. bucket -> terlihat di SQLite (proses terpisah, read-only); opsional
SQL_PID=""
if [ "$WITH_SQLITE" = "1" ]; then
  docker compose run --rm --no-deps -T --entrypoint /app/lat_probe "$SVC" \
    --db "$DBF" --seconds "$SEC" < /dev/null > "$TMP/sqlite.txt" 2>&1 &
  SQL_PID=$!
else
  echo "dilewati (lat_probe memicu stall sistem; aktifkan dengan WITH_SQLITE=1 pada run terpisah)" > "$TMP/sqlite.txt"
fi

# 2. bucket -> tiba di model lewat TCP, dengan kontrol loopback tanpa collector
sleep 3
LOOP_PID=""
if [ "$WITH_LOOP" = "1" ]; then
  hostrun /app/loop_probe --self --port 9650 --seconds $((SEC - 6)) < /dev/null > "$TMP/loop.txt" 2>&1 &
  LOOP_PID=$!
else
  echo "dilewati" > "$TMP/loop.txt"
fi
hostrun /app/live_reader --quiet --port "$PORT" --count $((SEC - 6)) --max-sec "$SEC" --sample-ms "$SAMPLE_MS" < /dev/null > "$TMP/live.txt" 2>&1 || true
[ -z "$SQL_PID" ] || wait "$SQL_PID" || true
[ -z "$LOOP_PID" ] || wait "$LOOP_PID" || true
END="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
CLK1="$(clock_delta)"
CLK_JUMP="$(awk -v a="$CLK0" -v b="$CLK1" 'BEGIN{ printf "%.3f\n", b - a }')"
CLK_BAD="$(awk -v j="$CLK_JUMP" 'BEGIN{ if (j > 0.2 || j < -0.2) print 1; else print 0 }')"

# 3. log collector pada jendela yang sama
docker compose logs -t --no-log-prefix --since "$START" --until "$END" "$SVC" > "$TMP/collector_t.log" 2>&1 || true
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
  echo "latency report $(date '+%F %T')  bursa=${EX}  durasi=${SEC}s  sample-ms=${SAMPLE_MS}"
  echo
  echo "collector berjalan sejak: ${CSTART:-tidak diketahui}"
  echo "binary build/collector   : $(date -d "@$BIN_EPOCH" '+%F %T' 2>/dev/null || echo tidak ada)"
  if [ "$STALE" = "1" ]; then
    echo "PERINGATAN: binary lebih baru dari proses yang berjalan. Yang terukur adalah proses LAMA."
    echo "            Jalankan: docker compose restart ${SVC}, tunggu 30 detik, lalu ukur lagi."
  fi
  echo
  if [ "$CLK_BAD" = "1" ]; then
    echo "STATUS: TIDAK VALID. Jam sistem melompat ${CLK_JUMP} s selama pengukuran."
    echo "        Perbaiki jam (chronyc makestep) lalu ulangi. Angka di bawah hanya untuk referensi."
  else
    echo "STATUS: valid (lompatan jam selama pengukuran: ${CLK_JUMP} s)"
  fi
  echo
  echo "[A] jam dan RTT ke Binance (clock_probe, 5 baris terakhir; pembanding jam untuk semua bursa)"
  tail -n 5 "$TMP/probe.txt"
  echo
  echo "[B] event ${EX} -> collector, ms (laporan [sbe] per koneksi; bergantung jam)"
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
  echo "[G] kontrol loopback tanpa collector (loop_probe): stall sistem bila ada kejadian > 50 ms"
  grep '^loop' "$TMP/loop.txt" | head -n 10 || cat "$TMP/loop.txt"
  [ "$WITH_LOOP" = "1" ] || cat "$TMP/loop.txt"
  echo
  echo "kejadian (GAP/DOWN/WARN): $EVENTS   reconnect tertinggi: ${RECONN:-0}   peringatan db backlog: $BACKLOG"
  echo
  echo "Cara baca:"
  echo "  C - sample-ms (post_sample_ms) = biaya antre + siaran di collector; target hanya beberapa ms."
  echo "  D - C = berapa lama model mendahului SQLite."
  echo "  Bila max di C ikut flush max di E, penyebabnya disk; bila tidak, penyebabnya dari hulu atau jam."
  echo "  G - kejadian loop pada detik yang sama dengan [F] berarti stall berasal dari sistem, bukan collector."
  echo "  F - lihat apakah kejadian jatuh bersamaan dengan baris [sbe] (laporan tiap 10 detik) atau flush lambat."
} | tee "$OUT"
echo "tersimpan: $OUT"
[ "$CLK_BAD" = "0" ] || exit 3