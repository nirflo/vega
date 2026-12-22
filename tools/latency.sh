#!/bin/sh
# Ukur latensi jalur event satu bursa: bursa -> collector -> pembaca TCP, plus kontrol loopback.
#   EX=bybit tools/latency.sh 120
set -eu
DATA="${VEGA_DATA:-$HOME/vega/data}"; mkdir -p "$DATA/reports"
SEC="${1:-120}"
EX="${EX:-binance}"
case "$EX" in
  binance) SVC=vega-collector@binance; PORT=9510; LOGD=$DATA/binance/log ;;
  bybit)   SVC=vega-collector@bybit;   PORT=9511; LOGD=$DATA/bybit/log ;;
  okx)     SVC=vega-collector@okx;     PORT=9512; LOGD=$DATA/okx/log ;;
  bitget)  SVC=vega-collector@bitget;  PORT=9513; LOGD=$DATA/bitget/log ;;
  *) echo "EX harus binance, bybit, okx, atau bitget" >&2; exit 1 ;;
esac
WITH_PROBE="${WITH_PROBE:-0}"
WITH_LOOP="${WITH_LOOP:-1}"
BIN=/opt/vega/bin
cd "$(dirname "$0")/.."
[ -x tools/preflight.sh ] && { ./tools/preflight.sh || exit 3; }
OUT="$DATA/reports/latency_${EX}_$(date +%Y%m%d_%H%M).txt"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

clock_delta() {
  awk -v w="$(date +%s.%N)" '{ printf "%.3f\n", w - $1 }' /proc/uptime
}

CSTART="$(systemctl show -p ActiveEnterTimestamp --value "$SVC" 2>/dev/null || true)"
CSTART_EPOCH="$(date -d "$CSTART" +%s 2>/dev/null || echo 0)"
BIN_EPOCH="$(stat -c %Y "$BIN/collector" 2>/dev/null || echo 0)"
STALE=0
[ "$CSTART_EPOCH" -gt 0 ] && [ "$BIN_EPOCH" -gt "$CSTART_EPOCH" ] && STALE=1

echo "bursa=${EX} service=${SVC} port=${PORT}"
echo "ukur selama ${SEC} detik, probe=${WITH_PROBE}, kontrol loopback=${WITH_LOOP}"
CLK0="$(clock_delta)"
START="$(date -u '+%Y-%m-%d %H:%M:%S UTC')"

SQL_PID=""
if [ "$WITH_PROBE" = "1" ]; then
  "$BIN/lat_probe" --log-dir "$LOGD" --seconds "$SEC" < /dev/null > "$TMP/probe.txt" 2>&1 &
  SQL_PID=$!
else
  echo "dilewati (aktifkan dengan WITH_PROBE=1 pada run terpisah)" > "$TMP/probe.txt"
fi

sleep 3
LOOP_PID=""
if [ "$WITH_LOOP" = "1" ]; then
  "$BIN/loop_probe" --self --port 9650 --seconds $((SEC - 6)) < /dev/null > "$TMP/loop.txt" 2>&1 &
  LOOP_PID=$!
else
  echo "dilewati" > "$TMP/loop.txt"
fi
"$BIN/live_reader" --quiet --port "$PORT" --seconds $((SEC - 6)) < /dev/null > "$TMP/live.txt" 2>&1 || true
[ -z "$SQL_PID" ] || wait "$SQL_PID" || true
[ -z "$LOOP_PID" ] || wait "$LOOP_PID" || true
END="$(date -u '+%Y-%m-%d %H:%M:%S UTC')"
CLK1="$(clock_delta)"
CLK_JUMP="$(awk -v a="$CLK0" -v b="$CLK1" 'BEGIN{ printf "%.3f\n", b - a }')"
CLK_BAD="$(awk -v j="$CLK_JUMP" 'BEGIN{ if (j > 0.2 || j < -0.2) print 1; else print 0 }')"

journalctl -u "$SVC" --utc -o cat --no-pager --since "$START" --until "$END" > "$TMP/collector.log" 2>&1 || true
WARNS="$(grep -c 'WARN' "$TMP/collector.log" || true)"
DOWNS="$(grep -cE '\] conn[0-9]+ DOWN' "$TMP/collector.log" || true)"
RECONN="$(grep -o 'reconnect=[0-9]*' "$TMP/collector.log" | cut -d= -f2 | sort -n | tail -n 1)"
SLOWINS="$(grep -c 'WARN tulis log lambat' "$TMP/collector.log" || true)"
BACKLOG="$(grep -c 'WARN log backlog' "$TMP/collector.log" || true)"
LASTEV="$(grep '^events:' "$TMP/collector.log" | tail -n 1)"

if [ -f tools/clock_probe.py ]; then
  python3 tools/clock_probe.py > "$TMP/probe.txt" 2>&1 || true
else
  echo "tools/clock_probe.py tidak ada" > "$TMP/probe.txt"
fi

{
  echo "latency report $(date '+%F %T')  bursa=${EX}  durasi=${SEC}s"
  echo
  echo "collector berjalan sejak: ${CSTART:-tidak diketahui}"
  echo "binary collector         : $(date -d "@$BIN_EPOCH" '+%F %T' 2>/dev/null || echo tidak ada)"
  if [ "$STALE" = "1" ]; then
    echo "PERINGATAN: binary lebih baru dari proses yang berjalan. Yang terukur adalah proses LAMA."
    echo "            Jalankan: sudo systemctl restart ${SVC}, tunggu 30 detik, lalu ukur lagi."
  fi
  echo
  if [ "$CLK_BAD" = "1" ]; then
    echo "STATUS: TIDAK VALID. Jam sistem melompat ${CLK_JUMP} s selama pengukuran."
    echo "        Perbaiki jam (chronyc makestep) lalu ulangi."
  else
    echo "STATUS: valid (lompatan jam selama pengukuran: ${CLK_JUMP} s)"
  fi
  echo
  echo "[A] jam dan RTT ke Binance (clock_probe)"
  tail -n 5 "$TMP/probe.txt"
  echo
  echo "[B] siaran event ${EX} (live_reader): bursa -> collector -> pembaca, ms"
  grep '^live' "$TMP/live.txt" || cat "$TMP/live.txt"
  echo
  echo "[C] event -> terbaca di log biner, ms"
  grep '^lat' "$TMP/probe.txt" || cat "$TMP/probe.txt"
  echo
  echo "[D] penulisan ke log (baris terakhir collector)"
  echo "    ${LASTEV:-tidak ada}"
  echo
  echo "[E] kontrol loopback tanpa collector (loop_probe)"
  grep '^loop' "$TMP/loop.txt" | head -n 10 || cat "$TMP/loop.txt"
  echo
  echo "WARN: $WARNS   conn DOWN: $DOWNS   reconnect tertinggi: ${RECONN:-0}   tulis lambat: $SLOWINS   log backlog: $BACKLOG"
} | tee "$OUT"
echo "tersimpan: $OUT"
[ "$CLK_BAD" = "0" ] || exit 3
