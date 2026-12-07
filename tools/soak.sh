#!/usr/bin/env bash
set -uo pipefail
DATA="${VEGA_DATA:-$HOME/vega/data}"; mkdir -p "$DATA/reports"
cd "$(dirname "$0")/.."
sh tools/preflight.sh || exit 1

EX="${EX:-binance}"
case "$EX" in
  binance) DBF=$DATA/binance/hot.db; PQ=$DATA/binance/parquet ;;
  bybit|okx|bitget) DBF=$DATA/$EX/hot.db; PQ=$DATA/$EX/parquet ;;
  *) echo "EX harus binance, bybit, okx, atau bitget" >&2; exit 1 ;;
esac
SVC="vega-collector@$EX"
TIMER="vega-export@$EX.timer"
MIN=${1:-30}
WARM=${2:-3}
OUT=$DATA/reports/soak_${EX}_$(date -u +%Y%m%d_%H%M).txt
RAW=$OUT.raw

printf 'Ini menghapus %s* dan %s. Ketik YA untuk lanjut: ' "$DBF" "$PQ"
read -r ans
[ "$ans" = "YA" ] || { echo "dibatalkan"; exit 1; }

stats() {
  sort -n | awk '{a[NR]=$1} END{
    if (NR==0) { print "n=0"; exit }
    p=int(NR*0.95); if (p<1) p=1
    printf "n=%d min=%s med=%s p95=%s max=%s\n", NR, a[1], a[int((NR+1)/2)], a[p], a[NR] }'
}
iso() { date -u -d "@$1" '+%Y-%m-%d %H:%M:%S UTC'; }

sudo systemctl stop "$TIMER" "$SVC"
sudo rm -rf "$DBF" "$DBF-wal" "$DBF-shm" "$PQ"
sudo systemctl start "$SVC"
S=$(date +%s)

/opt/vega/bin/soak_check --db "$DBF" --warmup-min "$WARM" --duration-min "$MIN" 2>&1 | tee "$RAW"
RC=${PIPESTATUS[0]}

W0=$((S + WARM * 60))
W1=$((W0 + MIN * 60))
WIN=$(journalctl -u "$SVC" --utc -o cat --no-pager --since "$(iso $W0)" --until "$(iso $W1)" 2>&1)
ALL=$(journalctl -u "$SVC" --utc -o cat --no-pager --since "$(iso $S)" 2>&1)

{
  echo "=== Vega soak test ${EX}: ${MIN} menit ukur, ${WARM} menit warm-up ==="
  grep '^soak ' "$RAW"
  echo
  echo "--- Waktu flush SQLite (ms), jendela ukur ---"
  echo "$WIN" | awk '/^flush /{print $5}' | stats
  echo
  echo "--- Lag bursa -> lokal (ms), jendela ukur ---"
  echo -n "lag_med: "; echo "$WIN" | grep -E '\] conn' | grep -o 'lag_med=-\?[0-9.]*' | cut -d= -f2 | stats
  echo -n "lag_p99: "; echo "$WIN" | grep -E '\] conn' | grep -o 'lag_p99=-\?[0-9.]*' | cut -d= -f2 | stats
  echo -n "msg/s  : "; echo "$WIN" | grep -E '\] conn' | grep -o 'msg/s=[0-9.]*' | cut -d= -f2 | stats
  echo
  echo "--- Kejadian (sejak reset) ---"
  echo "baris GAP    : $(echo "$ALL" | grep -c '^GAP')"
  echo "reconnect    : $(echo "$ALL" | grep -c 'reconnect dalam')"
  echo "koneksi DOWN : $(echo "$ALL" | grep -cE '\] conn[0-9]+ DOWN')"
  echo "WARN jam     : $(echo "$ALL" | grep -c 'WARN conn')"
  echo "restart unit : $(systemctl show -p NRestarts --value "$SVC")"
  echo
  echo "--- Laporan koneksi terakhir ---"
  echo "$ALL" | grep -E '\] conn' | tail -3
  echo
  echo "--- Jam sistem ---"
  chronyc tracking 2>/dev/null | grep -E "System time|Frequency|Skew"
  python3 tools/clock_probe.py 2>/dev/null | head -2
  echo
  echo "--- Disk ---"
  sudo du -sh "$DBF"* 2>/dev/null
} | tee "$OUT"

sudo systemctl start "$TIMER"
echo "tersimpan: $OUT (log mentah: $RAW)" >&2
exit "$RC"