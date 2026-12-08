#!/usr/bin/env bash
# Rekam memori semua unit Vega. Pemakaian: bash tools/memlog.sh [detik] [interval]
set -u
DUR=${1:-3600}
STEP=${2:-5}
CG=${CG:-/sys/fs/cgroup}
DIR=${VEGA_DATA:-$HOME/vega/data}/reports
mkdir -p "$DIR"
OUT=$DIR/mem_$(date +%Y%m%d_%H%M).csv
echo "time,unit,anon_mb,total_mb,available_mb" > "$OUT"
echo "merekam $DUR detik ke $OUT"

END=$((SECONDS + DUR))
while (( SECONDS < END )); do
  now=$(date +%H:%M:%S)
  avail=$(awk '/^MemAvailable/{printf "%d", $2/1024}' /proc/meminfo)
  while IFS= read -r g; do
    anon=$(awk '$1=="anon"{printf "%d", $2/1048576}' "$g/memory.stat" 2>/dev/null)
    total=$(awk '{printf "%d", $1/1048576}' "$g/memory.current" 2>/dev/null)
    [[ -n "$anon" && -n "$total" ]] && echo "$now,${g##*/},$anon,$total,$avail" >> "$OUT"
  done < <(find "$CG" -type d -name 'vega-*.service' 2>/dev/null)
  sleep "$STEP"
done

awk -F, 'NR>1 {
    n[$2]++; sum[$2]+=$3
    if ($3+0 > a[$2]) a[$2]=$3
    if ($4+0 > t[$2]) t[$2]=$4
    all[$1]+=$3
    if (min=="" || $5+0 < min) min=$5+0
  }
  END {
    printf "%-34s %8s %8s %9s %7s\n", "UNIT", "anon_avg", "anon_max", "total_max", "sampel"
    for (u in n) printf "%-34s %8.0f %8d %9d %7d\n", u, sum[u]/n[u], a[u], t[u], n[u]
    for (k in all) if (all[k] > peak) peak=all[k]
    printf "puncak anon gabungan: %d MB\nmemori tersedia terendah: %d MB\n", peak, min
  }' "$OUT" | tee "${OUT%.csv}_ringkasan.txt"
