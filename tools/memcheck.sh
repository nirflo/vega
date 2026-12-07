#!/usr/bin/env bash
# Mengukur memori dan CPU unit systemd Vega yang sedang berjalan.
#   cg_MB   : memori cgroup saat ini (termasuk page cache)
#   peak_MB : puncak memori cgroup sejak unit dijalankan
#   anon_MB : RSS anonim proses (memori heap/stack sebenarnya)
#   file_MB : RSS berbasis file (binary dan library yang dipetakan)
#   hwm_MB  : puncak RSS proses
#   cpu_s   : total detik CPU; cpu_%  : rata-rata terhadap satu core sejak unit mulai
set -u

mb() { awk -v b="${1:-}" 'BEGIN{ if (b ~ /^[0-9]+$/) printf "%.0f", b/1048576; else printf "-" }'; }
kb() { awk -v k="${1:-}" 'BEGIN{ if (k ~ /^[0-9]+$/) printf "%.0f", k/1024; else printf "-" }'; }

units=$(systemctl list-units 'vega-*' --state=running --no-legend --plain | awk '{print $1}')
if [ -z "$units" ]; then
  echo "tidak ada unit vega-* yang berjalan"
  exit 1
fi

up=$(cut -d' ' -f1 /proc/uptime)
printf '%-32s %7s %7s %7s %7s %7s %8s %6s\n' UNIT cg_MB peak_MB anon_MB file_MB hwm_MB cpu_s cpu_%
tot_anon=0
for u in $units; do
  pid=$(systemctl show -p MainPID --value "$u")
  [ "${pid:-0}" -gt 0 ] 2>/dev/null || continue
  cur=$(systemctl show -p MemoryCurrent --value "$u")
  peak=$(systemctl show -p MemoryPeak --value "$u")
  cpu_ns=$(systemctl show -p CPUUsageNSec --value "$u")
  enter=$(systemctl show -p ActiveEnterTimestampMonotonic --value "$u")
  read -r anon file hwm < <(awk '/^RssAnon/{a=$2} /^RssFile/{f=$2} /^VmHWM/{h=$2} END{print a+0, f+0, h+0}' "/proc/$pid/status")
  cpu_s=$(awk -v n="$cpu_ns" 'BEGIN{ if (n ~ /^[0-9]+$/) printf "%.1f", n/1e9; else printf "-" }')
  cpu_p=$(awk -v n="$cpu_ns" -v e="$enter" -v up="$up" \
    'BEGIN{ el = up - e/1e6; if (n ~ /^[0-9]+$/ && el > 0) printf "%.1f", (n/1e9)/el*100; else printf "-" }')
  printf '%-32s %7s %7s %7s %7s %7s %8s %6s\n' "$u" "$(mb "$cur")" "$(mb "$peak")" \
    "$(kb "$anon")" "$(kb "$file")" "$(kb "$hwm")" "$cpu_s" "$cpu_p"
  tot_anon=$((tot_anon + anon))
done

echo
printf 'total RSS anonim semua unit: %s MB\n' "$(kb "$tot_anon")"
free -m | awk 'NR==2{printf "sistem: total=%s MB used=%s MB available=%s MB\n", $2, $3, $7}'
if [ -d ${VEGA_DATA:-$HOME/vega/data} ]; then
  printf 'data: '; du -sh ${VEGA_DATA:-$HOME/vega/data} 2>/dev/null | awk '{print $1}'
fi