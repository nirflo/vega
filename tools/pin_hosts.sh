#!/usr/bin/env bash
# Menyematkan IP asli (via DNS-over-HTTPS Google) ke /etc/hosts untuk host yang dibelokkan ISP.
#   pakai: tools/pin_hosts.sh api.bybit.com stream.bybit.com
set -euo pipefail
[ "$#" -gt 0 ] || { echo "pakai: $0 host [host ...]" >&2; exit 1; }
for h in "$@"; do
  ip=$(curl -fsS "https://8.8.8.8/resolve?name=${h}&type=A" \
       | python3 -c 'import sys,json; a=[x["data"] for x in json.load(sys.stdin).get("Answer",[]) if x.get("type")==1]; print(a[0] if a else "")')
  if [ -z "$ip" ]; then echo "gagal resolve $h" >&2; continue; fi
  sudo sed -i "/[[:space:]]${h//./\\.}\$/d" /etc/hosts
  echo "$ip $h" | sudo tee -a /etc/hosts >/dev/null
  echo "$h -> $ip"
done