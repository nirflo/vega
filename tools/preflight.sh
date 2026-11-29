#!/bin/sh
# tools/preflight.sh : pastikan jam sistem sinkron dengan Binance sebelum pengukuran atau soak.
# Memakai tools/clock_probe.py (selisih jam lokal terhadap waktu server Binance).
# Kode keluar: 0 = jam dalam batas; 1 = jam menyimpang (hasil pengukuran tidak sah).
#
#   MAXMS=1000   batas selisih (ms). Ketelitian probe sekitar setengah RTT (~50 ms), jadi 1000 ms
#                aman untuk menangkap lompatan menit tanpa alarm palsu.
#   PREFLIGHT=0  lewati pemeriksaan.
cd "$(dirname "$0")/.." || exit 1
[ "${PREFLIGHT:-1}" = "0" ] && { echo "preflight: dilewati"; exit 0; }
MAXMS="${MAXMS:-1000}"

probe() {
  python3 tools/clock_probe.py 2>/dev/null |
    sed -n 's/^Offset *: *median=\([+-]\{0,1\}[0-9]*\) ms.*/\1/p' | tail -n 1
}
within() {  # $1 = offset ms
  awk -v o="$1" -v m="$MAXMS" 'BEGIN{ if (o == "") exit 1; if (o < 0) o = -o; exit !(o <= m) }'
}

OFF="$(probe)"
if within "$OFF"; then
  echo "preflight: jam OK (selisih terhadap Binance ${OFF} ms, batas ${MAXMS} ms)"
  exit 0
fi

echo "preflight: selisih jam ${OFF:-tidak terbaca} ms melebihi ${MAXMS} ms; mencoba chronyc makestep"
if sudo -n chronyc makestep >/dev/null 2>&1 || chronyc makestep >/dev/null 2>&1; then
  sleep 3
  OFF="$(probe)"
  if within "$OFF"; then
    echo "preflight: jam OK setelah makestep (selisih ${OFF} ms)"
    exit 0
  fi
fi
echo "preflight: GAGAL (selisih ${OFF:-tidak terbaca} ms)."
echo "           Jalankan: sudo chronyc makestep, lalu ulangi."
exit 1
