#!/usr/bin/env bash
# Pasang override systemd dari deploy/systemd/ ke /etc/systemd/system.
#   sudo bash tools/install-overrides.sh [--enable] [--no-prune]
# Aman diulang. Override tetap berlaku setelah install-native.sh dijalankan ulang.
#   --enable    : aktifkan dan jalankan semua collector dan timer ekspor.
#   --no-prune  : jangan hapus file .conf di /etc yang sudah tidak ada di repo.
# Collector tidak pernah direstart oleh skrip ini (restart = gap data). Timer dijadwal ulang
# agar OnCalendar yang baru berlaku; perubahan limit service berlaku pada run ekspor berikutnya.
set -euo pipefail

ROOT="${ROOT:-}"   # khusus uji: pasang ke direktori ini dan lewati systemctl
SRC="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEPLOY="$SRC/deploy/systemd"
UNITS="$ROOT/etc/systemd/system"
EXCHANGES=(binance bybit okx bitget)
ENABLE=0
PRUNE=1

for arg in "$@"; do
  case "$arg" in
    --enable)   ENABLE=1 ;;
    --no-prune) PRUNE=0 ;;
    -h|--help)  sed -n '2,9p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) echo "opsi tidak dikenal: $arg" >&2; exit 1 ;;
  esac
done

if [[ -z "$ROOT" && $EUID -ne 0 ]]; then echo "jalankan dengan sudo" >&2; exit 1; fi
[[ -d "$DEPLOY" ]] || { echo "tidak ada $DEPLOY" >&2; exit 1; }

n=0
while IFS= read -r -d '' f; do
  rel="${f#"$DEPLOY"/}"
  install -D -m 0644 "$f" "$UNITS/$rel"
  echo "   pasang $rel"
  n=$((n + 1))
done < <(find "$DEPLOY" -type f -name '*.conf' -print0 | sort -z)
(( n > 0 )) || { echo "tidak ada file .conf di $DEPLOY" >&2; exit 1; }

# Hapus .conf di direktori drop-in yang dikelola repo bila filenya sudah tidak ada di repo
# (mis. daily.conf yang diganti hourly.conf). Direktori yang tidak ada di repo tidak disentuh.
pruned=0
if (( PRUNE )); then
  while IFS= read -r -d '' d; do
    rel="${d#"$DEPLOY"/}"
    [[ -d "$UNITS/$rel" ]] || continue
    while IFS= read -r -d '' f; do
      name="$(basename "$f")"
      if [[ ! -f "$d/$name" ]]; then
        rm -f "$f"
        echo "   hapus  $rel/$name"
        pruned=$((pruned + 1))
      fi
    done < <(find "$UNITS/$rel" -maxdepth 1 -type f -name '*.conf' -print0)
  done < <(find "$DEPLOY" -type d -name '*.d' -print0)
fi

if [[ -n "$ROOT" ]]; then echo "(uji) systemctl dilewati; $n dipasang, $pruned dihapus"; exit 0; fi

systemctl daemon-reload
systemctl reset-failed 'vega-export@*.service' 2>/dev/null || true

if (( ENABLE )); then
  for ex in "${EXCHANGES[@]}"; do
    systemctl enable --now "vega-collector@$ex.service" "vega-export@$ex.timer"
  done
fi

# Jadwalkan ulang timer yang sedang aktif agar OnCalendar baru dipakai. Collector tidak disentuh.
for ex in "${EXCHANGES[@]}"; do
  systemctl try-restart "vega-export@$ex.timer"
done

echo "selesai: $n override terpasang, $pruned dihapus"
systemctl list-timers 'vega-export@*' --no-pager