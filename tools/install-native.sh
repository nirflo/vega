#!/usr/bin/env bash
# Pasang Vega sebagai service systemd native (Rocky 9 / keluarga RHEL).
#   sudo bash tools/install-native.sh [--bin-dir DIR] [--duckdb-lib /path/libduckdb.so]
# Aman diulang: file /etc/vega/*.env yang sudah ada tidak ditimpa.
# Port siaran event: binance 9510, bybit 9511, okx 9512, bitget 9513 (hanya 127.0.0.1).
# Log event biner per jam ada di $DATA/<bursa>/log; exporter mengubahnya jadi Parquet di $DATA/<bursa>/events lalu menghapusnya.
# --out pada EXPORT_ARGS hanya dipakai untuk membersihkan Parquet snapshot lama sesuai --keep-days.
# Build binary tetap dengan caramu; skrip ini hanya memasang hasil di ./build.
set -euo pipefail

ROOT="${ROOT:-}"   # khusus uji: pasang ke direktori ini dan lewati perintah sistem
SRC="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_SRC="${BIN_SRC:-$SRC/build}"
DUCK_LIB="${DUCK_LIB:-}"
PREFIX=/opt/vega
DATA="${VEGA_DATA:-$SRC/data}"
CONF=/etc/vega
SVC_USER="${SUDO_USER:-$(id -un)}"; SVC_GROUP="$(id -gn "$SVC_USER")"
[[ "$SVC_USER" != root ]] || { echo "jalankan lewat sudo dari user biasa, bukan root"; exit 1; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --bin-dir)     BIN_SRC="$2"; shift 2 ;;
    --duckdb-lib)  DUCK_LIB="$2"; shift 2 ;;
    *) echo "opsi tidak dikenal: $1" >&2; exit 1 ;;
  esac
done

log() { printf '\033[1m==> %s\033[0m\n' "$*"; }
sys() { if [[ -n "$ROOT" ]]; then echo "   (lewati) $*"; else "$@"; fi; }
if [[ -z "$ROOT" && $EUID -ne 0 ]]; then echo "jalankan dengan sudo" >&2; exit 1; fi

# systemd harus benar-benar berjalan (di WSL bawaannya mati). Tanpa itu, perintah systemctl dilewati.
HAVE_SYSTEMD="${HAVE_SYSTEMD:-}"
if [[ -z "$HAVE_SYSTEMD" ]]; then
  if [[ -d /run/systemd/system ]]; then HAVE_SYSTEMD=1; else HAVE_SYSTEMD=0; fi
fi
svc() {
  if (( ! HAVE_SYSTEMD )); then echo "   (dilewati, systemd belum jalan) systemctl $*"
  elif [[ -n "$ROOT" ]]; then echo "   (lewati) systemctl $*"
  else systemctl "$@"; fi
}
read_env_key() {  # $1 = file, $2 = nama variabel; cetak nilainya tanpa tanda kutip
  sed -n "s/^[[:space:]]*\(export[[:space:]]\{1,\}\)\{0,1\}$2=//p" "$1" | tail -n1 | tr -d '\r' | sed "s/^[\"']//; s/[\"']\$//"
}

[[ -f "$BIN_SRC/collector" ]] || { echo "tidak ada $BIN_SRC/collector (build dulu)" >&2; exit 1; }
if [[ -z "$DUCK_LIB" ]]; then
  for c in "$SRC/third_party/duckdb/libduckdb.so" /usr/local/lib/libduckdb.so \
           /usr/local/lib64/libduckdb.so /usr/lib64/libduckdb.so; do
    if [[ -f "$c" ]]; then DUCK_LIB="$c"; break; fi
  done
fi
if [[ -f "$BIN_SRC/exporter" && ! -f "$DUCK_LIB" ]]; then
  echo "exporter ada tapi libduckdb.so tidak ketemu; beri --duckdb-lib /path/libduckdb.so" >&2
  exit 1
fi

log "paket sistem"
need=()
command -v chronyd >/dev/null || need+=(chrony)
if command -v getenforce >/dev/null && [[ "$(getenforce)" != Disabled ]]; then
  command -v semanage >/dev/null || need+=(policycoreutils-python-utils)
fi
if (( ${#need[@]} )); then sys dnf -y install "${need[@]}"; fi
svc enable --now chronyd

log "user dan direktori"
if [[ -z "$ROOT" ]]; then
  id "$SVC_USER" &>/dev/null || useradd --system --home-dir "$DATA" --shell /sbin/nologin "$SVC_USER"
fi
install -d -m 0755 "$ROOT$PREFIX/bin" "$ROOT$PREFIX/lib"
install -d -m 0750 "$ROOT$CONF"
for d in "" /binance /bybit /okx /bitget /tmp /reports; do install -d -m 0750 "$ROOT$DATA$d"; [[ -n "$ROOT" ]] || chown "$SVC_USER:$SVC_GROUP" "$DATA$d"; done

log "binary ke $PREFIX"
for b in collector exporter soak_check lat_probe live_reader loop_probe evlog; do
  if [[ -f "$BIN_SRC/$b" ]]; then install -m 0755 "$BIN_SRC/$b" "$ROOT$PREFIX/bin/$b"; echo "   $b"; fi
done
if [[ -f "$DUCK_LIB" ]]; then install -m 0755 "$DUCK_LIB" "$ROOT$PREFIX/lib/libduckdb.so"; echo "   libduckdb.so"; fi

if [[ -z "$ROOT" ]]; then
  for b in "$PREFIX"/bin/*; do
    miss="$(LD_LIBRARY_PATH=$PREFIX/lib ldd "$b" 2>&1 | grep 'not found' || true)"
    if [[ -n "$miss" ]]; then echo "PERINGATAN: $b kekurangan library:"; echo "$miss"; fi
  done
fi

if [[ -z "$ROOT" ]] && command -v getenforce >/dev/null && [[ "$(getenforce)" != Disabled ]]; then
  log "SELinux: label binary, library, dan data"
  semanage fcontext -a -t bin_t "$PREFIX/bin(/.*)?" 2>/dev/null || semanage fcontext -m -t bin_t "$PREFIX/bin(/.*)?"
  semanage fcontext -a -t lib_t "$PREFIX/lib(/.*)?" 2>/dev/null || semanage fcontext -m -t lib_t "$PREFIX/lib(/.*)?"
  restorecon -R "$PREFIX" "$DATA"
fi

log "unit systemd"
UNITS="$ROOT/etc/systemd/system"
install -d "$UNITS"

cat > "$UNITS/vega-collector@.service" <<'EOF'
[Unit]
Description=Vega collector (%i)
After=network-online.target chronyd.service
Wants=network-online.target
StartLimitIntervalSec=0

[Service]
Type=simple
User=vega
Group=vega
EnvironmentFile=/etc/vega/%i.env
Environment=LD_LIBRARY_PATH=/opt/vega/lib MALLOC_ARENA_MAX=2
WorkingDirectory=/var/lib/vega
ExecStart=/opt/vega/bin/collector $VEGA_ARGS
Restart=always
RestartSec=5
TimeoutStopSec=20
LimitNOFILE=4096
# Batas kasar; sesuaikan setelah mengukur RssAnon (lihat catatan pemasangan).
MemoryMax=400M
OOMScoreAdjust=-300
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
ReadWritePaths=/var/lib/vega

[Install]
WantedBy=multi-user.target
EOF

cat > "$UNITS/vega-export@.service" <<'EOF'
[Unit]
Description=Vega export Parquet (%i)
After=network-online.target

[Service]
Type=oneshot
User=vega
Group=vega
EnvironmentFile=/etc/vega/%i.env
Environment=LD_LIBRARY_PATH=/opt/vega/lib HOME=/var/lib/vega
WorkingDirectory=/var/lib/vega
# flock: export antar bursa berjalan bergantian, jadi puncak memori tidak bertumpuk.
ExecStart=/usr/bin/flock /var/lib/vega/.export.lock /opt/vega/bin/exporter $EXPORT_ARGS
TimeoutStartSec=30min
# DuckDB dibatasi --mem-mb 2000; batas unit harus di atasnya.
MemoryMax=2500M
Nice=10
IOSchedulingClass=idle
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
ReadWritePaths=/var/lib/vega
EOF

cat > "$UNITS/vega-export@.timer" <<'EOF'
[Unit]
Description=Vega export tiap jam (%i)

[Timer]
OnCalendar=*:05
Persistent=true

[Install]
WantedBy=timers.target
EOF

sed -i -e "s#User=vega#User=$SVC_USER#" -e "s#Group=vega#Group=$SVC_GROUP#" -e "s#/var/lib/vega#$DATA#g" -e "s#ProtectHome=yes#ProtectHome=read-only#" "$UNITS/vega-collector@.service" "$UNITS/vega-export@.service"
log "file konfigurasi $CONF/*.env (yang sudah ada tidak ditimpa)"
write_env() {  # $1 = nama; isi dari stdin
  local f="$ROOT$CONF/$1.env"
  if [[ -e "$f" ]]; then echo "   $1.env sudah ada, dibiarkan"; return 0; fi
  cat > "$f"; chmod 0600 "$f"; echo "   dibuat $f"
}
API_KEY=GANTI_DENGAN_API_KEY
if [[ -f "$SRC/.env" ]]; then
  k="$(read_env_key "$SRC/.env" BINANCE_API_KEY)"
  if [[ -n "$k" ]]; then API_KEY="$k"; echo "   BINANCE_API_KEY diambil dari $SRC/.env (nilainya tidak ditampilkan)"; fi
fi
EXP="--keep-days 7 --mem-mb 2000 --threads 1 --shard-rows 1000000 --tmp-dir $DATA/tmp/duck"

write_env binance <<EOF
BINANCE_API_KEY=$API_KEY
VEGA_ARGS=--log-dir $DATA/binance/log --feed binance --conns 3 --event-port 9510
EXPORT_ARGS=--log-dir $DATA/binance/log --events-out $DATA/binance/events --out $DATA/binance/parquet $EXP
EOF
write_env bybit <<EOF
VEGA_ARGS=--log-dir $DATA/bybit/log --feed bybit --conns 3 --event-port 9511
EXPORT_ARGS=--log-dir $DATA/bybit/log --events-out $DATA/bybit/events --out $DATA/bybit/parquet $EXP
EOF
write_env okx <<EOF
VEGA_ARGS=--log-dir $DATA/okx/log --feed okx --conns 3 --event-port 9512
EXPORT_ARGS=--log-dir $DATA/okx/log --events-out $DATA/okx/events --out $DATA/okx/parquet $EXP
EOF
write_env bitget <<EOF
VEGA_ARGS=--log-dir $DATA/bitget/log --feed bitget --conns 3 --event-port 9513
EXPORT_ARGS=--log-dir $DATA/bitget/log --events-out $DATA/bitget/events --out $DATA/bitget/parquet $EXP
EOF

log "batas ukuran journal"
install -d "$ROOT/etc/systemd/journald.conf.d"
cat > "$ROOT/etc/systemd/journald.conf.d/vega.conf" <<'EOF'
[Journal]
SystemMaxUse=200M
MaxRetentionSec=14day
EOF
svc restart systemd-journald
svc daemon-reload

cat <<EOF

Selesai. Langkah berikutnya:
  1. isi API key:    sudo vi $CONF/binance.env
  2. uji sebentar:   sudo -u $SVC_USER env LD_LIBRARY_PATH=$PREFIX/lib $PREFIX/bin/collector --feed sim --symbols 10 --db $DATA/smoke.db   (Ctrl+C, lalu: sudo rm $DATA/smoke.db*)
  3. jalankan:       sudo systemctl enable --now vega-collector@binance.service vega-export@binance.timer
  4. lihat log:      journalctl -u vega-collector@binance -f
EOF

if (( ! HAVE_SYSTEMD )); then
  cat <<'EOF'

PERHATIAN: systemd belum jalan di mesin ini, jadi service belum bisa diaktifkan.
File sudah terpasang. Kalau ini WSL, tambahkan ke /etc/wsl.conf (cek isinya dulu, jangan menimpa):
  [boot]
  systemd=true
lalu dari PowerShell: wsl --shutdown, buka WSL lagi, dan jalankan skrip ini sekali lagi
(aman diulang; ia akan mengaktifkan chronyd dan memuat unit).
EOF
fi
