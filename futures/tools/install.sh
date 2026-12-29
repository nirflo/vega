#!/usr/bin/env bash
# Pasang service futures saja. Tidak menyentuh /opt/vega, /etc/vega, atau unit spot.
#   sudo bash futures/tools/install.sh      (setelah build di futures/build)
set -euo pipefail
[[ $EUID -eq 0 && -n "${SUDO_USER:-}" && "$SUDO_USER" != root ]] || { echo "jalankan lewat sudo dari user biasa"; exit 1; }
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA="$DIR/data"; PREFIX=/opt/vega-um; GRP="$(id -gn "$SUDO_USER")"
LIB="$DIR/../third_party/duckdb/libduckdb.so"
[[ -f "$LIB" ]] || LIB=/opt/vega/lib/libduckdb.so
for f in "$DIR/build/collector_um" "$DIR/build/exporter_um" "$LIB"; do [[ -f "$f" ]] || { echo "tidak ada $f"; exit 1; }; done
install -d "$PREFIX/bin" "$PREFIX/lib"
install -m 0755 "$DIR"/build/{collector_um,exporter_um,evlog,live_reader} "$PREFIX/bin/"
install -m 0755 "$LIB" "$PREFIX/lib/libduckdb.so"
install -d -o "$SUDO_USER" -g "$GRP" -m 0750 "$DATA" "$DATA/log" "$DATA/events" "$DATA/tmp"
if command -v getenforce >/dev/null && [[ "$(getenforce)" != Disabled ]]; then
  for p in "bin_t $PREFIX/bin(/.*)?" "lib_t $PREFIX/lib(/.*)?"; do
    read -r t path <<<"$p"; semanage fcontext -a -t "$t" "$path" 2>/dev/null || semanage fcontext -m -t "$t" "$path"
  done
  restorecon -R "$PREFIX" "$DATA"
fi
COMMON="User=$SUDO_USER
Group=$GRP
Environment=LD_LIBRARY_PATH=$PREFIX/lib HOME=$DATA
WorkingDirectory=$DATA
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=read-only
PrivateTmp=yes
ReadWritePaths=$DATA"
cat > /etc/systemd/system/vega-um-collector.service <<EOF
[Unit]
Description=Vega futures collector (Binance USD-M)
After=network-online.target chronyd.service
Wants=network-online.target
StartLimitIntervalSec=0

[Service]
$COMMON
ExecStart=$PREFIX/bin/collector_um --log-dir $DATA/log --event-port 9610 --cache-sec 5
Restart=always
RestartSec=5
MemoryMax=400M

[Install]
WantedBy=multi-user.target
EOF
cat > /etc/systemd/system/vega-um-export.service <<EOF
[Unit]
Description=Vega futures export Parquet

[Service]
Type=oneshot
$COMMON
ExecStart=$PREFIX/bin/exporter_um --log-dir $DATA/log --events-out $DATA/events --keep-days 7 --mem-mb 1200 --threads 1 --shard-rows 1000000 --zstd-level 19 --tmp-dir $DATA/tmp/duck
TimeoutStartSec=30min
MemoryMax=1500M
Nice=10
IOSchedulingClass=idle
EOF
cat > /etc/systemd/system/vega-um-export.timer <<'EOF'
[Unit]
Description=Vega futures export tiap jam

[Timer]
OnCalendar=*:20
Persistent=true

[Install]
WantedBy=timers.target
EOF
systemctl daemon-reload
echo "Jalankan: sudo systemctl enable --now vega-um-collector.service vega-um-export.timer"
