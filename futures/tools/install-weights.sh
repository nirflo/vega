#!/usr/bin/env bash
# Pasang perekam bobot index (service).  sudo bash futures/tools/install-weights.sh
set -euo pipefail
[[ $EUID -eq 0 && -n "${SUDO_USER:-}" && "$SUDO_USER" != root ]] || { echo "jalankan lewat sudo dari user biasa"; exit 1; }
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PREFIX=/opt/vega-um; GRP="$(id -gn "$SUDO_USER")"
install -d "$PREFIX/bin"
install -m 0755 "$DIR/tools/index_weights.py" "$PREFIX/bin/"
command -v restorecon >/dev/null && restorecon -R "$PREFIX"
install -d -o "$SUDO_USER" -g "$GRP" -m 0750 "$DIR/data" "$DIR/data/index"
cat > /etc/systemd/system/vega-um-weights.service <<EOF
[Unit]
Description=Vega futures: rekam bobot index
After=network-online.target
Wants=network-online.target

[Service]
User=$SUDO_USER
Group=$GRP
ExecStart=/usr/bin/python3 $PREFIX/bin/index_weights.py --out $DIR/data/index
Restart=always
RestartSec=10
MemoryMax=100M
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=read-only
ReadWritePaths=$DIR/data/index

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now vega-um-weights.service
