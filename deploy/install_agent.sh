#!/usr/bin/env bash
# Install the IPFIX guest traffic agent on a Linux VM.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PREFIX="${PREFIX:-/opt/ipfix-agent}"
CONFIG_DIR="${CONFIG_DIR:-/etc/ipfix-agent}"
LOG_DIR="${LOG_DIR:-/var/log/ipfix-agent}"
SERVICE_DST="/etc/systemd/system/ipfix-agent.service"
PYTHON="${PYTHON:-python3}"

if [[ "$(id -u)" -ne 0 ]]; then
  echo "Run as root (sudo)." >&2
  exit 1
fi

if ! command -v "$PYTHON" >/dev/null 2>&1; then
  echo "python3 is required" >&2
  exit 1
fi

echo "Installing IPFIX agent into ${PREFIX}"
id -u ipfix-agent >/dev/null 2>&1 || \
  useradd --system --home "$PREFIX" --shell /sbin/nologin ipfix-agent

mkdir -p "$PREFIX" "$CONFIG_DIR" "$LOG_DIR" "$PREFIX/docs"
rm -rf "$PREFIX/ipfix_agent"
cp -a "$ROOT/ipfix_agent" "$PREFIX/ipfix_agent"
if [[ -f "$ROOT/docs/IPFIX_AGENT.md" ]]; then
  cp -a "$ROOT/docs/IPFIX_AGENT.md" "$PREFIX/docs/IPFIX_AGENT.md"
fi

if [[ ! -f "$CONFIG_DIR/config.json" ]]; then
  cp "$ROOT/config/ipfix-agent.json" "$CONFIG_DIR/config.json"
  TOKEN="$(head -c 32 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 32)"
  "$PYTHON" - "$CONFIG_DIR/config.json" "$TOKEN" <<'PY'
import json, sys
path, token = sys.argv[1], sys.argv[2]
with open(path) as f:
    cfg = json.load(f)
cfg["auth_token"] = token
with open(path, "w") as f:
    json.dump(cfg, f, indent=2)
    f.write("\n")
print("Generated auth_token in", path)
PY
else
  echo "Keeping existing ${CONFIG_DIR}/config.json"
fi

chown -R ipfix-agent:ipfix-agent "$PREFIX" "$LOG_DIR"
chown root:ipfix-agent "$CONFIG_DIR/config.json"
chmod 0640 "$CONFIG_DIR/config.json"

cat > "$SERVICE_DST" <<EOF
[Unit]
Description=IPFIX guest traffic-generation agent
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=ipfix-agent
Group=ipfix-agent
WorkingDirectory=${PREFIX}
Environment=PYTHONPATH=${PREFIX}
Environment=IPFIX_AGENT_CONFIG=${CONFIG_DIR}/config.json
EnvironmentFile=-${CONFIG_DIR}/environment
ExecStart=${PYTHON} -m ipfix_agent --config ${CONFIG_DIR}/config.json
Restart=on-failure
RestartSec=3
LimitNOFILE=4096
TasksMax=64
MemoryMax=512M
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=${LOG_DIR} ${CONFIG_DIR}
RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable ipfix-agent.service
systemctl restart ipfix-agent.service
systemctl --no-pager --full status ipfix-agent.service || true

echo
echo "Installed. Example health check:"
echo "  TOKEN=\$(python3 -c 'import json;print(json.load(open(\"${CONFIG_DIR}/config.json\"))[\"auth_token\"])')"
echo "  curl -sS -H \"Authorization: Bearer \$TOKEN\" http://127.0.0.1:8743/v1/health"
echo
echo "Uninstall instructions: ${PREFIX}/docs/IPFIX_AGENT.md"
