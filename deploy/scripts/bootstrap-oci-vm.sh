#!/usr/bin/env bash
# One-time idempotent setup for co-hosting OpenArchive on the existing OCI Oracle Linux 9 ARM VM.
# Run as root (via sudo) on the OCI VM from a directory containing the `deploy/` files.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

echo "=== 1. Creating openarchive user and directories ==="
if ! id -u openarchive >/dev/null 2>&1; then
  useradd --system --create-home --home-dir /home/openarchive --shell /bin/bash openarchive
  passwd -l openarchive >/dev/null 2>&1 || true
fi

mkdir -p /opt/open-archive/objects /opt/open-archive/sql/oracle/migrations /var/log/open-archive
chown -R openarchive:openarchive /opt/open-archive /var/log/open-archive
chmod 0750 /opt/open-archive /var/log/open-archive

echo "=== 2. Preparing persistent OAuth state directory on block volume (/var/lib/caddy/open-archive) ==="
# /var/lib/caddy is mounted on the persistent 50 GB OCI block volume; allow traverse (0751)
# so openarchive can store remote_mcp_state.json persistently without reading Caddy certs.
chmod 0751 /var/lib/caddy
mkdir -p /var/lib/caddy/open-archive
chown openarchive:openarchive /var/lib/caddy/open-archive
chmod 0700 /var/lib/caddy/open-archive

echo "=== 3. Ensuring OCI CLI is installed for openarchive ==="
if [[ ! -x /home/openarchive/bin/oci ]]; then
  sudo -u openarchive bash -c "curl -fsSL https://raw.githubusercontent.com/oracle/oci-cli/master/scripts/install/install.sh | bash -s -- --accept-all-defaults"
fi
mkdir -p /home/openarchive/.oci
cat > /home/openarchive/.oci/config <<'EOF'
[DEFAULT]
region=us-phoenix-1
EOF
chown -R openarchive:openarchive /home/openarchive/.oci
chmod 0700 /home/openarchive/.oci
chmod 0600 /home/openarchive/.oci/config

echo "=== 4. Installing start wrapper, systemd unit, and logrotate config ==="
install -m 0755 -o root -g root "${DEPLOY_DIR}/scripts/open-archive-start.sh" /usr/local/bin/open-archive-start.sh
install -m 0644 -o root -g root "${DEPLOY_DIR}/systemd/open-archive.service" /etc/systemd/system/open-archive.service

cat > /etc/logrotate.d/open-archive <<'EOF'
/var/log/open-archive/*.log {
    daily
    rotate 7
    compress
    delaycompress
    missingok
    notifempty
    create 0640 openarchive openarchive
    sharedscripts
}
EOF

systemctl daemon-reload
systemctl enable open-archive

echo "=== 5. Updating Caddyfile for archive.slightlyperplexed.com ==="
if ! grep -q "archive.slightlyperplexed.com" /etc/caddy/Caddyfile; then
  printf '\n' >> /etc/caddy/Caddyfile
  cat "${DEPLOY_DIR}/Caddyfile.snippet" >> /etc/caddy/Caddyfile
fi
caddy validate --config /etc/caddy/Caddyfile
systemctl reload caddy

echo "=== Bootstrap complete! ==="
echo "Next: deploy /opt/open-archive/open_archive + /opt/open-archive/sql/oracle/migrations/ and run:"
echo "  sudo systemctl restart open-archive"
echo "  curl -fsS http://127.0.0.1:3000/.well-known/oauth-protected-resource"
