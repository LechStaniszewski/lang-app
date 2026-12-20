#!/usr/bin/env sh
# Startup & setup script for Home Assistant -> VPS reverse SSH tunnel + Nginx HTTPS proxy.
#
# Place this file at /config/tutor_tunnel.sh on Home Assistant and make it executable
# (chmod +x /config/tutor_tunnel.sh). Set connection values in configuration.yaml under
# shell_command, where they are passed to this script as environment variables.
#
# Usage:
#   /config/tutor_tunnel.sh setup-vps   # One-time: configure Nginx HTTPS + TLS + firewall + SELinux on VPS
#   /config/tutor_tunnel.sh daemon      # Start auto-reconnecting SSH tunnel in background (for HA startup)
#   /config/tutor_tunnel.sh start       # Run auto-reconnecting SSH tunnel in foreground
#   /config/tutor_tunnel.sh stop        # Stop background SSH tunnel
#   /config/tutor_tunnel.sh status      # Show tunnel status and last log lines

set -eu

SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"

VPS_HOST="${VPS_HOST:-}"
VPS_USER="${VPS_USER:-opc}"
SSH_KEY="${SSH_KEY:-/config/.ssh/vps.key}"
DOMAIN="${DOMAIN:-}"
PUBLIC_PORT="${PUBLIC_PORT:-8199}"
REMOTE_TUNNEL_PORT="${REMOTE_TUNNEL_PORT:-8200}"
LOCAL_HOST="${LOCAL_HOST:-127.0.0.1}"
LOCAL_PORT="${LOCAL_PORT:-8199}"
CERT_MODE="${CERT_MODE:-letsencrypt}"

PID_FILE="${PID_FILE:-/tmp/tutor_tunnel.pid}"
LOG_FILE="${LOG_FILE:-${SCRIPT_DIR}/tutor_tunnel.log}"
RUNTIME_KEY=""

die() {
  echo "ERROR: $*" >&2
  exit 1
}

require_config() {
  [ -n "$VPS_HOST" ] || die "VPS_HOST is not set. Set it in Home Assistant shell_command or export it."
  [ -f "$SSH_KEY" ] || die "SSH key not found at ${SSH_KEY}."
  command -v ssh >/dev/null 2>&1 || die "'ssh' binary is not installed in this environment."
}

prepare_key() {
  # Copy key to /tmp with strict 0600 permissions so ssh never rejects it on /config mounts.
  RUNTIME_KEY="/tmp/tutor_tunnel_key.$$"
  cp "$SSH_KEY" "$RUNTIME_KEY"
  chmod 600 "$RUNTIME_KEY"
}

cleanup_key() {
  if [ -n "$RUNTIME_KEY" ] && [ -f "$RUNTIME_KEY" ]; then
    rm -f "$RUNTIME_KEY"
  fi
}

default_domain() {
  if [ -n "$DOMAIN" ]; then
    printf '%s' "$DOMAIN"
  else
    printf '%s.sslip.io' "$(printf '%s' "$VPS_HOST" | tr '.' '-')"
  fi
}

is_running() {
  if [ -f "$PID_FILE" ]; then
    pid="$(cat "$PID_FILE" 2>/dev/null || true)"
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      return 0
    fi
  fi
  return 1
}

setup_vps() {
  require_config
  target_domain="$(default_domain)"
  prepare_key
  trap cleanup_key EXIT INT TERM

  echo "Configuring Nginx HTTPS on ${VPS_USER}@${VPS_HOST}:${PUBLIC_PORT} -> 127.0.0.1:${REMOTE_TUNNEL_PORT} (domain: ${target_domain}, cert: ${CERT_MODE})..."

  ssh -i "$RUNTIME_KEY" \
    -o StrictHostKeyChecking=accept-new \
    -o ConnectTimeout=15 \
    "${VPS_USER}@${VPS_HOST}" \
    "TARGET_DOMAIN='${target_domain}' VPS_HOST='${VPS_HOST}' PUBLIC_PORT='${PUBLIC_PORT}' REMOTE_TUNNEL_PORT='${REMOTE_TUNNEL_PORT}' CERT_MODE='${CERT_MODE}' sh -s" <<'REMOTE_EOF'
set -eu

FIREWALL_CHANGED=0

ensure_firewall_service() {
  service_name="$1"
  if sudo firewall-cmd --permanent --query-service="$service_name" >/dev/null 2>&1; then
    echo "SKIP: firewalld already allows service ${service_name}."
  elif sudo firewall-cmd --permanent --add-service="$service_name" >/dev/null 2>&1; then
    FIREWALL_CHANGED=1
    echo "Added firewalld service ${service_name}."
  fi
}

ensure_firewall_port() {
  port_number="$1"
  if sudo firewall-cmd --permanent --query-port="${port_number}/tcp" >/dev/null 2>&1; then
    echo "SKIP: firewalld already allows TCP port ${port_number}."
  elif sudo firewall-cmd --permanent --add-port="${port_number}/tcp" >/dev/null 2>&1; then
    FIREWALL_CHANGED=1
    echo "Added firewalld TCP port ${port_number}."
  fi
}

reload_firewall_if_changed() {
  if [ "$FIREWALL_CHANGED" -eq 1 ]; then
    sudo firewall-cmd --reload >/dev/null 2>&1 || true
    FIREWALL_CHANGED=0
  fi
}

if command -v dnf >/dev/null 2>&1; then
  if rpm -q nginx >/dev/null 2>&1; then
    echo "SKIP: Nginx is already installed."
  else
    sudo dnf install -y nginx
  fi
  if [ "$CERT_MODE" = "selfsigned" ] && ! command -v openssl >/dev/null 2>&1; then
    sudo dnf install -y openssl
  fi
  if [ "$CERT_MODE" != "selfsigned" ] && ! command -v certbot >/dev/null 2>&1; then
    if ! sudo dnf install -y certbot >/dev/null 2>&1; then
      # Oracle Linux provides Certbot in ol9_developer_EPEL; make it visible for this install.
      if sudo dnf install -y oracle-epel-release-el9 >/dev/null 2>&1; then
        sudo dnf --enablerepo=ol9_developer_EPEL install -y certbot
      else
        # RHEL/Alma/Rocky use EPEL.
        sudo dnf install -y epel-release 2>/dev/null || true
        sudo dnf install -y certbot
      fi
    fi
  elif [ "$CERT_MODE" != "selfsigned" ]; then
    echo "SKIP: Certbot is already installed."
  fi
elif command -v apt-get >/dev/null 2>&1; then
  APT_PACKAGES=""
  if ! command -v nginx >/dev/null 2>&1; then
    APT_PACKAGES="${APT_PACKAGES} nginx"
  else
    echo "SKIP: Nginx is already installed."
  fi
  if [ "$CERT_MODE" = "selfsigned" ]; then
    if ! command -v openssl >/dev/null 2>&1; then
      APT_PACKAGES="${APT_PACKAGES} openssl"
    fi
  else
    if ! command -v certbot >/dev/null 2>&1; then
      APT_PACKAGES="${APT_PACKAGES} certbot"
    else
      echo "SKIP: Certbot is already installed."
    fi
  fi
  if [ -n "$APT_PACKAGES" ]; then
    sudo apt-get update -y
    sudo apt-get install -y $APT_PACKAGES
  else
    echo "SKIP: Required packages are already installed."
  fi
else
  echo "ERROR: Neither dnf nor apt-get found; install nginx and certbot manually." >&2
  exit 1
fi

if [ "$CERT_MODE" = "selfsigned" ]; then
  SSL_CERT="/etc/nginx/ssl/tutor.crt"
  SSL_KEY="/etc/nginx/ssl/tutor.key"
  if [ ! -d /etc/nginx/ssl ]; then
    sudo mkdir -p /etc/nginx/ssl
  fi
  if [ ! -f "$SSL_CERT" ] || [ ! -f "$SSL_KEY" ]; then
    sudo openssl req -x509 -nodes -days 365 -newkey rsa:2048 \
      -keyout "$SSL_KEY" \
      -out "$SSL_CERT" \
      -subj "/CN=${VPS_HOST}" \
      -addext "subjectAltName=IP:${VPS_HOST},DNS:${TARGET_DOMAIN}"
  else
    echo "SKIP: Self-signed certificate already exists."
  fi
else
  SSL_CERT="/etc/letsencrypt/live/${TARGET_DOMAIN}/fullchain.pem"
  SSL_KEY="/etc/letsencrypt/live/${TARGET_DOMAIN}/privkey.pem"
  if [ ! -f "$SSL_CERT" ] || [ ! -f "$SSL_KEY" ]; then
    if command -v firewall-cmd >/dev/null 2>&1; then
      ensure_firewall_service http
      reload_firewall_if_changed
    fi
    NGINX_WAS_RUNNING=0
    if sudo systemctl is-active --quiet nginx; then
      NGINX_WAS_RUNNING=1
      sudo systemctl stop nginx
    fi
    CERT_OK=0
    if sudo certbot certonly --standalone --non-interactive --agree-tos --register-unsafely-without-email -d "$TARGET_DOMAIN"; then
      CERT_OK=1
    fi
    if [ "$NGINX_WAS_RUNNING" -eq 1 ]; then
      sudo systemctl start nginx || true
    fi
    if [ "$CERT_OK" -ne 1 ]; then
      echo "ERROR: Certbot failed. Ensure TCP port 80 is open in your cloud Security List and DNS resolves to ${VPS_HOST}." >&2
      exit 1
    fi
  else
    echo "SKIP: Let's Encrypt certificate already exists."
  fi
fi

CONF_DIR="/etc/nginx/conf.d"
if [ ! -d "$CONF_DIR" ]; then
  sudo mkdir -p "$CONF_DIR"
fi
CONF_FILE="${CONF_DIR}/english-tutor.conf"
TMP_CONF="$(mktemp)"
trap 'rm -f "$TMP_CONF"' EXIT

sudo tee "$TMP_CONF" >/dev/null <<NGINX_EOF
server {
    listen ${PUBLIC_PORT} ssl;
    listen [::]:${PUBLIC_PORT} ssl;
    server_name ${TARGET_DOMAIN};

    ssl_certificate     ${SSL_CERT};
    ssl_certificate_key ${SSL_KEY};

    location / {
        proxy_pass http://127.0.0.1:${REMOTE_TUNNEL_PORT};
        proxy_http_version 1.1;
        proxy_set_header Upgrade \$http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header Host \$host;
        proxy_set_header X-Forwarded-For \$proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto https;
        proxy_read_timeout 3600s;
        proxy_send_timeout 3600s;
    }
}
NGINX_EOF

NGINX_CONFIG_CHANGED=0
if sudo cmp -s "$TMP_CONF" "$CONF_FILE"; then
  echo "SKIP: Nginx configuration is already current."
else
  sudo install -m 0644 "$TMP_CONF" "$CONF_FILE"
  NGINX_CONFIG_CHANGED=1
  echo "Updated Nginx configuration."
fi
rm -f "$TMP_CONF"
trap - EXIT

# Oracle Linux / RHEL SELinux permissions for Nginx port & upstream proxy
if command -v setsebool >/dev/null 2>&1; then
  SELINUX_BOOL="$(getsebool httpd_can_network_connect 2>/dev/null || true)"
  case "$SELINUX_BOOL" in
    *'--> on') echo "SKIP: SELinux httpd_can_network_connect is already on." ;;
    *) sudo setsebool -P httpd_can_network_connect 1 || true ;;
  esac
fi
if command -v semanage >/dev/null 2>&1; then
  if sudo semanage port -l | awk -v port="$PUBLIC_PORT" '$1 == "http_port_t" && $2 == "tcp" { for (i = 3; i <= NF; i++) { gsub(/,/, "", $i); if ($i == port) found = 1 } } END { exit !found }'; then
    echo "SKIP: SELinux already labels TCP port ${PUBLIC_PORT} as http_port_t."
  else
    sudo semanage port -a -t http_port_t -p tcp "$PUBLIC_PORT" 2>/dev/null || \
      sudo semanage port -m -t http_port_t -p tcp "$PUBLIC_PORT" || true
  fi
fi

# Open firewall port on VPS
if command -v firewall-cmd >/dev/null 2>&1; then
  ensure_firewall_port "$PUBLIC_PORT"
  reload_firewall_if_changed
fi

sudo nginx -t
NGINX_WAS_ACTIVE=0
if sudo systemctl is-active --quiet nginx; then
  NGINX_WAS_ACTIVE=1
fi
if [ "$NGINX_WAS_ACTIVE" -eq 1 ] && sudo systemctl is-enabled --quiet nginx; then
  echo "SKIP: Nginx is already enabled and running."
else
  sudo systemctl enable --now nginx
fi
if [ "$NGINX_CONFIG_CHANGED" -eq 1 ] && [ "$NGINX_WAS_ACTIVE" -eq 1 ]; then
  sudo systemctl reload nginx
else
  echo "SKIP: Nginx reload is not needed."
fi

echo "DONE: Nginx HTTPS is listening on port ${PUBLIC_PORT}."
echo "Open: https://${TARGET_DOMAIN}:${PUBLIC_PORT}/"
echo "Reminder: ensure TCP port ${PUBLIC_PORT} (and 80 for Let's Encrypt) is allowed in your cloud VCN Security List."
REMOTE_EOF
}

run_tunnel_loop() {
  require_config
  prepare_key
  trap 'cleanup_key; rm -f "$PID_FILE"; exit 0' EXIT INT TERM
  echo "$$" > "$PID_FILE"

  echo "[$(date -Iseconds 2>/dev/null || date)] Starting tunnel loop: ${VPS_USER}@${VPS_HOST} 127.0.0.1:${REMOTE_TUNNEL_PORT} -> ${LOCAL_HOST}:${LOCAL_PORT}"
  while true; do
    ssh -i "$RUNTIME_KEY" \
      -N \
      -R "127.0.0.1:${REMOTE_TUNNEL_PORT}:${LOCAL_HOST}:${LOCAL_PORT}" \
      -o ServerAliveInterval=60 \
      -o ServerAliveCountMax=3 \
      -o ExitOnForwardFailure=yes \
      -o StrictHostKeyChecking=accept-new \
      -o BatchMode=yes \
      "${VPS_USER}@${VPS_HOST}" || true
    echo "[$(date -Iseconds 2>/dev/null || date)] Tunnel disconnected; reconnecting in 10s..."
    sleep 10
  done
}

start_daemon() {
  require_config
  if is_running; then
    echo "Tunnel already running (PID $(cat "$PID_FILE"))."
    exit 0
  fi
  rm -f "$PID_FILE"
  nohup "$0" start </dev/null >>"$LOG_FILE" 2>&1 &
  sleep 1
  if is_running; then
    echo "Tunnel started in background (PID $(cat "$PID_FILE"), log: ${LOG_FILE})."
  else
    echo "Tunnel failed to start. Check ${LOG_FILE}." >&2
    exit 1
  fi
}

stop_daemon() {
  if ! is_running; then
    rm -f "$PID_FILE"
    echo "Tunnel is not running."
    exit 0
  fi
  pid="$(cat "$PID_FILE")"
  kill "$pid" 2>/dev/null || true
  rm -f "$PID_FILE"
  # Also clean up child ssh process bound to this exact remote forward.
  pkill -f "127.0.0.1:${REMOTE_TUNNEL_PORT}:${LOCAL_HOST}:${LOCAL_PORT}" 2>/dev/null || true
  echo "Tunnel stopped (PID ${pid})."
}

show_status() {
  if is_running; then
    echo "Tunnel RUNNING (PID $(cat "$PID_FILE"))."
  else
    echo "Tunnel STOPPED."
  fi
  if [ -f "$LOG_FILE" ]; then
    echo "--- Recent log (${LOG_FILE}) ---"
    tail -n 10 "$LOG_FILE"
  fi
}

ACTION="${1:-start}"
case "$ACTION" in
  setup-vps) setup_vps ;;
  start) run_tunnel_loop ;;
  daemon) start_daemon ;;
  stop) stop_daemon ;;
  status) show_status ;;
  *)
    die "Unknown command '${ACTION}'. Use: setup-vps | daemon | start | stop | status"
    ;;
esac
