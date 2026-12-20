#!/usr/bin/with-contenv bashio
set -euo pipefail

if bashio::config.has_value 'gemini_api_key'; then
    export GEMINI_API_KEY="$(bashio::config 'gemini_api_key')"
else
    export GEMINI_API_KEY=""
    bashio::log.warning "gemini_api_key is not set. Live voice tutoring is disabled; offline vocabulary/pronunciation checks still work."
fi

export GEMINI_LIVE_MODEL="$(bashio::config 'gemini_live_model')"
export GEMINI_CHECK_MODEL="$(bashio::config 'gemini_check_model')"
export TRUST_INGRESS_USER="$(bashio::config 'trust_ingress_user')"
if bashio::config.has_value 'admin_users'; then
    export ADMIN_USERS="$(bashio::config 'admin_users')"
else
    export ADMIN_USERS=""
fi
export APP_VERSION="1.0.4"
export TUTOR_DB_PATH="/data/tutor.db"
export INGRESS_TRUSTED_IPS="172.30.32.2"
LOG_LEVEL="$(bashio::config 'log_level')"

tunnel_config() {
    local key="$1"
    local fallback="$2"
    if bashio::config.has_value "$key"; then
        bashio::config "$key"
    else
        printf '%s' "$fallback"
    fi
}

mkdir -p /data

if bashio::config.true 'tunnel_enabled'; then
    export VPS_HOST="$(tunnel_config 'tunnel_vps_host' '')"
    export VPS_USER="$(tunnel_config 'tunnel_vps_user' 'opc')"
    export SSH_KEY="$(tunnel_config 'tunnel_ssh_key_path' '/config/vps.key')"
    export DOMAIN="$(tunnel_config 'tunnel_domain' '')"
    export PUBLIC_PORT="$(tunnel_config 'tunnel_public_port' '8199')"
    export REMOTE_TUNNEL_PORT="$(tunnel_config 'tunnel_remote_port' '8200')"
    export LOCAL_HOST="127.0.0.1"
    export LOCAL_PORT="8199"
    export CERT_MODE="$(tunnel_config 'tunnel_certificate_mode' 'letsencrypt')"
    export PID_FILE="/tmp/tutor_tunnel.pid"
    export LOG_FILE="/dev/stdout"

    if [ -z "$VPS_HOST" ]; then
        bashio::log.warning "SSH tunnel is enabled, but tunnel_vps_host is empty. The app will start without the tunnel."
    elif [ ! -r "$SSH_KEY" ]; then
        bashio::log.warning "SSH tunnel is enabled, but the key file is not readable at ${SSH_KEY}. The app will start without the tunnel."
    else
        bashio::log.info "Checking VPS Nginx and TLS setup for ${VPS_HOST} in the background."
        /usr/local/bin/tutor_tunnel.sh setup-vps >/dev/stdout 2>&1 &
        if /usr/local/bin/tutor_tunnel.sh daemon; then
            bashio::log.info "SSH reverse tunnel started."
        else
            bashio::log.warning "SSH reverse tunnel did not start. Check the app log for details."
        fi
    fi
fi

bashio::log.info "Starting English Tutor on port 8199 (db: ${TUTOR_DB_PATH}, trust_ingress_user: ${TRUST_INGRESS_USER})"

# Keep --no-proxy-headers so request.client.host stays the true peer IP
# (preventing X-Forwarded-For spoofing of Home Assistant Supervisor 172.30.32.2).
exec python3 -m uvicorn main:app \
    --host 0.0.0.0 \
    --port 8199 \
    --no-proxy-headers \
    --log-level "${LOG_LEVEL}"
