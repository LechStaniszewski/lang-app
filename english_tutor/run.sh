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
export APP_VERSION="1.0.3"
export TUTOR_DB_PATH="/data/tutor.db"
export INGRESS_TRUSTED_IPS="172.30.32.2"
LOG_LEVEL="$(bashio::config 'log_level')"

mkdir -p /data

bashio::log.info "Starting English Tutor on port 8199 (db: ${TUTOR_DB_PATH}, trust_ingress_user: ${TRUST_INGRESS_USER})"

# Keep --no-proxy-headers so request.client.host stays the true peer IP
# (preventing X-Forwarded-For spoofing of Home Assistant Supervisor 172.30.32.2).
exec python3 -m uvicorn main:app \
    --host 0.0.0.0 \
    --port 8199 \
    --no-proxy-headers \
    --log-level "${LOG_LEVEL}"
