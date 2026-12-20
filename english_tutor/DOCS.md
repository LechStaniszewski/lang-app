# English Tutor — Home Assistant App

AI voice English tutor powered by the Gemini Live API, with real-time error tracking, grammar/pronunciation drills, and verified vocabulary mastery.

## Configuration

| Option | Default | Description |
| --- | --- | --- |
| `gemini_api_key` | *(unset)* | Your Google Gemini API key. Required for live voice sessions and AI grading; offline fallback checks work without it. |
| `gemini_live_model` | `models/gemini-live-1` | Gemini Live model identifier for real-time audio. |
| `gemini_check_model` | `gemini-2.5-flash` | Gemini model identifier for vocabulary and pronunciation grading. |
| `trust_ingress_user` | `false` | When `true`, users opening the app from the Home Assistant sidebar (Ingress) are signed in automatically using their Home Assistant username. Direct LAN and external reverse proxy requests still require username/password login. |
| `admin_users` | *(unset)* | Optional comma-separated usernames allowed to view the **Admin** dashboard (e.g. `leszek,alice`). When unset, the first registered user is automatically admin. |
| `log_level` | `info` | Uvicorn log verbosity (`debug`, `info`, `warning`, `error`). |

## Admin Dashboard

Admin users see an **Admin** tab in the app (also directly reachable at `/admin`) with:

- Summary KPIs (total/active users, active logins, voice sessions & minutes, errors & mastery, vocab checks, pronunciation pass rate, tracked events)
- Feature usage breakdown across all tools (voice sessions, drills, checks, reviews, exports, auth)
- 14-day daily activity chart (events, voice sessions, errors, active users)
- Error category mastery and vocabulary module breakdowns
- Per-user statistics table with CSV export (`/api/admin/export.csv`)
- Recent voice sessions (duration, drills, errors, audio chunks) and filterable activity log
- System info (version, DB size, model IDs, Gemini key status, admin mode)

### Network

- **Ingress** is enabled on internal port `8199`.
- **Direct port** `8199/tcp` is mapped by default so you can reach the app directly on your LAN (`http://<home-assistant-ip>:8199`) or point a reverse proxy to it. Clear the port in the **Network** section if you only want Ingress access.

## Persistence

User accounts, sessions, error logs, and vocabulary mastery are stored in `/data/tutor.db`, which persists across restarts/updates and is included in Home Assistant backups.

## Accessing Locally & Remotely

> **Microphone requirement:** Modern browsers only allow microphone access (`getUserMedia`) on **HTTPS** origins or `localhost`. Plain `http://<lan-ip>:8199` works for login, vocabulary checks, error review, and CSV export, while live voice sessions require HTTPS (via Home Assistant Ingress over HTTPS or a TLS reverse proxy).

### Option A: Through Home Assistant Ingress (Recommended)

Open **English Tutor** from the Home Assistant sidebar (or **Open Web UI**). This works automatically both on your local network and remotely whenever Home Assistant itself is accessible remotely (Nabu Casa, Cloudflare Tunnel, Nginx Proxy Manager, Caddy, etc.). No extra reverse proxy rule is needed.

### Option B: Direct Reverse Proxy (External Standalone URL)

Forward your HTTPS domain to `http://<home-assistant-ip>:8199` with **WebSocket support** enabled.

#### Nginx / Nginx Proxy Manager

- Forward Scheme: `http`, Hostname/IP: `<home-assistant-ip>`, Port: `8199`
- Enable **Websockets Support** and **Block Common Exploits** / **Force SSL**
- For a custom Nginx server block:

```nginx
location / {
    proxy_pass http://<home-assistant-ip>:8199;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_read_timeout 3600s;
}
```

If serving under a subpath (e.g. `/tutor/`), include a trailing-slash redirect:

```nginx
location = /tutor {
    return 301 /tutor/;
}

location /tutor/ {
    proxy_pass http://<home-assistant-ip>:8199/;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_read_timeout 3600s;
}
```

#### Caddy

```caddy
tutor.example.com {
    reverse_proxy <home-assistant-ip>:8199
}
```

*(Caddy automatically forwards WebSocket upgrades and `X-Forwarded-Proto`.)*

#### Cloudflare Tunnel

Add a Public Hostname pointing to `http://<home-assistant-ip>:8199`. Cloudflare Tunnel supports WebSockets automatically.

#### SSH Reverse Tunnel + Nginx HTTPS on a VPS (Automated Startup Script)

Use [scripts/tutor_tunnel.sh](../scripts/tutor_tunnel.sh) to configure Nginx HTTPS (port `8199` → loopback `8200`, TLS via Let's Encrypt or self-signed, SELinux, and firewall) and run an auto-reconnecting reverse SSH tunnel on Home Assistant startup:

1. Copy `scripts/tutor_tunnel.sh` to `/config/` on Home Assistant and run `chmod +x /config/tutor_tunnel.sh`.
2. Put the tunnel settings in Home Assistant `configuration.yaml`. Replace the example VPS address and SSH key path in both commands. The setup command runs in the background because Home Assistant shell commands have a 60-second timeout; its output is written to `/config/tutor_tunnel_setup.log`.

```yaml
shell_command:
  tutor_tunnel_setup_vps: >-
    nohup env VPS_HOST='203.0.113.10' VPS_USER='opc'
    SSH_KEY='/config/.ssh/vps.key' DOMAIN='203-0-113-10.sslip.io'
    PUBLIC_PORT='8199' REMOTE_TUNNEL_PORT='8200'
    LOCAL_HOST='127.0.0.1' LOCAL_PORT='8199' CERT_MODE='letsencrypt'
    /config/tutor_tunnel.sh setup-vps
    >/config/tutor_tunnel_setup.log 2>&1 </dev/null &
  tutor_tunnel_start: >-
    env VPS_HOST='203.0.113.10' VPS_USER='opc'
    SSH_KEY='/config/.ssh/vps.key' DOMAIN='203-0-113-10.sslip.io'
    PUBLIC_PORT='8199' REMOTE_TUNNEL_PORT='8200'
    LOCAL_HOST='127.0.0.1' LOCAL_PORT='8199' CERT_MODE='letsencrypt'
    /config/tutor_tunnel.sh daemon
```

3. Reload the Shell Command integration so Home Assistant picks up the new commands. Run `shell_command.tutor_tunnel_setup_vps` once from Developer Tools → Actions, then check `/config/tutor_tunnel_setup.log` for completion.
4. Add a startup automation in `automations.yaml`:

```yaml
- alias: "Start English Tutor HTTPS Tunnel"
  trigger:
    - platform: homeassistant
      event: start
  action:
    - action: shell_command.tutor_tunnel_start
```

## Security Notes

- If you enable `trust_ingress_user: true`, the backend only honors `X-Remote-User-Name` when the raw TCP peer IP is `172.30.32.2` (Home Assistant Supervisor's Ingress proxy). Uvicorn runs with `--no-proxy-headers` so `X-Forwarded-For` cannot spoof the Supervisor IP.
- Session cookies automatically receive the `Secure` flag when accessed over HTTPS (including behind a reverse proxy setting `X-Forwarded-Proto: https`).
