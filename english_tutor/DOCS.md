# English Tutor — Home Assistant App

AI voice English tutor powered by the Gemini Live API, with real-time error tracking, grammar/pronunciation drills, and verified vocabulary mastery.

## Configuration

| Option | Default | Description |
| --- | --- | --- |
| `gemini_api_key` | *(unset)* | Your Google Gemini API key. Required for live voice sessions and AI grading; offline fallback checks work without it. |
| `gemini_live_model` | `models/gemini-live-1` | Gemini Live model identifier for real-time audio. |
| `gemini_check_model` | `gemini-2.5-flash` | Gemini model identifier for vocabulary and pronunciation grading. |
| `trust_ingress_user` | `false` | When `true`, users opening the app from the Home Assistant sidebar (Ingress) are signed in automatically using their Home Assistant username. Direct LAN and external reverse proxy requests still require username/password login. |
| `log_level` | `info` | Uvicorn log verbosity (`debug`, `info`, `warning`, `error`). |

### Network

- **Ingress** is enabled on internal port `8099`.
- **Direct port** `8099/tcp` is mapped by default so you can reach the app directly on your LAN (`http://<home-assistant-ip>:8099`) or point a reverse proxy to it. Clear the port in the **Network** section if you only want Ingress access.

## Persistence

User accounts, sessions, error logs, and vocabulary mastery are stored in `/data/tutor.db`, which persists across restarts/updates and is included in Home Assistant backups.

## Accessing Locally & Remotely

> **Microphone requirement:** Modern browsers only allow microphone access (`getUserMedia`) on **HTTPS** origins or `localhost`. Plain `http://<lan-ip>:8099` works for login, vocabulary checks, error review, and CSV export, while live voice sessions require HTTPS (via Home Assistant Ingress over HTTPS or a TLS reverse proxy).

### Option A: Through Home Assistant Ingress (Recommended)

Open **English Tutor** from the Home Assistant sidebar (or **Open Web UI**). This works automatically both on your local network and remotely whenever Home Assistant itself is accessible remotely (Nabu Casa, Cloudflare Tunnel, Nginx Proxy Manager, Caddy, etc.). No extra reverse proxy rule is needed.

### Option B: Direct Reverse Proxy (External Standalone URL)

Forward your HTTPS domain to `http://<home-assistant-ip>:8099` with **WebSocket support** enabled.

#### Nginx / Nginx Proxy Manager

- Forward Scheme: `http`, Hostname/IP: `<home-assistant-ip>`, Port: `8099`
- Enable **Websockets Support** and **Block Common Exploits** / **Force SSL**
- For a custom Nginx server block:

```nginx
location / {
    proxy_pass http://<home-assistant-ip>:8099;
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
    proxy_pass http://<home-assistant-ip>:8099/;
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
    reverse_proxy <home-assistant-ip>:8099
}
```

*(Caddy automatically forwards WebSocket upgrades and `X-Forwarded-Proto`.)*

#### Cloudflare Tunnel

Add a Public Hostname pointing to `http://<home-assistant-ip>:8099`. Cloudflare Tunnel supports WebSockets automatically.

## Security Notes

- If you enable `trust_ingress_user: true`, the backend only honors `X-Remote-User-Name` when the raw TCP peer IP is `172.30.32.2` (Home Assistant Supervisor's Ingress proxy). Uvicorn runs with `--no-proxy-headers` so `X-Forwarded-For` cannot spoof the Supervisor IP.
- Session cookies automatically receive the `Secure` flag when accessed over HTTPS (including behind a reverse proxy setting `X-Forwarded-Proto: https`).
