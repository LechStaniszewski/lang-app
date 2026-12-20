# English Tutor — Home Assistant App

AI voice tutor powered by the Gemini Live API, with real-time error tracking, grammar/pronunciation drills, and vocabulary practice for English, French, German, and Spanish.

## Configuration

| Option | Default | Description |
| --- | --- | --- |
| `gemini_api_key` | *(unset)* | Your Google Gemini API key. Required for live voice sessions and AI grading; offline fallback checks work without it. |
| `gemini_live_model` | `models/gemini-live-1` | Gemini Live model identifier for real-time audio. |
| `gemini_check_model` | `gemini-2.5-flash` | Gemini model identifier for vocabulary and pronunciation grading. |
| `ui_language` | `en` | Default interface language (`en`, `fr`, `de`, `es`). Each user can override it with the in-app language selector. |
| `learning_language` | `en` | Default language taught by the tutor (`en`, `fr`, `de`, `es`). Each user can choose a different language in the app. |
| `trust_ingress_user` | `false` | When `true`, users opening the app from the Home Assistant sidebar (Ingress) are signed in automatically using their Home Assistant username. Direct LAN and external reverse proxy requests still require username/password login. |
| `admin_users` | *(unset)* | Optional comma-separated usernames allowed to view the **Admin** dashboard (e.g. `leszek,alice`). When unset, the first registered user is automatically admin. |
| `log_level` | `info` | Uvicorn log verbosity (`debug`, `info`, `warning`, `error`). |

After signing in, open **Language settings** in the app header to choose the interface language and learning language. The interface language changes labels and messages; the learning language changes the tutoring conversation, grammar and error drills, vocabulary material, pronunciation sentences, and saved progress. Each selection is remembered in that browser. Explanations use the selected interface language when helpful.

## Admin Dashboard

The **Admin Dashboard** is shown only to administrators using the local Home Assistant Ingress URL (for example, `http://homeassistant.local:8123/2924e67f_english_tutor`) on a desktop or laptop. On phones, or when opened through any other host or direct/reverse-proxy URL, even an administrator is shown the learner learning dashboard instead. The ingress token in the URL may differ between installations.

- Summary KPIs (total/active users, active logins, voice sessions & minutes, errors & mastery, vocab checks, pronunciation pass rate, tracked events)
- Feature usage breakdown across all tools (voice sessions, drills, checks, reviews, exports, auth)
- 30-day daily activity chart (events, voice sessions, errors, active users)
- Per-language summary with average tutor level/focus settings, vocabulary mastery, grammar-error mastery, pronunciation pass rate, and voice tutoring time
- 30-day per-language progress charts for vocabulary and pronunciation scores, grammar review success, and speaking practice minutes. Speaking time is a practice-duration indicator, not an assessed fluency score.
- Error category mastery and vocabulary module breakdowns
- Per-user statistics table with CSV export (`/api/admin/export.csv`)
- Per-user detail selector with language-specific skill levels, speaking time, 30-day progress, and vocabulary-category scores and time
- Recent voice sessions (duration, drills, errors, audio chunks) and filterable activity log
- System info (version, DB size, model IDs, Gemini key status, admin mode)
- Vocabulary test results by category and learner, including estimated score level, accuracy, attempts, words tested, elapsed time, and daily progress.

### Vocabulary test

Learner accounts—and administrators outside the local Home Assistant desktop view—open to a standard voice tutoring conversation. Grammar, pronunciation, vocabulary practice, and the vocabulary test are optional activities in the navigation or extra-practice controls. Vocabulary Practice is a topic browser with spoken tutor drills, not a second assessment. The category list is shown only when configuring the single vocabulary test. It adapts to phone and desktop screens. The test bank contains 1,000 English terms with Polish clues, organized into 10 categories and 100 subcategories (10 words per subcategory). All categories are selected by default. Each selected category is tested separately with one random question from each of its 10 subcategories. The browser speaks each Polish clue and recognizes the learner's spoken English answer; answers and review words are not shown as typed text. This requires a secure browser context and browser support for speech recognition and speech synthesis (Chrome or Edge recommended). The browser's Web Speech implementation handles recognition, so its audio-processing policy depends on the browser provider. Recognized text is sent to the app for scoring but is not retained as an individual answer transcript.

Learners can review their accuracy, 1–10 estimated category level, test count, and server-recorded time spent for every category, plus a daily accuracy chart. The level is calculated from the learner's cumulative category-test accuracy and is not a formal CEFR assessment. Administrators can see the same category-level results for each learner and aggregate category totals in the dashboard. Only completed tests contribute score and time metrics.

### Network

- **Ingress** is enabled on internal port `8199`.
- **Direct port** `8199/tcp` is mapped by default so you can reach the app directly on your LAN (`http://<home-assistant-ip>:8199`) or point a reverse proxy to it. Clear the port in the **Network** section if you only want Ingress access.

## Persistence

User accounts, sessions, error logs, vocabulary mastery, and completed vocabulary-test results and timings are stored in `/data/tutor.db`, which persists across restarts/updates and is included in Home Assistant backups.

## Accessing Locally & Remotely

> **Microphone requirement:** Spoken tutoring and vocabulary tests require **HTTPS** or `localhost`, plus browser support for speech recognition and speech synthesis. Plain `http://<lan-ip>:8199` is suitable for login and administrator features; use Home Assistant Ingress over HTTPS or a TLS reverse proxy for voice learning.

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

#### VPS Reverse SSH Tunnel

The English Tutor app can provision Nginx/TLS on a VPS and maintain the reverse SSH tunnel itself. Open the app's **Configuration** page and set:

- Enable VPS reverse SSH tunnel.
- VPS host or IP address and SSH user. The SSH user needs passwordless `sudo` for VPS setup.
- SSH private key. Paste the complete key into the hidden field as one line, replacing each line break with the two characters `\n`. Use a key without a passphrase because the tunnel starts unattended.
- Optional TLS domain. Leave it empty to use the IP-based `sslip.io` hostname.
- VPS HTTPS port and VPS tunnel port. Defaults are `8199` and `8200`.
- TLS certificate mode. Let's Encrypt needs public TCP port `80` to reach the VPS.

Save the options and restart the app. On each start with the tunnel enabled, it checks the VPS Nginx, certificate, SELinux, and firewall setup in the background, then maintains the SSH tunnel with automatic reconnects. The setup requires passwordless `sudo` on the VPS. Also allow TCP port `80` (for Let's Encrypt) and the configured HTTPS port in the cloud firewall or VCN security list. The app's local tunnel target is its own port `8199`. Self-signed certificates show a browser trust warning.

Home Assistant stores the key as a hidden app option and includes app data in backups, so protect those backups accordingly.

Remove the old `tutor_tunnel_start` shell command and startup automation if you installed the previous script-based setup. Delete the old `/config/tutor_tunnel.sh`, `/config/tutor_tunnel.env`, and copied private-key file if present. The app now starts the tunnel with its own lifecycle.

## Security Notes

- If you enable `trust_ingress_user: true`, the backend only honors `X-Remote-User-Name` when the raw TCP peer IP is `172.30.32.2` (Home Assistant Supervisor's Ingress proxy). Uvicorn runs with `--no-proxy-headers` so `X-Forwarded-For` cannot spoof the Supervisor IP.
- Session cookies automatically receive the `Secure` flag when accessed over HTTPS (including behind a reverse proxy setting `X-Forwarded-Proto: https`).
