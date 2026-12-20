# English Tutor (Home Assistant App)

This repository packages the **English Tutor** FastAPI + Gemini Live API voice tutoring PWA as a **Home Assistant App** (formerly Add-on) with support for:

- **Home Assistant Ingress** (sidebar panel, works on LAN and remotely through HA's remote access / reverse proxy)
- **Direct LAN access** on port `8199` (`http://<home-assistant-ip>:8199`)
- **External reverse proxy access** (Nginx / Nginx Proxy Manager, Caddy, Traefik, Cloudflare Tunnel — at root `/` or under a subpath like `/tutor/`)
- **Optional VPS HTTPS tunnel** (Nginx/TLS provisioning and reconnecting reverse SSH tunnel managed by the app)
- **Admin-only desktop dashboard** (available only through local Home Assistant Ingress on desktop; other URLs and phone screens show the learner dashboard; includes selectable per-user language summaries and 30-day skill trends, feature usage, category-level vocabulary scores and time, speaking practice time, voice session metrics, error/vocab breakdowns, filterable activity log, and CSV export)
- **One optional voice vocabulary test** (the learner dashboard opens to a standard voice tutoring session; a separate topic browser offers spoken tutor drills, while the only test uses 1,000 English–Polish word pairs across 10 categories and 100 subcategories)
- **Language-specific learning analytics** for English, French, German, and Spanish
- **Persistent storage** in `/data/tutor.db` (included in Home Assistant backups)

## Repository Structure

```text
repository.yaml                # Home Assistant App repository metadata
english_tutor/
  config.yaml                  # HA App manifest (Ingress, port 8199, options/schema)
  Dockerfile                   # Multi-arch build (amd64, aarch64) on HA base-python
  requirements.txt             # Python dependencies
  run.sh                       # Startup script reading HA options via bashio
  tutor_tunnel.sh              # VPS Nginx/TLS setup and reverse SSH tunnel helper
  main.py                      # FastAPI backend + Ingress/subpath-aware PWA frontend
  DOCS.md                      # In-app Home Assistant documentation tab
  translations/en.yaml         # UI labels/descriptions for Configuration tab
  translations/ui.json         # Interface translations
  translations/learning_content.json # Vocabulary and pronunciation material for French, German, and Spanish
  translations/vocabulary_test_content.json # English–Polish category test bank (1,000 terms)
  test_vocabulary_test.py       # Vocabulary catalog and persistence tests
```

## Install in Home Assistant

### Option 1: From GitHub Repository (Recommended)

1. Push this repository to GitHub (`https://github.com/LechStaniszewski/lang-app`).
2. In Home Assistant, go to **Settings → Apps → App Store** (in older versions: **Add-ons → Add-on Store**).
3. Click the **⋮** menu (top right) → **Repositories**.
4. Add `https://github.com/LechStaniszewski/lang-app`.
5. Refresh the store, select **English Tutor**, and click **Install**.
6. Open the **Configuration** tab, set your `gemini_api_key` (and optionally `trust_ingress_user: true` or the VPS tunnel options), then click **Save** and **Start**.

### Option 2: Local Copy

Copy the `english_tutor/` folder to `/addons/english_tutor/` on your Home Assistant host, refresh the App Store, and install it from the **Local apps** section.

## Accessing the App

See [english_tutor/DOCS.md](english_tutor/DOCS.md) for full LAN, Ingress, and reverse proxy snippets (Nginx / Nginx Proxy Manager, Caddy, Cloudflare Tunnel, and subpath proxying).

> **Note on microphone access:** Spoken tutoring and vocabulary tests require HTTPS (or `localhost`) and a browser with speech recognition and speech synthesis support. For the best compatibility, open the app through Home Assistant Ingress over HTTPS or via your HTTPS reverse proxy.

## Local Development (Without Home Assistant)

```bash
cd english_tutor
pip install -r requirements.txt
TUTOR_DB_PATH=../tutor.db python3 -m uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

Set `GEMINI_API_KEY` in your shell or in `english_tutor/.env` (note: explicit environment variables take precedence over `.env`). Both `/` and `/test` serve the PWA.
