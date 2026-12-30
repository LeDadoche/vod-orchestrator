# VOD Orchestrator

> [!NOTE]
> **AI Disclosure:** The codebase, web interface, and documentation of this project were generated with AI assistance (directed, tested, and configured by the repository maintainer). Review the code before running it in production.

Automated live-stream and VOD archiving pipeline from **CHZZK** and **Twitch** to **YouTube**, with lightweight CPU-only Overwatch 2 map chapter generation and a local stdlib Web UI.

## Overview

VOD Orchestrator monitors configured CHZZK and Twitch channels, records live broadcasts (`streamlink` primary with `yt-dlp` fallback), replaces local recordings with official VODs once published (including Twitch CloudFront recovery for unlisted/sub-only streams), optionally detects Overwatch 2 map transitions using CPU-only OCR (`RapidOCR` + ONNX Runtime), and uploads videos to YouTube via `youtubeuploader` with quota tracking and retry scheduling.

Designed for self-hosted operation on Windows 11 and Linux (headless / `systemd`), with no GPU requirement and no Node.js or external database dependency.

### Scope & Limitations

- Non-commercial personal archiving; respects YouTube Data API v3 daily quota limits (default 10,000 units/day, Pacific Time reset).
- Twitch hidden/deleted VOD recovery relies on Twitch Helix live capture (`broadcast_id` + `started_at`) and open JSON indexers such as `vodvod.top`; it does not bypass Cloudflare or anti-bot challenges.
- Two separate OAuth tokens are intentionally used: `request.token` for `youtubeuploader` uploads, and `yt_chapters_token.json` for `retro_chapitres.py` description updates.

## Prerequisites

- **Python 3.11+** (tested on Python 3.12)
- **FFmpeg** on `PATH`
- **External binaries**:
  - [`youtubeuploader`](https://github.com/porjo/youtubeuploader) (`youtubeuploader.exe` on Windows or `youtubeuploader` on Linux)
  - Optional for CHZZK VOD catch-up: `chzzk-vod-downloader-v2` (configured via `cvdv2_dir` in `config.json`)
- **Credentials**:
  - Google OAuth Desktop client (`client_secrets.json`) with YouTube Data API v3 enabled
  - Optional: Twitch Developer App (`twitch_client_id` / `twitch_client_secret`) for Helix live detection and broadcast IDs
  - Optional: Discord webhook URLs and/or Healthchecks.io ping URL

## Installation

```bash
python -m venv .venv

# Windows (PowerShell)
.\.venv\Scripts\Activate.ps1

# Linux / macOS
source .venv/bin/activate

pip install -r requirements.txt
```

Place the `youtubeuploader` binary in the repository root (or set `youtubeuploader_bin` in `config.json` / `ORCH_YOUTUBEUPLOADER_BIN`).

## Configuration

Copy the provided templates and edit them locally (all local config and secret files are git-ignored):

```bash
cp config.example.json config.json          # or config.linux.example.json on Linux
cp streamers.example.json streamers.json
cp secrets.json.example secrets.json
```

| File | Purpose |
| --- | --- |
| `config.json` | Storage paths (`base_dir`), polling/catch-up intervals, disk thresholds, OCR settings, quota limits, Web UI host/port, Discord event templates, Twitch recovery sources. |
| `streamers.json` | Watched channels (`nom`, `plateforme`: `chzzk` or `twitch`, `id_ou_url`, `visibilite_youtube`, `auto_upload`, `auto_chapters`, `lang_ocr_chapitres`, `format_chapitres`, `playlist_ids`, `description_defaut`). |
| `secrets.json` | Sensitive values never logged or committed: `twitch_client_id`, `twitch_client_secret`, `web_ui_token`, `discord_webhook_url`, `discord_webhook_uploads`, `discord_webhook_alertes`, `healthchecks_ping_url`. |
| `client_secrets.json` | Google Cloud OAuth 2.0 client JSON used by `youtubeuploader` and `retro_chapitres.py`. |

### Environment Variables (optional, recommended on Linux)

| Variable | Description |
| --- | --- |
| `ORCH_CONFIG_DIR` | Directory containing `config.json`, `streamers.json`, `ow2_maps.json` |
| `ORCH_STATE_DIR` | Directory for runtime state (`state.json`, `historique_vods.json`, `vod_catalog.json`, `vods_ignorees.json`, `quota_usage.json`, `backups_descriptions/`) |
| `ORCH_SECRETS_DIR` | Directory for `secrets.json`, `client_secrets.json`, OAuth tokens, and cookies |
| `ORCH_LOGS_DIR` | Log output directory |
| `ORCH_DATA_DIR` | Overrides `base_dir` (disposable recordings, `upload_queue/`, `failed_uploads/`, `final_vods/`) |
| `ORCH_WEB_HOST` / `ORCH_WEB_PORT` | Overrides Web UI bind address and port (default `127.0.0.1:8080`) |
| `ORCH_WEB_TOKEN` | Overrides `web_ui_token` from `secrets.json` (recommended when binding `0.0.0.0`) |

## Usage

### Run the orchestrator (daemon + embedded Web UI)

```bash
# Windows
start_orchestrateur.bat

# Linux / macOS
./start_orchestrateur.sh

# Direct Python invocation
python orchestrateur.py
```

By default, the Web UI is available at `http://127.0.0.1:8080` (dashboard, VOD management & centralized catalog, system health graphs, live SSE logs, interactive OCR preview, streamer CRUD, and hot-reload configuration).

To run the Web UI standalone in read/management mode without the daemon:

```bash
python web_ui.py
# or on Windows: start_web_ui.bat
```

### Standalone CLI Utilities

```bash
# Detect Overwatch 2 map chapters on a local video
python ow2_chapters.py path/to/video.mp4 --lang ko --format ko_en

# Sync Overwatch 2 map list from the OverFast API
python ow2_chapters.py --sync-maps

# Retroactively preview chapters on an existing YouTube video (dry-run by default)
python retro_chapitres.py --video <YOUTUBE_VIDEO_ID>

# Apply detected chapters to YouTube (creates a JSON backup in backups_descriptions/ first)
python retro_chapitres.py --video <YOUTUBE_VIDEO_ID> --apply

# Create and verify a SHA-256 critical data backup archive
python backup_critique.py --output-dir ./backups_critiques --keep 14
python backup_critique.py --verify ./backups_critiques/<archive>.tar.gz
```

### Optional: 24/7 Twitch Watcher on a GL.iNet / OpenWrt Router

When the host computer is off, live starts are missed and hidden Twitch VODs can only be found through a third-party indexer. The small shell script in [guetteur/](guetteur/) runs on an always-on router: every 2 minutes it asks the official Twitch API which configured channels are live, and it publishes the stream ID and start time of each finished stream on the LAN.

```bash
# Install or update (reads secrets.json and streamers.json, then connects over SSH)
python guetteur/installer_guetteur.py

python guetteur/installer_guetteur.py --statut         # show the watcher state
python guetteur/installer_guetteur.py --desinstaller   # remove everything
```

Then add `http://<router>/guetteur/{login}.json` as a custom Twitch recovery source in the Web UI. The router fetches the channel list from the running application, so new channels are followed automatically. The application never gets access to the router; it checks the watcher every 5 minutes and sends a Discord alert when a problem lasts.

The Twitch API credentials are copied to the router and are readable only by its administrator. Developed for a GL.iNet Flint 2.

### Linux `systemd` Deployment

Ready-to-edit unit files are included: [orchestrateur-vod.service](orchestrateur-vod.service), [orchestrateur-vod-backup.service](orchestrateur-vod-backup.service), and [orchestrateur-vod-backup.timer](orchestrateur-vod-backup.timer). See [MIGRATION_LINUX_USFF.md](MIGRATION_LINUX_USFF.md) for the full Linux setup guide.

## Tests

```bash
python -m pytest -v tests/
```

## License

This project is licensed under the [MIT License](LICENSE).
