# Migration Guide: Windows 11 to Linux USFF Server (24/7)

This guide covers migrating **VOD Orchestrator** from a Windows 11 host to a Linux USFF mini-PC (Debian 12 / Ubuntu Server 24.04) while preserving VOD history, OAuth tokens, streamer configurations, the secured Web UI, and automated daily backups.

---

## 1. Target Directory Layout on Linux USFF

Strict separation between **application code**, **critical state/config data**, and **disposable media files**:

| Directory | Purpose | Backed up? |
|---|---|---|
| `/opt/orchestrateur-vod/` | Python source code, `.venv/`, Linux `youtubeuploader` binary | Reproducible (Git / source) |
| `/var/lib/orchestrateur-vod/config/` | `config.json`, `streamers.json`, `ow2_maps.json` | **YES (daily)** |
| `/var/lib/orchestrateur-vod/state/` | `historique_vods.json`, `state.json`, `quota_usage.json`, `backups_descriptions/` | **YES (daily)** |
| `/var/lib/orchestrateur-vod/secrets/` | `secrets.json`, `client_secrets.json`, `request.token`, `yt_chapters_token.json`, `yt_cookies.txt`, `env` (`chmod 600`) | **By hand, encrypted** (`sauvegarde_secrets.py`) |
| `/var/lib/orchestrateur-vod/logs/` | `orchestrateur.log` (rotating 5x5 MB), `enregistrements/` | No |
| `/srv/vod_recordings/` | `temp_records/`, `temp_downloads/`, `upload_queue/`, `final_vods/`, `debug_crops/` | No (disposable) |
| `/var/backups/orchestrateur-vod/` | Critical `.tar.gz` archives (14-day rotation, ideally synced to a NAS, USB drive, or secondary host) | Backup destination |

---

## 2. Step 1 — Export Data from Windows 11

On the Windows host (inside the repository directory), create a verifiable archive containing configuration and state:

```powershell
python backup_critique.py --output-dir .\migration_export --keep 0
```

Verify the SHA-256 integrity of the generated archive:

```powershell
python backup_critique.py --verify .\migration_export\orchestrateur_backup_*.tar.gz
```

Secrets and tokens are never part of that archive, because it is not encrypted. Export them separately with 7-Zip (AES-256, password prompt), outside the repository directory:

```powershell
python sauvegarde_secrets.py D:\BACKUP\Secrets_VOD
```

*(Delete the `migration_export` directory on Windows once the transfer is complete.)*

---

## 3. Step 2 — Prepare the Linux USFF Host

### A. Required System Packages
```bash
sudo apt update
sudo apt install -y python3 python3-venv python3-pip ffmpeg curl unzip tzdata p7zip-full
```

### B. Create the Directory Tree (replace `vod` with the target Linux user if different)
```bash
sudo mkdir -p /opt/orchestrateur-vod \
  /var/lib/orchestrateur-vod/{config,state,secrets,logs} \
  /srv/vod_recordings \
  /var/backups/orchestrateur-vod

sudo chown -R vod:vod /opt/orchestrateur-vod /var/lib/orchestrateur-vod /srv/vod_recordings /var/backups/orchestrateur-vod
chmod 700 /var/lib/orchestrateur-vod/secrets /var/backups/orchestrateur-vod
```

### C. Copy the Codebase and Install the Python Virtual Environment
Copy the Python source files (`*.py`, `web_assets/`, `locales/`, `requirements*.txt`, `config.linux.example.json`, `*.service`, `*.timer`, `*.sh`) into `/opt/orchestrateur-vod/`, then run:

```bash
cd /opt/orchestrateur-vod
python3 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -r requirements.txt
chmod +x start_orchestrateur.sh stop_orchestrateur.sh
```

### D. Install the Linux `youtubeuploader` Binary (`amd64` or `arm64`)
Download the latest Linux release from GitHub (`porjo/youtubeuploader`) and place the executable binary at `/opt/orchestrateur-vod/youtubeuploader`:

```bash
chmod +x /opt/orchestrateur-vod/youtubeuploader
/opt/orchestrateur-vod/youtubeuploader -version
```

---

## 4. Step 3 — Import the Backup from Windows and Adjust `config.json`

Transfer the `.tar.gz` archive and the encrypted `orchestrateur_secrets_*.7z` archive to the Linux host via `scp`, then verify and extract them:

```bash
# 1. Verify SHA-256 integrity
/opt/orchestrateur-vod/.venv/bin/python /opt/orchestrateur-vod/backup_critique.py --verify ~/orchestrateur_backup_*.tar.gz

# 2. Extract to a temporary directory and copy each category
mkdir -p /tmp/restore_orch
tar -xzf ~/orchestrateur_backup_*.tar.gz -C /tmp/restore_orch

cp -a /tmp/restore_orch/config/*  /var/lib/orchestrateur-vod/config/
cp -a /tmp/restore_orch/state/*   /var/lib/orchestrateur-vod/state/

# 3. Extract the secrets directly into their final directory (7-Zip asks for the password)
7z x ~/orchestrateur_secrets_*.7z -o/var/lib/orchestrateur-vod/secrets/

# 4. Restrict permissions on secrets and clean up
chmod 600 /var/lib/orchestrateur-vod/secrets/*
rm -rf /tmp/restore_orch ~/orchestrateur_backup_*.tar.gz ~/orchestrateur_secrets_*.7z
```

**Important:** Replace `config.json` with the Linux template (or update any Windows `C:\...` paths inside it):

```bash
cp /opt/orchestrateur-vod/config.linux.example.json /var/lib/orchestrateur-vod/config/config.json
nano /var/lib/orchestrateur-vod/config/config.json
```

Pay particular attention to the following keys in `/var/lib/orchestrateur-vod/config/config.json`:
- `"base_dir": "/srv/vod_recordings"`
- `"youtubeuploader_bin": "/opt/orchestrateur-vod/youtubeuploader"`
- `"twitch_recovery_utiliser_cli_fallback": false` *(uses the native headless GQL resolver without tkinter)*
- `"final_vods_max_go": 80.0` *(adjust according to the available SSD capacity)*
- `"yt_dlp_cookies_file": "/var/lib/orchestrateur-vod/secrets/yt_cookies.txt"`
- `"web_ui_host": "0.0.0.0"` *(or `127.0.0.1` when running behind a reverse proxy such as Caddy)*

---

## 5. Step 4 — Enable `systemd` Services (24/7 Daemon + Daily Backup)

```bash
sudo cp /opt/orchestrateur-vod/orchestrateur-vod.service /etc/systemd/system/
sudo cp /opt/orchestrateur-vod/orchestrateur-vod-backup.service /etc/systemd/system/
sudo cp /opt/orchestrateur-vod/orchestrateur-vod-backup.timer /etc/systemd/system/

sudo systemctl daemon-reload
sudo systemctl enable --now orchestrateur-vod.service
sudo systemctl enable --now orchestrateur-vod-backup.timer
```

Immediate verification:

```bash
sudo systemctl status orchestrateur-vod.service
journalctl -u orchestrateur-vod.service -n 40 --no-pager
systemctl list-timers orchestrateur-vod-backup.timer
```

---

## 6. Secured Web UI Access (LAN + WireGuard)

1. Ensure `"web_ui_token"` is set in `/var/lib/orchestrateur-vod/secrets/secrets.json` (or `ORCH_WEB_TOKEN=...` in `/var/lib/orchestrateur-vod/secrets/env` with `chmod 600`).
2. On the Linux firewall (`ufw`), restrict port `8080` **strictly to the LAN subnet and WireGuard interface** (e.g., `wg0`):
   ```bash
   sudo ufw allow in on wg0 to any port 8080 proto tcp
   sudo ufw allow from 192.168.1.0/24 to any port 8080 proto tcp
   ```
3. The Web UI is then reachable from other LAN or VPN clients at `http://<USFF_IP>:8080`.

---

## 7. Headless OAuth Renewal over SSH

The `request.token` and `yt_chapters_token.json` files transfer directly. If `retro_chapitres.py` later needs re-authentication on a headless server without a local browser:

1. Open an SSH port-forwarding tunnel from a workstation with a browser:
   ```powershell
   ssh -L 8085:127.0.0.1:8085 <linux-user>@<USFF_IP>
   ```
2. On the Linux server, run:
   ```bash
   ORCH_CONFIG_DIR=/var/lib/orchestrateur-vod/config \
   ORCH_STATE_DIR=/var/lib/orchestrateur-vod/state \
   ORCH_SECRETS_DIR=/var/lib/orchestrateur-vod/secrets \
   /opt/orchestrateur-vod/.venv/bin/python /opt/orchestrateur-vod/retro_chapitres.py \
     --video <TEST_VIDEO_ID> --no-browser --oauth-port 8085
   ```
3. Open the printed Google authorization URL in the workstation browser; the OAuth callback is forwarded back to the Linux server through the SSH tunnel.

---

## 8. Disk Failure Tolerance (Off-Host Backups)

Each archive in `/var/backups/orchestrateur-vod/` is only a few dozen kilobytes. To survive a complete SSD failure on the mini-PC:
- Sync `/var/backups/orchestrateur-vod/` to a secondary storage target (NAS, external USB drive, another host via Syncthing/`rsync`/cron, or encrypted remote storage via `rclone`).
- In the event of SSD failure, full restoration on a replacement host takes under 5 minutes by replaying Steps 2 through 4 with the latest `.tar.gz` archive and the latest encrypted secrets archive.
- The daily archive does not contain the secrets. After every change of secret, YouTube sign-in, or cookies, run `ORCH_CONFIG_DIR=/var/lib/orchestrateur-vod/config ORCH_SECRETS_DIR=/var/lib/orchestrateur-vod/secrets .venv/bin/python sauvegarde_secrets.py <destination>` from `/opt/orchestrateur-vod`.

---

## 9. Optional Dedicated yt-dlp Proxy via Local Cloudflare WARP

To isolate retroactive chapter downloads from the host's main residential IP without affecting live capture or YouTube uploads, start the included local Cloudflare WARP sidecar (`docker-compose.warp.yml`):

```bash
cd /opt/orchestrateur-vod
docker compose -f docker-compose.warp.yml up -d
```

The container binds strictly to `127.0.0.1:1080` and persists its registration in `./warp_data` (ignored by Git). Verify connectivity through the local proxy:

```bash
curl -x http://127.0.0.1:1080 https://cloudflare.com/cdn-cgi/trace
```

Then enable it in `/var/lib/orchestrateur-vod/config/config.json` (or via the Web UI Configuration tab):

```json
"yt_dlp_proxy": "http://127.0.0.1:1080"
```

Only `retro_chapitres.py` (retroactive light downloads / interactive OCR downloads) and the `yt-dlp` cookie health probe use `yt_dlp_proxy`; the live recording, VOD catch-up, and YouTube upload pipeline remains direct.
