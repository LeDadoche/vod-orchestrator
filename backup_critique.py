"""
Atomic, SHA-256 verified backup and restore for critical VOD Orchestrator data
(Windows 11 and Linux 24/7 compatible, 100% Python stdlib).

Strict separation:
- BACKED UP:
  - config/  : config.json, streamers.json, ow2_maps.json
  - state/   : historique_vods.json, vods_ignorees.json, vod_catalog.json, state.json,
               quota_usage.json, backups_descriptions/
  - secrets/ : ONLY with --include-secrets (secrets.json, client_secrets.json,
               request.token, yt_chapters_token.json, yt_cookies.txt) -> POSIX 0600 archive
- NEVER BACKED UP (ephemeral / large media data):
  - media (.mp4, .ts, .mkv), upload_queue/, final_vods/, temp_records/, temp_downloads/,
    debug_crops/, logs/, .venv/, .snapshots/

Usage:
  python backup_critique.py --output-dir ./backups_critiques --keep 14
  python backup_critique.py --output-dir /var/backups/orchestrateur-vod --include-secrets --keep 14
  python backup_critique.py --verify ./backups_critiques/orchestrateur_backup_20261222_043000.tar.gz
"""

import io
import os
import sys
import json
import time
import shutil
import tarfile
import hashlib
import logging
import argparse
import platform
from datetime import datetime

from vod_common import (
    ecrire_json_atomique,
    lire_json_avec_secours,
    resoudre_chemins_runtime,
)

logger = logging.getLogger("OrchestrateurVOD.Backup")
DIR_SCRIPT = os.path.dirname(os.path.abspath(__file__))


def dossier_backup_defaut(chemins=None):
    """Same directory as the Web UI: `backup_dir` from config.json, else ./backups_critiques."""
    ch = chemins or resoudre_chemins_runtime(DIR_SCRIPT)
    try:
        cfg, _ = lire_json_avec_secours(ch["fichier_config"], autoriser_backup=True, type_attendu=dict)
    except Exception as e:
        logger.warning(f"[Backup] config.json unreadable, using default directory: {e}")
        cfg = None
    choisi = str((cfg or {}).get("backup_dir") or "").strip()
    return choisi or os.path.join(ch["dir_state"], "backups_critiques")


def collecter_fichiers_critiques(chemins=None, inclure_secrets=False):
    """
    Collects all existing critical files as `(absolute_source_path, archive_member_path)` tuples.
    """
    ch = chemins or resoudre_chemins_runtime(DIR_SCRIPT)
    entrees = []
    vus = set()

    def _ajouter(chemin_src, arcname):
        if not chemin_src or not os.path.isfile(chemin_src):
            return
        src_abs = os.path.abspath(chemin_src)
        if arcname in vus:
            return
        vus.add(arcname)
        entrees.append((src_abs, arcname))

    # 1. Configuration
    _ajouter(ch["fichier_config"], "config/config.json")
    _ajouter(ch["fichier_streamers"], "config/streamers.json")
    _ajouter(ch["fichier_maps"], "config/ow2_maps.json")

    # 2. Critical state & history
    _ajouter(ch["fichier_historique"], "state/historique_vods.json")
    _ajouter(ch.get("fichier_vods_ignorees"), "state/vods_ignorees.json")
    _ajouter(ch.get("fichier_vod_catalog"), "state/vod_catalog.json")
    _ajouter(ch["fichier_state"], "state/state.json")
    _ajouter(ch["fichier_quota"], "state/quota_usage.json")

    dir_bkp_desc = ch.get("dir_backups")
    if dir_bkp_desc and os.path.isdir(dir_bkp_desc):
        for racine, _dirs, fichiers in os.walk(dir_bkp_desc):
            for f in sorted(fichiers):
                if not f.lower().endswith(".json"):
                    continue
                p_abs = os.path.join(racine, f)
                rel = os.path.relpath(p_abs, dir_bkp_desc).replace("\\", "/")
                _ajouter(p_abs, f"state/backups_descriptions/{rel}")

    # 3. Secrets & OAuth tokens (explicit opt-in only)
    if inclure_secrets:
        _ajouter(ch["fichier_secrets"], "secrets/secrets.json")
        _ajouter(ch["fichier_client_secrets"], "secrets/client_secrets.json")
        _ajouter(ch["fichier_yt_uploader_token"], "secrets/request.token")
        _ajouter(ch["fichier_yt_chapters_token"], "secrets/yt_chapters_token.json")

        # Optional YouTube cookies (yt_cookies.txt or path configured in config.json)
        cookies_cands = [
            os.path.join(ch["dir_secrets"], "yt_cookies.txt"),
            os.path.join(ch["dir_config"], "yt_cookies.txt"),
        ]
        if os.path.isfile(ch["fichier_config"]):
            try:
                cfg, _ = lire_json_avec_secours(ch["fichier_config"], autoriser_backup=True, type_attendu=dict)
                if isinstance(cfg, dict):
                    cf = str(cfg.get("yt_dlp_cookies_file") or "").strip()
                    if cf:
                        cookies_cands.insert(
                            0,
                            cf if os.path.isabs(cf) else os.path.join(ch["dir_config"], cf),
                        )
            except Exception:
                pass
        for cand in cookies_cands:
            if os.path.isfile(cand):
                _ajouter(cand, f"secrets/{os.path.basename(cand)}")
                break

    return entrees


def creer_backup_critique(
    output_dir,
    chemins=None,
    inclure_secrets=False,
    keep=14,
    dry_run=False,
    enregistrer_statut=True,
):
    """
    Atomically creates a `.tar.gz` archive with `manifest.json` (SHA-256),
    applies rotation (`keep` latest archives), and updates `last_backup.json`.
    """
    ch = chemins or resoudre_chemins_runtime(DIR_SCRIPT)
    entrees = collecter_fichiers_critiques(chemins=ch, inclure_secrets=inclure_secrets)

    if dry_run:
        return {
            "dry_run": True,
            "inclut_secrets": bool(inclure_secrets),
            "nb_fichiers": len(entrees),
            "fichiers": [arc for _, arc in entrees],
            "output_dir": os.path.abspath(output_dir),
        }

    out_abs = os.path.abspath(os.path.expanduser(output_dir))
    os.makedirs(out_abs, exist_ok=True)

    horodatage = datetime.now().strftime("%Y%m%d_%H%M%S")
    nom_archive = f"orchestrateur_backup_{horodatage}.tar.gz"
    chemin_final = os.path.join(out_abs, nom_archive)
    # Prevent collision when two backups run within the same second
    suffixe = 2
    while os.path.exists(chemin_final):
        nom_archive = f"orchestrateur_backup_{horodatage}_{suffixe}.tar.gz"
        chemin_final = os.path.join(out_abs, nom_archive)
        suffixe += 1

    chemin_tmp = f"{chemin_final}.tmp.{os.getpid()}"
    manifest = {
        "schema": 1,
        "created_at": datetime.now().isoformat(timespec="seconds"),
        "platform": platform.system(),
        "inclut_secrets": bool(inclure_secrets),
        "files": {},
    }

    try:
        with tarfile.open(chemin_tmp, mode="w:gz", compresslevel=6) as tar:
            for src_abs, arcname in entrees:
                # Single read: the running app may replace the file at any time, so the archived
                # bytes and the checksum must come from the same read.
                with open(src_abs, "rb") as f:
                    contenu = f.read()
                info = tarfile.TarInfo(name=arcname)
                info.size = len(contenu)
                info.mtime = int(os.path.getmtime(src_abs))
                tar.addfile(info, io.BytesIO(contenu))
                manifest["files"][arcname] = {
                    "size": len(contenu),
                    "sha256": hashlib.sha256(contenu).hexdigest(),
                }

            manifest_bytes = (json.dumps(manifest, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
            info = tarfile.TarInfo(name="manifest.json")
            info.size = len(manifest_bytes)
            info.mtime = int(time.time())
            tar.addfile(info, io.BytesIO(manifest_bytes))

        if os.name != "nt":
            try:
                os.chmod(chemin_tmp, 0o600 if inclure_secrets else 0o640)
            except OSError:
                pass

        os.replace(chemin_tmp, chemin_final)
    except Exception:
        if os.path.exists(chemin_tmp):
            try:
                os.remove(chemin_tmp)
            except OSError:
                pass
        raise

    # Rotate older archives
    supprimees = []
    if keep and int(keep) > 0:
        archives = sorted(
            [
                os.path.join(out_abs, f)
                for f in os.listdir(out_abs)
                if f.startswith("orchestrateur_backup_") and f.endswith(".tar.gz")
            ],
            key=lambda p: (os.path.getmtime(p), os.path.basename(p)),
            reverse=True,
        )
        for ancienne in archives[int(keep):]:
            try:
                os.remove(ancienne)
                supprimees.append(os.path.basename(ancienne))
            except OSError:
                pass

    taille_ko = round(os.path.getsize(chemin_final) / 1024.0, 1)
    resultat = {
        "dry_run": False,
        "timestamp": manifest["created_at"],
        "archive": nom_archive,
        "chemin": chemin_final,
        "output_dir": out_abs,
        "taille_ko": taille_ko,
        "nb_fichiers": len(entrees),
        "inclut_secrets": bool(inclure_secrets),
        "archives_purgees": supprimees,
    }

    if enregistrer_statut:
        try:
            chemin_statut = os.path.join(ch["dir_state"], "last_backup.json")
            ecrire_json_atomique(chemin_statut, resultat, garder_backup=False)
        except Exception as e:
            logger.warning(f"[Backup] Failed to write last_backup.json: {e}")

    logger.info(
        f"[Backup] Archive created: {nom_archive} ({taille_ko} KB, {len(entrees)} file(s), "
        f"secrets={'YES' if inclure_secrets else 'NO'})"
    )
    return resultat


def verifier_archive_backup(chemin_archive):
    """
    Verifies the SHA-256 checksum of every file inside a backup archive.
    Returns `(ok: bool, report: dict)`.
    """
    if not os.path.isfile(chemin_archive):
        return False, {"erreur": f"Archive not found: {chemin_archive}"}

    erreurs = []
    verifies = 0
    with tarfile.open(chemin_archive, mode="r:gz") as tar:
        try:
            m_file = tar.extractfile("manifest.json")
            if m_file is None:
                return False, {"erreur": "manifest.json missing from archive"}
            manifest = json.loads(m_file.read().decode("utf-8"))
        except Exception as e:
            return False, {"erreur": f"Unreadable manifest.json: {e}"}

        fichiers_attendus = manifest.get("files") or {}
        for arcname, meta in fichiers_attendus.items():
            try:
                membre = tar.extractfile(arcname)
                if membre is None:
                    erreurs.append(f"Missing file: {arcname}")
                    continue
                contenu = membre.read()
                sha_reel = hashlib.sha256(contenu).hexdigest()
                if sha_reel != meta.get("sha256"):
                    erreurs.append(f"Invalid SHA-256 checksum: {arcname}")
                elif len(contenu) != int(meta.get("size", -1)):
                    erreurs.append(f"Invalid file size: {arcname}")
                else:
                    verifies += 1
            except Exception as e:
                erreurs.append(f"Read error for {arcname}: {e}")

    return (len(erreurs) == 0), {
        "archive": os.path.basename(chemin_archive),
        "created_at": manifest.get("created_at"),
        "inclut_secrets": bool(manifest.get("inclut_secrets", False)),
        "fichiers_verifies": verifies,
        "erreurs": erreurs,
    }


def lister_backups_critiques(output_dir):
    """Lists available `orchestrateur_backup_*.tar.gz` archives (newest first)."""
    out_abs = os.path.abspath(os.path.expanduser(output_dir))
    if not os.path.isdir(out_abs):
        return []
    archives = []
    for nom in os.listdir(out_abs):
        if not (nom.startswith("orchestrateur_backup_") and nom.endswith(".tar.gz")):
            continue
        p = os.path.join(out_abs, nom)
        if not os.path.isfile(p):
            continue
        try:
            st = os.stat(p)
            archives.append({
                "archive": nom,
                "taille_ko": round(st.st_size / 1024.0, 1),
                "mtime": st.st_mtime,
                "date": datetime.fromtimestamp(st.st_mtime).isoformat(timespec="seconds"),
            })
        except OSError:
            continue
    archives.sort(key=lambda x: (x["mtime"], x["archive"]), reverse=True)
    return archives


def _ecrire_octets_atomique(chemin_cible, contenu, garder_backup=True, mode_posix=None):
    """Atomically writes raw bytes (with optional .bak copy and POSIX permissions)."""
    dossier = os.path.dirname(os.path.abspath(chemin_cible))
    if dossier:
        os.makedirs(dossier, exist_ok=True)
    if garder_backup and os.path.isfile(chemin_cible):
        try:
            shutil.copy2(chemin_cible, f"{chemin_cible}.bak")
        except OSError:
            pass
    chemin_tmp = f"{chemin_cible}.tmp.{os.getpid()}.{time.time_ns()}"
    try:
        with open(chemin_tmp, "wb") as f:
            f.write(contenu)
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
        if os.name != "nt" and mode_posix is not None:
            try:
                os.chmod(chemin_tmp, mode_posix)
            except OSError:
                pass
        os.replace(chemin_tmp, chemin_cible)
    except Exception:
        if os.path.exists(chemin_tmp):
            try:
                os.remove(chemin_tmp)
            except OSError:
                pass
        raise


def restaurer_backup_critique(
    chemin_archive,
    chemins=None,
    inclure_secrets=False,
    creer_backup_avant=True,
    output_dir_securite=None,
):
    """
    Atomically and safely restores a `.tar.gz` archive produced by `creer_backup_critique`.
    1. Verifies full SHA-256 integrity (`verifier_archive_backup`).
    2. Applies a strict allowlist (prevents path traversal and symlinks).
    3. Creates a pre-restore safety backup before overwriting any file.
    4. Validates JSON syntax for every `.json` file prior to atomic replacement.
    """
    ok, rapport = verifier_archive_backup(chemin_archive)
    if not ok:
        details = "; ".join(rapport.get("erreurs") or [rapport.get("erreur", "Invalid archive")])
        raise ValueError(f"Invalid or corrupted backup archive: {details}")

    ch = chemins or resoudre_chemins_runtime(DIR_SCRIPT)

    # Strict allowlist of permitted restore targets
    table_standard = {
        "config/config.json": ch["fichier_config"],
        "config/streamers.json": ch["fichier_streamers"],
        "config/ow2_maps.json": ch["fichier_maps"],
        "state/historique_vods.json": ch["fichier_historique"],
        "state/vods_ignorees.json": ch.get("fichier_vods_ignorees"),
        "state/vod_catalog.json": ch.get("fichier_vod_catalog"),
        "state/state.json": ch["fichier_state"],
        "state/quota_usage.json": ch["fichier_quota"],
    }
    table_secrets = {
        "secrets/secrets.json": ch["fichier_secrets"],
        "secrets/client_secrets.json": ch["fichier_client_secrets"],
        "secrets/request.token": ch["fichier_yt_uploader_token"],
        "secrets/yt_chapters_token.json": ch["fichier_yt_chapters_token"],
    }

    a_ecrire = []
    secrets_ignores = []
    fichiers_ignores = []

    with tarfile.open(chemin_archive, mode="r:gz") as tar:
        m_file = tar.extractfile("manifest.json")
        manifest = json.loads(m_file.read().decode("utf-8"))
        fichiers_manifest = manifest.get("files") or {}

        for arcname in sorted(fichiers_manifest.keys()):
            nom_norm = str(arcname).replace("\\", "/").lstrip("/")
            if ".." in nom_norm.split("/"):
                fichiers_ignores.append(arcname)
                continue
            membre = tar.getmember(arcname)
            if not membre.isfile():
                fichiers_ignores.append(arcname)
                continue
            f_obj = tar.extractfile(membre)
            if f_obj is None:
                continue
            contenu = f_obj.read()

            est_secret = nom_norm.startswith("secrets/")
            dest = None
            if nom_norm in table_standard:
                dest = table_standard[nom_norm]
            elif nom_norm.startswith("state/backups_descriptions/"):
                rel = nom_norm[len("state/backups_descriptions/"):]
                if rel and "/" not in rel and rel.lower().endswith(".json") and ch.get("dir_backups"):
                    dest = os.path.join(ch["dir_backups"], rel)
            elif est_secret:
                if not inclure_secrets:
                    secrets_ignores.append(nom_norm)
                    continue
                if nom_norm in table_secrets:
                    dest = table_secrets[nom_norm]
                else:
                    rel_sec = nom_norm[len("secrets/"):]
                    if rel_sec and "/" not in rel_sec and rel_sec.lower().endswith(".txt") and ch.get("dir_secrets"):
                        dest = os.path.join(ch["dir_secrets"], rel_sec)

            if not dest:
                fichiers_ignores.append(nom_norm)
                continue

            # Pre-validate JSON before writing to disk
            if nom_norm.lower().endswith(".json"):
                try:
                    json.loads(contenu.decode("utf-8"))
                except Exception as e:
                    raise ValueError(f"Invalid JSON in archive ({nom_norm}): {e}")

            a_ecrire.append((nom_norm, dest, contenu, est_secret))

    if not a_ecrire:
        raise ValueError("No restorable files found in archive.")

    # Automatic safety backup before overwriting
    backup_securite = None
    if creer_backup_avant:
        dir_sec = output_dir_securite or os.path.join(ch["dir_state"], "backups_critiques")
        try:
            res_sec = creer_backup_critique(
                output_dir=dir_sec,
                chemins=ch,
                inclure_secrets=False,
                keep=0,
                enregistrer_statut=False,
            )
            backup_securite = res_sec["archive"]
        except Exception as e:
            logger.warning(f"[Backup] Pre-import safety backup skipped: {e}")

    fichiers_restaures = []
    secrets_restaures = []
    for arcname, dest, contenu, est_secret in a_ecrire:
        _ecrire_octets_atomique(
            dest,
            contenu,
            garder_backup=True,
            mode_posix=0o600 if est_secret else None,
        )
        if est_secret:
            secrets_restaures.append(arcname)
        else:
            fichiers_restaures.append(arcname)

    logger.info(
        f"[Backup] Archive restored: {os.path.basename(chemin_archive)} "
        f"({len(fichiers_restaures)} file(s), {len(secrets_restaures)} secret(s))"
    )
    return {
        "ok": True,
        "archive": os.path.basename(chemin_archive),
        "created_at": rapport.get("created_at"),
        "fichiers_restaures": fichiers_restaures,
        "secrets_restaures": secrets_restaures,
        "secrets_ignores": secrets_ignores,
        "fichiers_ignores": fichiers_ignores,
        "backup_securite": backup_securite,
    }


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )
    parser = argparse.ArgumentParser(
        description="Atomic backup and verification for critical VOD Orchestrator data."
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Target directory for .tar.gz archives (default: backup_dir from config.json, else ./backups_critiques)",
    )
    parser.add_argument(
        "--include-secrets",
        action="store_true",
        help="Include secrets and OAuth tokens (archive set to 0600 on Linux)",
    )
    parser.add_argument(
        "--keep",
        type=int,
        default=14,
        help="Number of archives to keep in rotation (default: 14, 0 = unlimited)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="List files that would be archived without writing to disk",
    )
    parser.add_argument(
        "--verify",
        default=None,
        help="Verify SHA-256 integrity of an existing .tar.gz archive",
    )
    args = parser.parse_args()

    if args.verify:
        ok, rapport = verifier_archive_backup(args.verify)
        print(json.dumps(rapport, indent=2, ensure_ascii=False))
        sys.exit(0 if ok else 1)

    res = creer_backup_critique(
        output_dir=args.output_dir or dossier_backup_defaut(),
        inclure_secrets=args.include_secrets,
        keep=args.keep,
        dry_run=args.dry_run,
    )
    print(json.dumps(res, indent=2, ensure_ascii=False))
    if args.dry_run:
        return

    # Re-read the archive so that a scheduled run reports a failure through its exit code
    ok, rapport = verifier_archive_backup(res["chemin"])
    if not ok:
        logger.error(f"[Backup] Verification failed: {rapport}")
        sys.exit(1)
    logger.info(f"[Backup] Verified: {rapport['fichiers_verifies']} file(s)")


if __name__ == "__main__":
    main()
