"""Tests Lot 7 : import/téléchargement/restauration SHA-256 des backups, barres KPI, recherche/tri, centrage CSS, toggle uploads."""

import base64
import hashlib
import io
import json
import os
import tarfile
import urllib.error
import urllib.request

import pytest

import backup_critique
import web_ui


def _creer_chemins_tmp(tmp_path):
    d_cfg = tmp_path / "cfg"
    d_state = tmp_path / "state"
    d_sec = tmp_path / "sec"
    d_bkp_desc = d_state / "backups_descriptions"
    for d in (d_cfg, d_state, d_sec, d_bkp_desc):
        d.mkdir(parents=True, exist_ok=True)

    (d_cfg / "config.json").write_text(json.dumps({"youtube_quota_journalier": 10000}), encoding="utf-8")
    (d_cfg / "streamers.json").write_text(json.dumps({"streamers": [{"nom": "MN3", "plateforme": "chzzk"}]}), encoding="utf-8")
    (d_cfg / "ow2_maps.json").write_text(json.dumps({"maps": []}), encoding="utf-8")
    (d_state / "historique_vods.json").write_text(json.dumps({"MN3_chzzk": ["vod_1"]}), encoding="utf-8")
    (d_state / "vods_ignorees.json").write_text(json.dumps({"vod_skip": {"vod_id": "vod_skip"}}), encoding="utf-8")
    (d_state / "state.json").write_text(json.dumps({"derniers_uploads": []}), encoding="utf-8")
    (d_state / "quota_usage.json").write_text(json.dumps({"unites": 50}), encoding="utf-8")
    (d_bkp_desc / "abc123.json").write_text(json.dumps({"video_id": "abc123"}), encoding="utf-8")
    (d_sec / "secrets.json").write_text(json.dumps({"web_ui_token": "SECRET_ORIG"}), encoding="utf-8")

    return {
        "dir_config": str(d_cfg),
        "dir_state": str(d_state),
        "dir_secrets": str(d_sec),
        "dir_backups": str(d_bkp_desc),
        "fichier_config": str(d_cfg / "config.json"),
        "fichier_streamers": str(d_cfg / "streamers.json"),
        "fichier_maps": str(d_cfg / "ow2_maps.json"),
        "fichier_historique": str(d_state / "historique_vods.json"),
        "fichier_vods_ignorees": str(d_state / "vods_ignorees.json"),
        "fichier_state": str(d_state / "state.json"),
        "fichier_quota": str(d_state / "quota_usage.json"),
        "fichier_secrets": str(d_sec / "secrets.json"),
        "fichier_client_secrets": str(d_sec / "client_secrets.json"),
        "fichier_yt_uploader_token": str(d_sec / "request.token"),
        "fichier_yt_chapters_token": str(d_sec / "yt_chapters_token.json"),
    }


def _creer_ancienne_archive_avec_secrets(chemins, dossier):
    """Archive telle que les anciennes versions pouvaient en produire (secrets non chiffrés)."""
    dossier.mkdir(exist_ok=True)
    nom = "orchestrateur_backup_20261201_000000.tar.gz"
    manifest = {"schema": 1, "created_at": "2026-12-01T00:00:00", "inclut_secrets": True, "files": {}}
    with tarfile.open(dossier / nom, "w:gz") as tar:
        def ajouter(arc, data):
            info = tarfile.TarInfo(name=arc)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
        for src, arc in backup_critique.collecter_fichiers_critiques(chemins=chemins, inclure_secrets=True):
            with open(src, "rb") as f:
                data = f.read()
            ajouter(arc, data)
            manifest["files"][arc] = {"size": len(data), "sha256": hashlib.sha256(data).hexdigest()}
        ajouter("manifest.json", json.dumps(manifest).encode("utf-8"))
    return {"archive": nom, "chemin": str(dossier / nom)}


def test_restaurer_backup_critique_sha256_securite_et_anti_traversal(tmp_path):
    chemins = _creer_chemins_tmp(tmp_path)
    out_dir = tmp_path / "archives"

    # 1. Ancienne archive incluant les secrets
    bkp = _creer_ancienne_archive_avec_secrets(chemins, out_dir)
    liste = backup_critique.lister_backups_critiques(str(out_dir))
    assert len(liste) == 1
    assert liste[0]["archive"] == bkp["archive"]

    # 2. Altère les fichiers sur disque
    with open(chemins["fichier_config"], "w", encoding="utf-8") as f:
        json.dump({"youtube_quota_journalier": 1234}, f)
    with open(chemins["fichier_secrets"], "w", encoding="utf-8") as f:
        json.dump({"web_ui_token": "MODIFIE"}, f)

    # 3. Restaure SANS secrets -> config restaurée, secrets intacts + backup de sécurité créé
    res1 = backup_critique.restaurer_backup_critique(
        bkp["chemin"], chemins=chemins, inclure_secrets=False, creer_backup_avant=True, output_dir_securite=str(out_dir)
    )
    assert res1["ok"] is True
    assert "config/config.json" in res1["fichiers_restaures"]
    assert "secrets/secrets.json" in res1["secrets_ignores"]
    assert res1["backup_securite"] is not None
    assert json.loads(open(chemins["fichier_config"], encoding="utf-8").read())["youtube_quota_journalier"] == 10000
    assert json.loads(open(chemins["fichier_secrets"], encoding="utf-8").read())["web_ui_token"] == "MODIFIE"

    # 4. Restaure AVEC secrets -> secrets.json restauré
    res2 = backup_critique.restaurer_backup_critique(
        bkp["chemin"], chemins=chemins, inclure_secrets=True, creer_backup_avant=False
    )
    assert "secrets/secrets.json" in res2["secrets_restaures"]
    assert json.loads(open(chemins["fichier_secrets"], encoding="utf-8").read())["web_ui_token"] == "SECRET_ORIG"

    # 5. Archive path-traversal -> ignorée et jamais écrite hors périmètre
    evil_tar = tmp_path / "evil.tar.gz"
    evil_bytes = b'{"hack": true}'
    manifest_evil = {
        "schema": 1,
        "created_at": "2026-12-22T18:00:00",
        "inclut_secrets": False,
        "files": {
            "../outside.json": {"size": len(evil_bytes), "sha256": hashlib.sha256(evil_bytes).hexdigest()},
        },
    }
    with tarfile.open(evil_tar, "w:gz") as tar:
        ti = tarfile.TarInfo(name="../outside.json")
        ti.size = len(evil_bytes)
        tar.addfile(ti, io.BytesIO(evil_bytes))
        mb = json.dumps(manifest_evil).encode("utf-8")
        mi = tarfile.TarInfo(name="manifest.json")
        mi.size = len(mb)
        tar.addfile(mi, io.BytesIO(mb))

    with pytest.raises(ValueError, match="No restorable files"):
        backup_critique.restaurer_backup_critique(str(evil_tar), chemins=chemins, creer_backup_avant=False)
    assert not (tmp_path / "outside.json").exists()


def test_webui_backup_list_download_import_et_html_lot7(tmp_path):
    cfg_dir = tmp_path / "cfg"
    data_dir = tmp_path / "data"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)
    (cfg_dir / "config.json").write_text(json.dumps({"base_dir": str(data_dir), "youtube_quota_journalier": 10000}), encoding="utf-8")
    (cfg_dir / "streamers.json").write_text(json.dumps({"streamers": []}), encoding="utf-8")
    (cfg_dir / "secrets.json").write_text(json.dumps({}), encoding="utf-8")

    old_env = {k: os.environ.get(k) for k in ("ORCH_CONFIG_DIR", "ORCH_STATE_DIR", "ORCH_SECRETS_DIR", "ORCH_LOG_DIR", "ORCH_DATA_DIR", "ORCH_WEB_TOKEN")}
    os.environ["ORCH_CONFIG_DIR"] = str(cfg_dir)
    os.environ["ORCH_STATE_DIR"] = str(cfg_dir)
    os.environ["ORCH_SECRETS_DIR"] = str(cfg_dir)
    os.environ["ORCH_LOG_DIR"] = str(tmp_path / "logs")
    os.environ["ORCH_DATA_DIR"] = str(data_dir)
    os.environ.pop("ORCH_WEB_TOKEN", None)

    srv = web_ui.ServeurWebUI(host="127.0.0.1", port=0, orchestrateur_mod=None, auth_token="")
    srv.demarrer()
    port = srv.httpd.server_address[1]
    base = f"http://127.0.0.1:{port}"
    try:
        # 1. Créer un backup
        req_c = urllib.request.Request(
            f"{base}/api/actions/backup",
            data=json.dumps({"include_secrets": False}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req_c, timeout=5) as r:
            bkp = json.loads(r.read().decode("utf-8"))["backup"]
        nom_arc = bkp["archive"]

        # 2. Lister les backups
        with urllib.request.urlopen(f"{base}/api/backups", timeout=5) as r:
            lst = json.loads(r.read().decode("utf-8"))
        assert any(b["archive"] == nom_arc for b in lst["backups"])

        # 3. Télécharger l'archive + blocage path traversal
        with urllib.request.urlopen(f"{base}/api/backups/download/{nom_arc}", timeout=5) as r:
            assert r.headers.get("Content-Type") == "application/gzip"
            raw_gz = r.read()
        assert raw_gz[:2] == b"\x1f\x8b"

        with pytest.raises(urllib.error.HTTPError) as exc:
            urllib.request.urlopen(f"{base}/api/backups/download/..%2Fconfig.json", timeout=5)
        assert exc.value.code == 400

        # 4. Modifier config.json puis importer l'archive téléchargée -> valeur restaurée
        req_put = urllib.request.Request(
            f"{base}/api/config",
            data=json.dumps({"youtube_quota_journalier": 5555}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="PUT",
        )
        urllib.request.urlopen(req_put, timeout=5).read()
        assert json.loads((cfg_dir / "config.json").read_text(encoding="utf-8"))["youtube_quota_journalier"] == 5555

        req_imp = urllib.request.Request(
            f"{base}/api/actions/backup/import",
            data=json.dumps({
                "filename": nom_arc,
                "archive_b64": "data:application/gzip;base64," + base64.b64encode(raw_gz).decode("ascii"),
                "include_secrets": False,
            }).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req_imp, timeout=5) as r:
            res_imp = json.loads(r.read().decode("utf-8"))
        assert res_imp["ok"] is True
        assert "config/config.json" in res_imp["fichiers_restaures"]
        assert json.loads((cfg_dir / "config.json").read_text(encoding="utf-8"))["youtube_quota_journalier"] == 10000

        # 5. Vérifier les éléments UX Lot 7 dans index.html
        with urllib.request.urlopen(f"{base}/", timeout=5) as r:
            html = r.read().decode("utf-8")
        for marqueur in (
            'id="kpi-q-bar"',
            'id="kpi-disk-bar"',
            'id="kpi-up-bar"',
            "Uploads active",
            "actions.uploads_paused",
            "place-items: center",
            "letter-spacing: 0",
            "appearance: none",
            'id="st-filter-q"',
            'id="st-filter-ptf"',
            'id="st-sort"',
            "rendreStreamers",
            'id="cfg-search"',
            "filtrerConfiguration",
            'id="cfg-sec-backup"',
            "importerBackupCritique",
            "chargerListeBackups",
        ):
            assert marqueur in html, f"Marqueur Lot 7 manquant : {marqueur}"
        assert 'id="dash-backup"' not in html
    finally:
        srv.arreter()
        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
