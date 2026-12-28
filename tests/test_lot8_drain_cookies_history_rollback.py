"""Tests Lot 8 : mode drain, sauvegarde/restauration locale backup, import yt_cookies + santé auth, historique VODs, rollback descriptions OCR."""

import json
import logging
import os
import sys
import urllib.error
import urllib.request
from unittest.mock import MagicMock, patch

import pytest

import retro_chapitres
import web_ui


def _demarrer_webui_isole(tmp_path, orch_mod=None):
    cfg_dir = tmp_path / "cfg"
    data_dir = tmp_path / "data"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    if orch_mod is None:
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

    srv = web_ui.ServeurWebUI(host="127.0.0.1", port=0, orchestrateur_mod=orch_mod, auth_token="")
    srv.demarrer()
    port = srv.httpd.server_address[1]
    return srv, f"http://127.0.0.1:{port}", cfg_dir, old_env


def _arreter_webui_isole(srv, old_env):
    srv.arreter()
    for k, v in old_env.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v


def _post_json(url, payload):
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as r:
        return r.status, json.loads(r.read().decode("utf-8"))


def test_mode_drain_bloque_nouveau_live_et_notifie_quand_libre(tmp_path):
    """Vérifie le mode drain : refuse nouvelles captures, bascule drain_pret=True quand les lives finissent et notifie 1 fois."""
    base_dir = tmp_path / "rec"
    base_dir.mkdir(parents=True, exist_ok=True)
    cfg_path = tmp_path / "config.json"
    cfg_path.write_text(json.dumps({"base_dir": str(base_dir), "web_ui_activer": False}), encoding="utf-8")
    streamers_path = tmp_path / "streamers.json"
    streamers_path.write_text(json.dumps({"streamers": []}), encoding="utf-8")

    sys.modules.pop("orchestrateur", None)
    orig_exists = os.path.exists
    real_open = open

    def fake_exists(p):
        if os.path.basename(str(p)) == "secrets.json":
            return False
        return orig_exists(p)

    def fake_open(file, *args, **kwargs):
        if os.path.basename(str(file)) == "config.json" and (not args or "r" in str(args[0])):
            return real_open(cfg_path, *args, **kwargs)
        return real_open(file, *args, **kwargs)

    with (
        patch("os.path.exists", side_effect=fake_exists),
        patch("builtins.open", side_effect=fake_open),
        patch("logging.handlers.RotatingFileHandler", return_value=logging.NullHandler()),
    ):
        import orchestrateur as orch

    orch.FICHIER_CONFIG = str(cfg_path)
    orch.FICHIER_SECRETS = str(tmp_path / "secrets.json")
    orch.discord_notifier.chemin_secrets = orch.FICHIER_SECRETS
    orch.healthcheck_pinger.chemin_secrets = orch.FICHIER_SECRETS
    orch.FICHIER_STREAMERS = str(streamers_path)
    orch.FICHIER_HISTORIQUE = str(tmp_path / "historique_vods.json")
    orch.FICHIER_VODS_IGNOREES = str(tmp_path / "vods_ignorees.json")
    orch.FICHIER_STATE = str(tmp_path / "state.json")
    orch.FICHIER_QUOTA = str(tmp_path / "quota_usage.json")
    orch.BASE_DIR = str(base_dir)
    orch.DIR_QUEUE = str(base_dir / "upload_queue")
    orch.DIR_FAILED = str(base_dir / "failed_uploads")
    orch.DIR_FINAL = str(base_dir / "final_vods")

    notifs = []
    orch.discord_notifier.notifier_demarrage_arret = lambda action, os_i, libre: notifs.append(action) or True

    srv, base, _cfg, old_env = _demarrer_webui_isole(tmp_path, orch_mod=orch)
    try:
        # Simule un enregistrement actif
        orch.enregistrements_en_cours["MN3_chzzk"] = {
            "processus": MagicMock(),
            "meta": {"nom": "MN3", "plateforme": "chzzk", "fichier_actif": "", "debut_timestamp": 0},
        }
        code, res = _post_json(f"{base}/api/actions/drain", {"enabled": True})
        assert code == 200
        assert res["mode_drain"] is True
        assert res["drain_pret"] is False
        assert notifs == []

        # Une nouvelle capture doit être refusée immédiatement en mode drain
        with patch.object(orch, "lancer_processus_enregistrement") as m_launch:
            orch.demarrer_enregistrement_live(
                "Proud_chzzk",
                {"nom": "Proud", "plateforme": "chzzk", "id_ou_url": "abc"},
            )
            m_launch.assert_not_called()

        # L'enregistrement se termine -> /api/status passe drain_pret=True et notifie 1 seule fois
        orch.enregistrements_en_cours.clear()
        with urllib.request.urlopen(f"{base}/api/status", timeout=5) as r:
            st1 = json.loads(r.read().decode("utf-8"))
        assert st1["mode_drain"] is True
        assert st1["drain_pret"] is True
        assert len(notifs) == 1

        # Second polling -> anti-spam : toujours 1 seule notification
        with urllib.request.urlopen(f"{base}/api/status", timeout=5) as r:
            st2 = json.loads(r.read().decode("utf-8"))
        assert st2["drain_pret"] is True
        assert len(notifs) == 1

        # Désactivation du mode drain
        _, res_off = _post_json(f"{base}/api/actions/drain", {"enabled": False})
        assert res_off["mode_drain"] is False
        assert res_off["drain_pret"] is False
    finally:
        orch.enregistrements_en_cours.clear()
        orch.mode_drain_actif = False
        _arreter_webui_isole(srv, old_env)


def test_cookies_import_et_sante_auth_sans_fuite_secrets(tmp_path, monkeypatch):
    """Teste POST /api/actions/cookies/import et GET /api/health (auth_sante) sans exposer aucune valeur secrète."""
    import cookie_health as _ch
    monkeypatch.setattr(_ch, "SONDE_AUTO", False)  # no real yt-dlp probe in tests
    srv, base, cfg_dir, old_env = _demarrer_webui_isole(tmp_path)
    try:
        # Place un faux token OAuth avec refresh_token pour vérifier l'inspection sans fuite
        (cfg_dir / "yt_chapters_token.json").write_text(
            json.dumps({"token": "SUPER_SECRET_ACCESS_999", "refresh_token": "SUPER_SECRET_REFRESH_888"}),
            encoding="utf-8",
        )
        (cfg_dir / "client_secrets.json").write_text(json.dumps({"installed": {"client_secret": "TOP_SECRET_CS"}}), encoding="utf-8")

        with urllib.request.urlopen(f"{base}/api/health?minutes=5", timeout=5) as r:
            raw_health = r.read().decode("utf-8")
        assert "SUPER_SECRET" not in raw_health
        assert "TOP_SECRET_CS" not in raw_health
        h = json.loads(raw_health)
        items = {it["id"]: it for it in h["auth_sante"]["items"]}
        assert items["yt_cookies"]["statut"] == "absent"
        assert items["yt_chapters_token"]["statut"] == "ok"
        assert items["client_secrets"]["statut"] == "ok"

        # Format invalide -> 400
        with pytest.raises(urllib.error.HTTPError) as exc:
            _post_json(f"{base}/api/actions/cookies/import", {"filename": "bad.txt", "content_text": "pas des cookies"})
        assert exc.value.code == 400

        # Import Netscape valide -> 200 + écriture yt_cookies.txt + maj config.json
        netscape = (
            "# Netscape HTTP Cookie File\n"
            ".youtube.com\tTRUE\t/\tTRUE\t2000000000\tSAPISID\tfake_sid_value_123\n"
            ".google.com\tTRUE\t/\tTRUE\t2000000000\tHSID\tfake_hsid_value_456\n"
        )
        code, res = _post_json(
            f"{base}/api/actions/cookies/import",
            {"filename": "yt_cookies.txt", "content_text": netscape},
        )
        assert code == 200
        assert res["nb_cookies"] == 2
        assert res["nb_cookies_youtube"] == 2
        assert (cfg_dir / "yt_cookies.txt").is_file()
        assert json.loads((cfg_dir / "config.json").read_text(encoding="utf-8"))["yt_dlp_cookies_file"] == "yt_cookies.txt"

        with urllib.request.urlopen(f"{base}/api/auth/health", timeout=5) as r:
            raw_auth = r.read().decode("utf-8")
        assert "fake_sid_value_123" not in raw_auth
        auth_items = {it["id"]: it for it in json.loads(raw_auth)["items"]}
        assert auth_items["yt_cookies"]["statut"] == "ok"
        assert auth_items["yt_cookies"]["nb_cookies"] == 2
    finally:
        _arreter_webui_isole(srv, old_env)


def test_historique_vods_consultation_filtrage_et_retrait(tmp_path):
    """Teste GET /api/history (recherche + filtre source) et POST /api/history/remove."""
    srv, base, cfg_dir, old_env = _demarrer_webui_isole(tmp_path)
    try:
        (cfg_dir / "historique_vods.json").write_text(
            json.dumps(["1234567", "2701234567", "twitch_stream_99887766"]),
            encoding="utf-8",
        )
        with urllib.request.urlopen(f"{base}/api/history", timeout=5) as r:
            h = json.loads(r.read().decode("utf-8"))
        assert h["total"] == 3
        assert h["items"][0]["vod_id"] == "twitch_stream_99887766"
        assert h["items"][0]["source"] == "twitch_hidden"

        with urllib.request.urlopen(f"{base}/api/history?source=chzzk&q=1234", timeout=5) as r:
            hf = json.loads(r.read().decode("utf-8"))
        assert len(hf["items"]) == 1
        assert hf["items"][0]["vod_id"] == "1234567"

        code, rem = _post_json(f"{base}/api/history/remove", {"vod_id": "2701234567"})
        assert code == 200
        assert rem["trouve"] is True
        assert rem["total"] == 2
        assert "2701234567" not in json.loads((cfg_dir / "historique_vods.json").read_text(encoding="utf-8"))
    finally:
        _arreter_webui_isole(srv, old_env)


def test_ocr_description_backups_list_et_restore_youtube(tmp_path, monkeypatch):
    """Teste GET /api/ocr/description-backups et POST /api/ocr/restore-description."""
    srv, base, cfg_dir, old_env = _demarrer_webui_isole(tmp_path)
    try:
        bkp_dir = cfg_dir / "backups_descriptions"
        bkp_dir.mkdir(parents=True, exist_ok=True)
        (bkp_dir / "abc12345678_20261222_180000.json").write_text(
            json.dumps({
                "video_id": "abc12345678",
                "backup_date": "2026-12-22T18:00:00",
                "title": "MN3 VOD",
                "original_description": "Description originale propre",
                "new_description": "Description originale propre\n\n0:00 Queue\n10:00 Nepal",
                "snippet_original": {"title": "MN3 VOD", "categoryId": "20", "description": "Description originale propre"},
            }),
            encoding="utf-8",
        )

        with urllib.request.urlopen(f"{base}/api/ocr/description-backups", timeout=5) as r:
            lst = json.loads(r.read().decode("utf-8"))["backups"]
        assert len(lst) == 1
        assert lst[0]["video_id"] == "abc12345678"
        assert lst[0]["original_description"] == "Description originale propre"

        # Path traversal refusé
        with pytest.raises(urllib.error.HTTPError) as exc:
            _post_json(f"{base}/api/ocr/restore-description", {"fichier": "../secrets.json"})
        assert exc.value.code == 400

        # Restauration réelle (client YouTube mocké)
        appels = []
        monkeypatch.setattr(retro_chapitres, "creer_client_youtube", lambda: "FAKE_YT")
        monkeypatch.setattr(
            retro_chapitres,
            "appliquer_description_youtube",
            lambda yt, vid, sn, desc: appels.append((yt, vid, desc)),
        )
        code, res = _post_json(
            f"{base}/api/ocr/restore-description",
            {"fichier": "abc12345678_20261222_180000.json"},
        )
        assert code == 200
        assert res["ok"] is True
        assert appels == [("FAKE_YT", "abc12345678", "Description originale propre")]
    finally:
        _arreter_webui_isole(srv, old_env)


def test_backup_import_local_et_html_lot8(tmp_path):
    """Teste POST /api/actions/backup/import-local et la présence des composants UX Lot 8 dans index.html."""
    srv, base, cfg_dir, old_env = _demarrer_webui_isole(tmp_path)
    try:
        _, r_bkp = _post_json(f"{base}/api/actions/backup", {"include_secrets": False})
        nom = r_bkp["backup"]["archive"]

        req_put = urllib.request.Request(
            f"{base}/api/config",
            data=json.dumps({"youtube_quota_journalier": 4321}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="PUT",
        )
        urllib.request.urlopen(req_put, timeout=5).read()
        assert json.loads((cfg_dir / "config.json").read_text(encoding="utf-8"))["youtube_quota_journalier"] == 4321

        code, res = _post_json(f"{base}/api/actions/backup/import-local", {"archive": nom, "include_secrets": False})
        assert code == 200
        assert res["ok"] is True
        assert json.loads((cfg_dir / "config.json").read_text(encoding="utf-8"))["youtube_quota_journalier"] == 10000

        with urllib.request.urlopen(f"{base}/", timeout=5) as r:
            html = r.read().decode("utf-8")
        for marqueur in (
            "showSaveFilePicker",
            "telechargerFichierAvecDialogue",
            "restaurerBackupLocal",
            'id="btn-drain-mode"',
            "toggleModeDrain",
            "importerCookiesYtdlp",
            'id="hl-auth-box"',
            'id="hist-search"',
            "chargerHistoriqueVods",
            "retirerHistoriqueVod",
            'id="ocr-bkp-box"',
            "chargerBackupsDescriptions",
            "restaurerBackupDescription",
        ):
            assert marqueur in html, f"Marqueur Lot 8 absent : {marqueur}"
    finally:
        _arreter_webui_isole(srv, old_env)


# --- Cookie health (hardened local check, probe, passive invalidation, alert tiers) ---
import time as _time

import cookie_health


def _ecrire_cookies(p, lignes):
    p.write_text("# Netscape HTTP Cookie File\n" + "".join(l + "\n" for l in lignes), encoding="utf-8")


class _FakeNotifier:
    def __init__(self):
        self.appels = []

    def notifier_auth_ou_cookies_expire(self, contexte, detail=""):
        self.appels.append((contexte, detail))


def test_cookie_health_cles_auth_et_expiration_proche(tmp_path):
    now = 1_800_000_000
    p = tmp_path / "yt_cookies.txt"
    _ecrire_cookies(p, [
        f".youtube.com\tTRUE\t/\tTRUE\t{now + 40 * 86400}\tSAPISID\tx",
        f".youtube.com\tTRUE\t/\tTRUE\t{now + 3 * 86400}\t__Secure-3PSID\ty",
        f".youtube.com\tTRUE\t/\tTRUE\t{now + 1 * 86400}\tPREF\tz",  # not auth -> ignored
    ])
    ana = cookie_health.analyser_cookies(str(p))
    assert ana["nb_cookies"] == 3
    assert ana["auth_presents"] == ["SAPISID", "__Secure-3PSID"]
    assert ana["expiration_proche"] == now + 3 * 86400
    # Only non-auth cookies -> expired / no_auth even if 'many' cookies
    _ecrire_cookies(p, [f".youtube.com\tTRUE\t/\tTRUE\t{now + 9999}\tPREF\tz"])
    ev = cookie_health.evaluer(str(p), maintenant=now)
    assert (ev["niveau"], ev["raison"]) == ("expired", "no_auth")


def test_cookie_health_paliers_soon_expired_et_reset(tmp_path):
    now = _time.time()
    p = tmp_path / "yt_cookies.txt"
    _ecrire_cookies(p, [f".youtube.com\tTRUE\t/\tTRUE\t{int(now + 5 * 86400)}\tSAPISID\tx"])
    n = _FakeNotifier()
    assert cookie_health.evaluer(str(p))["niveau"] == "soon"
    assert cookie_health.alerter_si_necessaire(str(p), n) is True
    assert cookie_health.alerter_si_necessaire(str(p), n) is False  # anti-spam
    assert len(n.appels) == 1 and "expiring soon" in n.appels[0][0]
    # Passive invalidation -> expired tier, once
    assert cookie_health.marquer_invalide(str(p), notifier=n) is True
    assert cookie_health.evaluer(str(p))["niveau"] == "expired"
    assert cookie_health.alerter_si_necessaire(str(p), n) is False
    assert len(n.appels) == 2 and "expired or revoked" in n.appels[1][0]
    # File replaced -> state reset, healthy cookies, new 'soon' alert possible later
    _ecrire_cookies(p, [f".youtube.com\tTRUE\t/\tTRUE\t{int(now + 200 * 86400)}\tSAPISID\tnew"])
    assert cookie_health.evaluer(str(p))["niveau"] == "ok"
    assert cookie_health.lire_etat(str(p))["palier_alerte"] == ""
    # Age threshold (configurable)
    assert cookie_health.evaluer(str(p), age_alerte_jours=0)["raison"] == "age"
    # Only SID (no SAPISID / __Secure-3PAPISID / LOGIN_INFO) -> missing_auth
    _ecrire_cookies(p, [f".youtube.com\tTRUE\t/\tTRUE\t{int(now + 200 * 86400)}\tSID\tx"])
    ev = cookie_health.evaluer(str(p))
    assert (ev["niveau"], ev["raison"]) == ("expired", "missing_auth")


def test_cookie_health_sonde_cache_12h_et_detection_revocation(tmp_path):
    now = _time.time()
    p = tmp_path / "yt_cookies.txt"
    _ecrire_cookies(p, [f".youtube.com\tTRUE\t/\tTRUE\t{int(now + 90 * 86400)}\tSAPISID\tx"])
    appels = []

    def runner_ok(cmd):
        appels.append(cmd)
        return 0, ""

    assert cookie_health.tester_sonde(str(p), runner=runner_ok)["resultat"] == "ok"
    cookie_health.tester_sonde(str(p), runner=runner_ok)  # cached
    assert len(appels) == 1
    cmd = appels[0]
    assert "--flat-playlist" in cmd and "--playlist-end" in cmd and cmd[-1] == ":ytsubs"
    tmp_arg = cmd[cmd.index("--cookies") + 1]
    assert tmp_arg != str(p)
    assert not os.path.exists(tmp_arg)  # temporary copy cleaned up in finally
    assert cookie_health.logger.name == "OrchestrateurVOD.Cookies"
    n = _FakeNotifier()
    r = cookie_health.tester_sonde(str(p), force=True, notifier=n,
                                   runner=lambda c: (1, "ERROR: Login details are needed to download this content"))
    assert r["resultat"] == "invalid"
    assert "Login details are needed" in r["detail"]
    assert cookie_health.evaluer(str(p))["niveau"] == "expired"
    assert len(n.appels) == 1
    # Network error: inconclusive, does not blame cookies, keeps sanitized detail
    r2 = cookie_health.tester_sonde(str(p), force=True, runner=lambda c: (1, "Temporary failure in name resolution"))
    assert r2["resultat"] == "unknown"
    assert "Temporary failure" in r2["detail"]
    assert cookie_health.evaluer(str(p))["niveau"] == "expired"  # previous invalid flag kept until probe ok
    assert cookie_health.tester_sonde(str(p), force=True, runner=runner_ok)["resultat"] == "ok"
    assert cookie_health.evaluer(str(p))["niveau"] == "ok"


def test_cookie_health_sonde_preserve_mtime_et_copie_nettoyee(tmp_path):
    now = _time.time()
    p = tmp_path / "yt_cookies.txt"
    _ecrire_cookies(p, [f".youtube.com\tTRUE\t/\tTRUE\t{int(now + 90 * 86400)}\tSAPISID\tx"])
    ancien_mtime = int(now - 5 * 86400)
    os.utime(p, (ancien_mtime, ancien_mtime))
    vues = {}

    def runner_rewrite(cmd):
        ck_path = cmd[cmd.index("--cookies") + 1]
        vues["path"] = ck_path
        vues["exists_during"] = os.path.isfile(ck_path)
        vues["content_during"] = open(ck_path, "r", encoding="utf-8").read()
        with open(ck_path, "a", encoding="utf-8") as f:
            f.write("# touched by yt-dlp\n")
        return 0, ""

    res = cookie_health.tester_sonde(str(p), force=True, runner=runner_rewrite)
    assert res["resultat"] == "ok"
    assert vues["path"] != str(p)
    assert vues["exists_during"] is True
    assert "SAPISID" in vues["content_during"]
    assert not os.path.exists(vues["path"])
    assert int(os.path.getmtime(p)) == ancien_mtime
    assert "touched by yt-dlp" not in p.read_text(encoding="utf-8")


def test_retro_chapitres_cookies_copie_temp_nettoyage_et_invalidation_originale(tmp_path):
    from unittest.mock import patch
    import retro_chapitres
    from process_runner import ResultatCommande

    now = _time.time()
    p = tmp_path / "yt_cookies.txt"
    _ecrire_cookies(p, [f".youtube.com\tTRUE\t/\tTRUE\t{int(now + 90 * 86400)}\tSAPISID\tx"])
    contenu_orig = p.read_text(encoding="utf-8")
    ancien_mtime = int(now - 5 * 86400)
    os.utime(p, (ancien_mtime, ancien_mtime))

    # 1. Succès : yt-dlp reçoit une copie temporaire distincte, la réécrit, l'original reste intact et la copie est supprimée
    dl_dir_ok = tmp_path / "dl_ok"
    dl_dir_ok.mkdir()
    vues_ok = {}

    def fake_exec_ok(cmd, **kwargs):
        ck_path = cmd[cmd.index("--cookies") + 1]
        vues_ok["path"] = ck_path
        vues_ok["exists_during"] = os.path.isfile(ck_path)
        vues_ok["content_during"] = open(ck_path, "r", encoding="utf-8").read()
        with open(ck_path, "a", encoding="utf-8") as f:
            f.write("# rewritten by yt-dlp\n")
        (dl_dir_ok / "abc12345678.mp4").write_bytes(b"fakevideo")
        return ResultatCommande(returncode=0, lignes=["136|mp4|avc1|1280x720|30"], sortie_extrait="", duree_sec=0.2)

    with patch("retro_chapitres.executer_commande_streamee", side_effect=fake_exec_ok):
        chemin_vid = retro_chapitres.telecharger_video_legere_yt(
            "abc12345678",
            str(dl_dir_ok),
            cookies_file=str(p),
            chemin_config=str(tmp_path / "inexistant.json"),
        )

    assert chemin_vid.endswith("abc12345678.mp4")
    assert vues_ok["path"] != str(p)
    assert vues_ok["exists_during"] is True
    assert vues_ok["content_during"] == contenu_orig
    assert not os.path.exists(vues_ok["path"])
    assert p.read_text(encoding="utf-8") == contenu_orig
    assert int(os.path.getmtime(p)) == ancien_mtime

    # 2. Erreur bot-check : la copie temporaire est nettoyée, l'original est intact,
    #    et _invalider_cookies_passif reçoit bien le chemin ORIGINAL
    dl_dir_err = tmp_path / "dl_err"
    dl_dir_err.mkdir()
    vues_err = {}
    err_txt = "ERROR: [youtube] abc12345678: Sign in to confirm you're not a bot. Use --cookies"

    def fake_exec_err(cmd, **kwargs):
        ck_path = cmd[cmd.index("--cookies") + 1]
        vues_err["path"] = ck_path
        vues_err["exists_during"] = os.path.isfile(ck_path)
        with open(ck_path, "a", encoding="utf-8") as f:
            f.write("# rewritten on error\n")
        return ResultatCommande(returncode=1, lignes=[err_txt], sortie_extrait=err_txt, duree_sec=0.2)

    with patch("retro_chapitres.executer_commande_streamee", side_effect=fake_exec_err), \
         patch("retro_chapitres._invalider_cookies_passif") as m_inval:
        with pytest.raises(RuntimeError):
            retro_chapitres.telecharger_video_legere_yt(
                "abc12345678",
                str(dl_dir_err),
                cookies_file=str(p),
                chemin_config=str(tmp_path / "inexistant.json"),
            )

    assert vues_err["path"] != str(p)
    assert vues_err["exists_during"] is True
    assert not os.path.exists(vues_err["path"])
    assert p.read_text(encoding="utf-8") == contenu_orig
    assert int(os.path.getmtime(p)) == ancien_mtime
    assert m_inval.call_count == 1
    assert m_inval.call_args[0][0] == ["--cookies", str(p)]


def test_cookie_health_sonde_rc0_avec_warning_cookies_rotated(tmp_path):
    now = _time.time()
    p = tmp_path / "yt_cookies.txt"
    _ecrire_cookies(p, [f".youtube.com\tTRUE\t/\tTRUE\t{int(now + 90 * 86400)}\tSAPISID\tx"])
    vues = {}
    warning_msg = (
        "WARNING: [youtube] The provided YouTube account cookies are no longer valid. "
        "They have likely been rotated in the browser as a security measure."
    )

    def runner_rotated(cmd):
        vues["cmd"] = cmd
        return 0, warning_msg

    n = _FakeNotifier()
    assert cookie_health.SONDE_AUTO is False
    res = cookie_health.tester_sonde(str(p), force=True, notifier=n, runner=runner_rotated)
    assert "--no-warnings" not in vues["cmd"]
    assert res["resultat"] == "invalid"
    assert "cookies are no longer valid" in res["detail"]
    assert cookie_health.evaluer(str(p))["niveau"] == "expired"
    assert len(n.appels) == 1


def test_retro_chapitres_invalide_cookies_rotated_puis_http_403(tmp_path):
    from unittest.mock import patch
    import retro_chapitres
    from process_runner import ResultatCommande

    now = _time.time()
    p = tmp_path / "yt_cookies.txt"
    _ecrire_cookies(p, [f".youtube.com\tTRUE\t/\tTRUE\t{int(now + 90 * 86400)}\tSAPISID\tx"])
    dl_dir = tmp_path / "dl_403"
    dl_dir.mkdir()

    lignes_sortie = [
        "WARNING: [youtube] The provided YouTube account cookies are no longer valid. "
        "They have likely been rotated in the browser as a security measure.",
        "ERROR: unable to download video data: HTTP Error 403: Forbidden",
    ]
    appels = []

    def fake_exec_403(cmd, **kwargs):
        appels.append(cmd)
        return ResultatCommande(
            returncode=1,
            lignes=lignes_sortie,
            sortie_extrait="\n".join(lignes_sortie),
            duree_sec=0.2,
        )

    with patch("retro_chapitres.executer_commande_streamee", side_effect=fake_exec_403), \
         patch("retro_chapitres._invalider_cookies_passif") as m_inval:
        with pytest.raises(RuntimeError, match="YouTube authentication required"):
            retro_chapitres.telecharger_video_legere_yt(
                "abc12345678",
                str(dl_dir),
                cookies_file=str(p),
                chemin_config=str(tmp_path / "inexistant.json"),
            )

    assert len(appels) == 1  # ne gaspille pas 3 tentatives inutiles
    assert "--no-warnings" not in appels[0]
    assert appels[0][appels[0].index("--retries") + 1] == "1"
    assert appels[0][appels[0].index("--sleep-requests") + 1] == "1.5"
    assert m_inval.call_count == 1
    assert m_inval.call_args[0][0] == ["--cookies", str(p)]


def test_retro_chapitres_stoppe_immediatement_sur_http_403_seul(tmp_path):
    from unittest.mock import patch
    import retro_chapitres
    from process_runner import ResultatCommande

    dl_dir = tmp_path / "dl_403_seul"
    dl_dir.mkdir()
    lignes_sortie = ["ERROR: unable to download video data: HTTP Error 403: Forbidden"]
    appels = []

    def fake_exec_403(cmd, **kwargs):
        appels.append(cmd)
        return ResultatCommande(
            returncode=1,
            lignes=lignes_sortie,
            sortie_extrait="\n".join(lignes_sortie),
            duree_sec=0.2,
        )

    with patch("retro_chapitres.executer_commande_streamee", side_effect=fake_exec_403), \
         patch("retro_chapitres._invalider_cookies_passif") as m_inval:
        with pytest.raises(RuntimeError, match="403 Forbidden"):
            retro_chapitres.telecharger_video_legere_yt(
                "abc12345678",
                str(dl_dir),
                chemin_config=str(tmp_path / "inexistant.json"),
            )

    assert len(appels) == 1
    assert appels[0][appels[0].index("--retries") + 1] == "1"
    assert appels[0][appels[0].index("--sleep-requests") + 1] == "1.5"
    assert m_inval.call_count == 0
