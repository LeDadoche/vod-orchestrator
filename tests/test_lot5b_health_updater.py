import json
import os
import sys
from unittest.mock import MagicMock, patch

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import system_health
import tool_updater
from tests.test_lot3_webui import _http_req, env_webui  # noqa: F401


def test_system_health_collector_et_masquage_secrets(tmp_path):
    col = system_health.SystemMetricsCollector(base_dir=str(tmp_path), intervalle_sec=5.0, maxlen=60)
    pt = col.collecter_point()
    assert pt["ts"] > 0
    assert 0.0 <= pt["cpu_pct"] <= 100.0
    assert 0.0 <= pt["ram_pct"] <= 100.0
    assert pt["disk_free_go"] >= 0.0

    snap = col.obtenir_snapshot(fenetre_min=15)
    assert snap["psutil_disponible"] is True
    assert len(snap["serie"]) >= 1
    assert any(p["role"] == "orchestrator" for p in snap["processus"])

    # Vérifie que les chemins de cookies/tokens sont masqués dans la vue processus
    cmd_masquee = system_health._masquer_arguments_sensibles(
        ["yt-dlp", "--cookies", "/etc/secret/yt_cookies.txt", "-secrets", "client_secrets.json", "https://youtu.be/abc"]
    )
    assert "/etc/secret/yt_cookies.txt" not in cmd_masquee
    assert "***" in cmd_masquee


def test_healthchecks_pinger_validation_et_api(env_webui):
    url = env_webui["url"]
    tmp_path = env_webui["tmp_path"]

    assert system_health.valider_url_healthcheck("http://hc-ping.com/abc") == ""
    assert system_health.valider_url_healthcheck("https://hc-ping.com/1234-5678") == "https://hc-ping.com/1234-5678"

    # GET /api/health
    code, _, raw = _http_req(url, "/api/health?minutes=15")
    assert code == 200
    data = json.loads(raw.decode("utf-8"))
    assert "courant" in data
    assert "serie" in data
    assert "processus" in data
    assert data["healthchecks"]["configure"] is False

    # POST /api/health/ping sans URL -> 400
    assert _http_req(url, "/api/health/ping", method="POST", payload={})[0] == 400

    # Avec URL dans secrets.json -> 200
    (tmp_path / "secrets.json").write_text(
        json.dumps({"healthchecks_ping_url": "https://hc-ping.com/test-uuid-1234"}),
        encoding="utf-8",
    )
    fake_resp = MagicMock(status_code=200)
    with patch("system_health.requests.get", return_value=fake_resp) as m_get:
        code_p, _, raw_p = _http_req(url, "/api/health/ping", method="POST", payload={})
    assert code_p == 200
    assert json.loads(raw_p)["healthchecks"]["statut"] == "ok"
    m_get.assert_called_once()


def test_tool_updater_analyse_release_notes_et_smoke_test():
    # Breaking change détecté -> risque élevé
    r_high = tool_updater.analyser_notes_version(
        "streamlink",
        "- BREAKING: Removed --hls-live-restart option\n- Fix twitch plugin crash",
    )
    assert r_high["niveau_risque"] == "eleve"
    assert len(r_high["alertes"]) == 1
    assert len(r_high["pertinents"]) == 1

    # Changement pipeline seul -> attention
    r_med = tool_updater.analyser_notes_version(
        "yt-dlp",
        "- [youtube] Fix cookies handling on age-gated streams",
    )
    assert r_med["niveau_risque"] == "attention"

    # Release neutre -> faible
    r_low = tool_updater.analyser_notes_version("yt-dlp", "- [vimeo] Fix subtitle extraction")
    assert r_low["niveau_risque"] == "faible"

    # Comparaison versions
    assert tool_updater.normaliser_tuple_version("2026.12.22") > tool_updater.normaliser_tuple_version("2026.03.17")
    assert tool_updater.normaliser_tuple_version("8.7.0") > tool_updater.normaliser_tuple_version("8.6.3")

    # Smoke test OK puis manquant
    aide_ok = " ".join(tool_updater.OUTILS_GERES["streamlink"]["flags_critiques"])
    with (
        patch("tool_updater.lire_version_locale", return_value="8.7.0"),
        patch("tool_updater.subprocess.run", return_value=MagicMock(returncode=0, stdout=aide_ok, stderr="")),
    ):
        ok, manquants, _ = tool_updater.verifier_compatibilite_outil("streamlink")
    assert ok is True
    assert manquants == []

    aide_ko = "--stream-segment-threads --retry-streams --retry-max --force"  # manque --hls-live-restart
    with (
        patch("tool_updater.lire_version_locale", return_value="9.0.0"),
        patch("tool_updater.subprocess.run", return_value=MagicMock(returncode=0, stdout=aide_ko, stderr="")),
    ):
        ok2, manquants2, _ = tool_updater.verifier_compatibilite_outil("streamlink")
    assert ok2 is False
    assert "--hls-live-restart" in manquants2


def test_tool_updater_blocage_live_et_rollback_automatique(env_webui):
    url = env_webui["url"]
    orch = env_webui["orch"]

    # 1. GET /api/tools/check mocké
    fake_rel = MagicMock(
        status_code=200,
        json=lambda: {
            "tag_name": "99.0.0",
            "published_at": "2026-12-22T10:00:00Z",
            "html_url": "https://github.com/streamlink/streamlink/releases/tag/99.0.0",
            "body": "- Fix twitch HLS stability",
        },
    )
    tool_updater._cache_check["ts"] = 0.0
    with (
        patch("tool_updater.requests.get", return_value=fake_rel),
        patch("tool_updater.lire_version_locale", return_value="8.6.3"),
    ):
        code, _, raw = _http_req(url, "/api/tools/check?force=1")
    assert code == 200
    body = json.loads(raw.decode("utf-8"))
    assert body["outils"]["streamlink"]["maj_disponible"] is True

    # 2. Outil inconnu -> 400
    assert _http_req(url, "/api/tools/update", method="POST", payload={"outil": "rm -rf"})[0] == 400

    # 3. Enregistrement actif -> 409 Conflict (refusé !)
    orch.enregistrements_en_cours["MN3_chzzk"] = {"processus": MagicMock(), "meta": {}}
    try:
        code_busy, _, raw_busy = _http_req(url, "/api/tools/update", method="POST", payload={"outil": "streamlink"})
        assert code_busy == 409
        assert "refused" in json.loads(raw_busy.decode("utf-8"))["error"].lower()
    finally:
        orch.enregistrements_en_cours.clear()

    # 4. Smoke test échoué après pip upgrade -> ROLLBACK automatique vers 8.6.3 !
    appels_pip = []

    def fake_pip(cmd, **_kwargs):
        appels_pip.append(cmd)
        return MagicMock(returncode=0, stdout="ok", stderr="")

    with (
        patch("tool_updater.lire_version_locale", side_effect=["8.6.3", "9.0.0"]),
        patch("tool_updater.subprocess.run", side_effect=fake_pip),
        patch("tool_updater.verifier_compatibilite_outil", return_value=(False, ["--hls-live-restart"], "flag manquant")),
    ):
        code_rb, _, raw_rb = _http_req(url, "/api/tools/update", method="POST", payload={"outil": "streamlink"})
    assert code_rb == 400
    assert "automatic rollback succeeded to 8.6.3" in json.loads(raw_rb.decode("utf-8"))["error"].lower()
    assert len(appels_pip) == 2
    assert "streamlink==8.6.3" in appels_pip[1]
