"""Unit tests for Discord pytest safeguard ([PYTEST]) and Check VOD now (/api/vods/check-now)."""

import json
import os
import sys
import threading
import time
from unittest.mock import MagicMock

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import discord_notifier
from discord_notifier import DiscordNotifier, PREFIXE_PYTEST, PREFIXE_TEST
from tests.test_lot3_webui import _http_req, env_webui  # noqa: F401
from tests.test_orchestrateur_lot1a import orch_isole  # noqa: F401

WEBHOOK_URL = "https://discord.com/api/webhooks/123456789012345678/abcdefghijklmnopqrstuvwxyz123456"


def _notifier_with_webhook(tmp_path):
    sec = tmp_path / "secrets.json"
    sec.write_text(json.dumps({"discord_webhook_url": WEBHOOK_URL}), encoding="utf-8")
    return DiscordNotifier(str(sec))


# ---------------------------------------------------------------------------
# 1. Discord pytest safeguard tests
# ---------------------------------------------------------------------------

def test_discord_blocked_by_default_under_pytest(tmp_path, monkeypatch):
    monkeypatch.delenv("ORCH_DISCORD_ALLOW_PYTEST", raising=False)
    monkeypatch.setenv("PYTEST_CURRENT_TEST", "tests/test_discord_pytest_and_check_vod_now.py::test_blocked")

    appels = []
    monkeypatch.setattr(
        discord_notifier.requests,
        "post",
        lambda url, json=None, timeout=8: appels.append(json) or MagicMock(status_code=204),
    )

    dn = _notifier_with_webhook(tmp_path)
    assert dn.allow_pytest_notifications is False

    # Synchronous test send is blocked
    ok, msg = dn.envoyer_test("alertes")
    assert ok is False
    assert "pytest" in msg.lower()
    assert appels == []

    # Synchronous event preview is blocked
    ok2, msg2 = dn.envoyer_test_evenement("live_demarre")
    assert ok2 is False
    assert "pytest" in msg2.lower()
    assert appels == []

    # Asynchronous lifecycle event is blocked (no thread spawned, no HTTP post)
    assert dn.notifier_live_demarre("MN3", "chzzk", "streamlink") is False
    assert appels == []


@pytest.mark.parametrize("raw_val", ["0", "false", "FALSE", "no", "off", "disabled", "2"])
def test_discord_env_override_strict_falsy_values_stay_blocked(tmp_path, monkeypatch, raw_val):
    monkeypatch.setenv("PYTEST_CURRENT_TEST", "tests/dummy::test_falsy")
    monkeypatch.setenv("ORCH_DISCORD_ALLOW_PYTEST", raw_val)

    appels = []
    monkeypatch.setattr(
        discord_notifier.requests,
        "post",
        lambda url, json=None, timeout=8: appels.append(json) or MagicMock(status_code=204),
    )

    dn = _notifier_with_webhook(tmp_path)
    # Even if config says True, explicit falsy env override must NOT allow it
    dn.configurer_options({"discord_allow_pytest_notifications": True})
    ok, _ = dn.envoyer_test("alertes")
    assert ok is False
    assert appels == []


@pytest.mark.parametrize("raw_val", ["1", "true", "TRUE", "yes", "On"])
def test_discord_env_override_truthy_allows_with_pytest_prefix(tmp_path, monkeypatch, raw_val):
    monkeypatch.setenv("PYTEST_CURRENT_TEST", "tests/dummy::test_truthy")
    monkeypatch.setenv("ORCH_DISCORD_ALLOW_PYTEST", raw_val)

    appels = []
    monkeypatch.setattr(
        discord_notifier.requests,
        "post",
        lambda url, json=None, timeout=8: appels.append(json) or MagicMock(status_code=204),
    )

    dn = _notifier_with_webhook(tmp_path)
    ok, _ = dn.envoyer_test("alertes", is_test=False)
    assert ok is True
    assert len(appels) == 1
    title = appels[0]["embeds"][0]["title"]
    assert title.startswith(PREFIXE_PYTEST)
    assert not title.startswith(PREFIXE_TEST)
    assert PREFIXE_TEST not in title


def test_discord_config_flag_allows_with_pytest_prefix_no_duplication(tmp_path, monkeypatch):
    monkeypatch.delenv("ORCH_DISCORD_ALLOW_PYTEST", raising=False)
    monkeypatch.setenv("PYTEST_CURRENT_TEST", "tests/dummy::test_cfg")

    appels = []
    monkeypatch.setattr(
        discord_notifier.requests,
        "post",
        lambda url, json=None, timeout=8: appels.append(json) or MagicMock(status_code=204),
    )

    dn = _notifier_with_webhook(tmp_path)
    dn.configurer_options({"discord_allow_pytest_notifications": True})

    # 1. Regular embed under pytest -> prefixed once with [PYTEST]
    ok1, _ = dn._poster_embed("alertes", "Live started", is_test=False)
    assert ok1 is True
    assert appels[0]["embeds"][0]["title"] == "[PYTEST] Live started"

    # 2. Already prefixed -> no duplication
    ok2, _ = dn._poster_embed("alertes", "[PYTEST] Already tagged", is_test=False)
    assert ok2 is True
    assert appels[1]["embeds"][0]["title"] == "[PYTEST] Already tagged"

    # 3. Manual Web UI test under pytest -> distinct [PYTEST] + [TEST] without duplicating either
    ok3, _ = dn._poster_embed("alertes", "Preview", is_test=True)
    assert ok3 is True
    assert appels[2]["embeds"][0]["title"] == "[PYTEST] [TEST] Preview"


def test_discord_allow_pytest_persisted_via_webui_api(env_webui):
    url = env_webui["url"]

    code, _, raw = _http_req(url, "/api/discord/config")
    assert code == 200
    data = json.loads(raw)
    assert data["allow_pytest_notifications"] is False

    code_put, _, raw_put = _http_req(
        url,
        "/api/discord/config",
        method="PUT",
        payload={"allow_pytest_notifications": True},
    )
    assert code_put == 200
    res = json.loads(raw_put)
    assert res["allow_pytest_notifications"] is True
    assert res["statut"]["allow_pytest_notifications"] is True


# ---------------------------------------------------------------------------
# 2. Check VOD now (/api/vods/check-now) & early check safeguard tests
# ---------------------------------------------------------------------------

def test_api_vods_check_now_wakes_worker_and_prevents_double_click(env_webui):
    url = env_webui["url"]
    orch = env_webui["orch"]
    now = time.time()
    sid = "20261225_1800_MN3_chzzk_1700000000"

    with orch.lock_state:
        orch.en_attente_vod.clear()
        orch.sessions_en_traitement.clear()
        orch.en_attente_vod.append({
            "session_id": sid,
            "cle_unique": "MN3_chzzk",
            "nom": "MN3",
            "plateforme": "chzzk",
            "id_chaine": "cid_mn3",
            "prefixe_date": "20261225_1800",
            "debut_timestamp": now - 3600,
            "heure_fin": now - 60,
            "start_ts": now - 3600,
            "end_ts": now - 60,
            "fichier_local": str(env_webui["tmp_path"] / "rec.ts"),
            "prochain_essai_ts": now + 1800,
        })
    orch.postlive_wake_event.clear()

    # 1. Missing session_id -> 400
    code_bad, _, _ = _http_req(url, "/api/vods/check-now", method="POST", payload={})
    assert code_bad == 400

    # 2. Unknown session_id -> 404
    code_404, _, _ = _http_req(url, "/api/vods/check-now", method="POST", payload={"session_id": "unknown_id"})
    assert code_404 == 404

    # 3. Valid pending session -> 200, sets verifier_maintenant, preserves heure_fin/end_ts, wakes event
    code_ok, _, raw_ok = _http_req(url, "/api/vods/check-now", method="POST", payload={"session_id": sid})
    assert code_ok == 200
    assert json.loads(raw_ok)["ok"] is True
    assert orch.postlive_wake_event.is_set() is True

    with orch.lock_state:
        sess = orch.en_attente_vod[0]
        assert sess["verifier_maintenant"] is True
        assert sess["prochain_essai_ts"] == 0.0
        assert sess["heure_fin"] == pytest.approx(now - 60, abs=0.01)
        assert sess["end_ts"] == pytest.approx(now - 60, abs=0.01)
        assert orch.session_prete_pour_post_live(sess, now) is True

    # 4. Double-click while already queued -> 409
    code_dup1, _, _ = _http_req(url, "/api/vods/check-now", method="POST", payload={"session_id": sid})
    assert code_dup1 == 409

    # 5. Double-click while actively processing -> 409
    with orch.lock_state:
        orch.en_attente_vod[0]["verifier_maintenant"] = False
        orch.sessions_en_traitement.add(sid)
    code_dup2, _, _ = _http_req(url, "/api/vods/check-now", method="POST", payload={"session_id": sid})
    assert code_dup2 == 409


def test_early_manual_check_does_not_fallback_remux_before_deadline(orch_isole, tmp_path, monkeypatch):
    orch = orch_isole
    orch.HEURES_ATTENTE = 1.0
    orch.stop_event.clear()

    rec_file = tmp_path / "local_backup.ts"
    rec_file.write_bytes(b"TSDATA" * 1024)

    now = time.time()
    sid = "20261225_1900_MN3_chzzk_1700001000"
    session = {
        "session_id": sid,
        "cle_unique": "MN3_chzzk",
        "nom": "MN3",
        "plateforme": "chzzk",
        "id_chaine": "cid_mn3",
        "prefixe_date": "20261225_1900",
        "debut_timestamp": now - 3600,
        "heure_fin": now - 120,  # Only 2 minutes ago (< 1h deadline)
        "start_ts": now - 3600,
        "end_ts": now - 120,
        "fichier_local": str(rec_file),
        "fichiers_locaux": [str(rec_file)],
        "verifier_maintenant": True,
    }

    with orch.lock_state:
        orch.en_attente_vod.clear()
        orch.en_attente_vod.append(dict(session))
        orch.sessions_en_traitement.add(sid)

    remux_mock = MagicMock()
    monkeypatch.setattr(orch, "charger_streamers", lambda: {})
    monkeypatch.setattr(orch, "obtenir_duree_locale", lambda p: 3600.0)
    monkeypatch.setattr(orch, "lire_historique", lambda: [])
    monkeypatch.setattr(orch, "lister_vods_en_ligne", lambda cfg, limite=5: [])
    monkeypatch.setattr(orch, "trouver_clean_vod_couvrant_recording", lambda *a, **kw: None)
    monkeypatch.setattr(orch, "executer_commande_streamee", remux_mock)

    orch.worker_traitement_post_live(dict(session))

    # Fallback remux MUST NOT have been triggered
    remux_mock.assert_not_called()
    # Local recording file must still exist
    assert rec_file.exists()
    # Session must stay in en_attente_vod with verifier_maintenant reset to False and heure_fin intact
    with orch.lock_state:
        assert sid not in orch.sessions_en_traitement
        assert len(orch.en_attente_vod) == 1
        kept = orch.en_attente_vod[0]
        assert kept["session_id"] == sid
        assert kept["verifier_maintenant"] is False
        assert kept["heure_fin"] == pytest.approx(now - 120, abs=0.01)
        assert kept.get("echecs_postlive", 0) == 0


def test_attendre_prochain_cycle_wakes_and_clears_event_without_busy_loop(orch_isole):
    orch = orch_isole
    orch.stop_event.clear()
    orch.postlive_wake_event.clear()

    # 1. Wakes immediately when postlive_wake_event is set, and clears it
    def _wake_soon():
        time.sleep(0.05)
        orch.postlive_wake_event.set()

    t0 = time.monotonic()
    th = threading.Thread(target=_wake_soon, daemon=True)
    th.start()
    orch._attendre_prochain_cycle(5.0)
    elapsed = time.monotonic() - t0
    th.join(timeout=1.0)
    assert elapsed < 1.0
    assert orch.postlive_wake_event.is_set() is False

    # 2. Wakes immediately when stop_event is set
    def _stop_soon():
        time.sleep(0.05)
        orch.stop_event.set()

    t1 = time.monotonic()
    th2 = threading.Thread(target=_stop_soon, daemon=True)
    th2.start()
    orch._attendre_prochain_cycle(5.0)
    elapsed2 = time.monotonic() - t1
    th2.join(timeout=1.0)
    assert elapsed2 < 1.0
    orch.stop_event.clear()
