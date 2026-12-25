"""Unit tests for duplicate recording upload prevention and YouTube history sync/cleanup."""

import json
import os
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import web_ui
from tests.test_orchestrateur_lot1a import orch_isole  # noqa: F401


@pytest.fixture(autouse=True)
def _reset_vod_catalog_cache(orch_isole, tmp_path, monkeypatch):
    monkeypatch.setattr(orch_isole, "FICHIER_VOD_CATALOG", str(tmp_path / "vod_catalog.json"))
    monkeypatch.setattr(orch_isole, "FICHIER_SECRETS", str(tmp_path / "secrets.json"))
    monkeypatch.setattr(orch_isole.discord_notifier, "chemin_secrets", str(tmp_path / "secrets.json"))
    monkeypatch.setattr(orch_isole.healthcheck_pinger, "chemin_secrets", str(tmp_path / "secrets.json"))
    monkeypatch.delenv("ORCH_WEB_TOKEN", raising=False)
    with orch_isole.lock_vod_catalog:
        orch_isole._cache_vod_catalog.clear()
    with orch_isole.lock_state:
        orch_isole.derniers_uploads.clear()
    yield
    with orch_isole.lock_vod_catalog:
        orch_isole._cache_vod_catalog.clear()
    with orch_isole.lock_state:
        orch_isole.derniers_uploads.clear()


def _fake_stream_ok(cmd, **kwargs):
    """Simulates a successful ffmpeg remux by writing a non-empty file to the last arg."""
    out = cmd[-1]
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "wb") as f:
        f.write(b"MP4" * 2048)
    return SimpleNamespace(returncode=0, raison_arret=None, sortie_extrait="")


def _creer_fichier(path, size=4096):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(b"X" * size)
    return str(path)


# ==============================================================================
# 1. DUPLICATE RECORDING PREVENTION AFTER CRASH / RECONNECT
# ==============================================================================

def test_crash_recording_a_et_b_une_seule_clean_vod_annule_b_par_live_id(orch_isole, tmp_path, monkeypatch, caplog):
    """
    Reproduces exact bug scenario:
    Stream crash -> Recording A + Recording B for the same session -> 1 Clean VOD.
    Recording A downloads & queues the Clean VOD and deletes A.
    Recording B sees no unprocessed VOD, detects coverage by Clean VOD (live_id),
    cancels fallback upload, logs clearly, deletes local file B, and never runs ffmpeg.
    """
    orch = orch_isole
    orch.en_attente_vod.clear()

    seg_a = _creer_fichier(tmp_path / "rec_a.ts")
    seg_b = _creer_fichier(tmp_path / "rec_b.ts")
    dl_tmp = _creer_fichier(tmp_path / "clean_vod_dl.mp4", size=8192)

    session_a = {
        "session_id": "sess_a",
        "cle_unique": "MN3_twitch",
        "nom": "MN3",
        "plateforme": "twitch",
        "id_chaine": "mn3",
        "prefixe_date": "20260501_1000",
        "debut_timestamp": 1_700_000_000.0,
        "heure_fin": 1_700_001_000.0,
        "start_ts": 1_700_000_000.0,
        "end_ts": 1_700_001_000.0,
        "live_id": "B999888",
        "stream_id": "B999888",
        "twitch_broadcast_id": "B999888",
        "twitch_started_timestamp": 1_700_000_000.0,
        "fichier_local": seg_a,
        "fichiers_locaux": [seg_a],
    }
    session_b = {
        "session_id": "sess_b",
        "cle_unique": "MN3_twitch",
        "nom": "MN3",
        "plateforme": "twitch",
        "id_chaine": "mn3",
        "prefixe_date": "20260501_1018",
        "debut_timestamp": 1_700_001_100.0,
        "heure_fin": 1_700_003_600.0,
        "start_ts": 1_700_001_100.0,
        "end_ts": 1_700_003_600.0,
        "live_id": "B999888",
        "stream_id": "B999888",
        "twitch_broadcast_id": "B999888",
        "twitch_started_timestamp": 1_700_000_000.0,
        "fichier_local": seg_b,
        "fichiers_locaux": [seg_b],
    }
    orch.en_attente_vod.extend([session_a, session_b])

    clean_vod = {
        "id": "twitch_777001",
        "alt_ids": ["twitch_stream_B999888"],
        "broadcast_id": "B999888",
        "live_id": "B999888",
        "url": "https://www.twitch.tv/videos/777001",
        "duration": 3600.0,
        "timestamp": 1_700_000_000.0,
        "ts_type": "start",
        "prefixe_date": "20260501_1000",
        "source": "twitch_public",
        "title": "Ranked session",
    }

    monkeypatch.setattr(orch, "charger_streamers", lambda: {"MN3_twitch": {"nom": "MN3", "plateforme": "twitch", "id_ou_url": "mn3"}})
    monkeypatch.setattr(orch, "lister_vods_en_ligne", lambda *a, **k: [clean_vod])
    monkeypatch.setattr(orch, "obtenir_duree_locale", lambda p: 1000.0)
    monkeypatch.setattr(orch, "telecharger_vod_isolee", lambda *a, **k: dl_tmp)
    monkeypatch.setattr(orch.twitch_recovery, "recuperer_et_telecharger_vod", lambda *a, **k: (None, False))
    orch.discord_notifier = MagicMock()

    ffmpeg_calls = []
    monkeypatch.setattr(orch, "executer_commande_streamee", lambda cmd, **k: (ffmpeg_calls.append(cmd), _fake_stream_ok(cmd))[1])

    # Step 1: Recording A downloads Clean VOD
    orch.worker_traitement_post_live(session_a)
    assert not os.path.exists(seg_a)
    queue_files_after_a = os.listdir(orch.DIR_QUEUE)
    assert len(queue_files_after_a) == 1
    cat = orch.lire_vod_catalog()
    entry_a = cat[queue_files_after_a[0]]
    assert entry_a["type_capture"] == "vod_propre"
    assert entry_a["live_id"] == "B999888"
    assert entry_a["start_ts"] == pytest.approx(1_700_000_000.0)
    assert entry_a["end_ts"] == pytest.approx(1_700_003_600.0)

    # Step 2: Recording B runs PostLive -> must cancel fallback, delete seg_b, and NOT call ffmpeg
    with caplog.at_level("INFO", logger="OrchestrateurVOD"):
        orch.worker_traitement_post_live(session_b)

    assert not os.path.exists(seg_b), "Redundant local Recording B file must be deleted"
    assert ffmpeg_calls == [], "FFmpeg fallback remux must NOT run for duplicate Recording B"
    assert os.listdir(orch.DIR_QUEUE) == queue_files_after_a, "No duplicate file should be queued"
    assert orch.en_attente_vod == [], "Both sessions should be removed from waiting room"
    assert any("Fallback recording upload cancelled" in rec.message and "twitch_777001" in rec.message for rec in caplog.records)


def test_crash_recording_b_annule_par_chevauchement_temporel_sans_live_id(orch_isole, tmp_path, monkeypatch):
    """When live_id is unavailable, >= 80% temporal overlap inside [vod_start - 5m, vod_end + 5m] cancels Recording B."""
    orch = orch_isole
    orch.en_attente_vod.clear()

    seg_a = _creer_fichier(tmp_path / "a_noid.ts")
    seg_b = _creer_fichier(tmp_path / "b_noid.ts")
    dl_tmp = _creer_fichier(tmp_path / "clean_noid.mp4", size=8192)

    session_a = {
        "session_id": "sess_a_noid",
        "cle_unique": "Xzi_twitch",
        "nom": "Xzi",
        "plateforme": "twitch",
        "id_chaine": "xzi",
        "prefixe_date": "20260502_1200",
        "debut_timestamp": 1_700_100_000.0,
        "heure_fin": 1_700_101_000.0,
        "start_ts": 1_700_100_000.0,
        "end_ts": 1_700_101_000.0,
        "fichier_local": seg_a,
        "fichiers_locaux": [seg_a],
    }
    session_b = {
        "session_id": "sess_b_noid",
        "cle_unique": "Xzi_twitch",
        "nom": "Xzi",
        "plateforme": "twitch",
        "id_chaine": "xzi",
        "prefixe_date": "20260502_1220",
        "debut_timestamp": 1_700_101_200.0,
        "heure_fin": 1_700_103_800.0,  # ends 200s after vod_end, well within +5 min (300s) margin
        "start_ts": 1_700_101_200.0,
        "end_ts": 1_700_103_800.0,
        "fichier_local": seg_b,
        "fichiers_locaux": [seg_b],
    }
    orch.en_attente_vod.extend([session_a, session_b])

    clean_vod = {
        "id": "twitch_888001",
        "alt_ids": [],
        "broadcast_id": "",
        "url": "https://www.twitch.tv/videos/888001",
        "duration": 3600.0,
        "timestamp": 1_700_100_000.0,
        "ts_type": "start",
        "prefixe_date": "20260502_1200",
        "source": "twitch_public",
        "title": "Stream without broadcast_id",
    }

    monkeypatch.setattr(orch, "charger_streamers", lambda: {"Xzi_twitch": {"nom": "Xzi", "plateforme": "twitch", "id_ou_url": "xzi"}})
    monkeypatch.setattr(orch, "lister_vods_en_ligne", lambda *a, **k: [clean_vod])
    monkeypatch.setattr(orch, "obtenir_duree_locale", lambda p: 1000.0)
    monkeypatch.setattr(orch, "telecharger_vod_isolee", lambda *a, **k: dl_tmp)
    orch.discord_notifier = MagicMock()
    ffmpeg_calls = []
    monkeypatch.setattr(orch, "executer_commande_streamee", lambda cmd, **k: (ffmpeg_calls.append(cmd), _fake_stream_ok(cmd))[1])

    orch.worker_traitement_post_live(session_a)
    orch.worker_traitement_post_live(session_b)

    assert not os.path.exists(seg_b)
    assert ffmpeg_calls == []
    assert len(os.listdir(orch.DIR_QUEUE)) == 1


def test_deuxieme_live_distinct_posterieur_garde_fallback_recording(orch_isole, tmp_path, monkeypatch):
    """
    Counter-example: a streamer does a second DISTINCT live after vod_end whose VOD is absent.
    The local Recording fallback must still remux and queue the second live normally.
    """
    orch = orch_isole
    orch.en_attente_vod.clear()

    # Existing Clean VOD from Live 1: [1_700_000_000, 1_700_003_600]
    orch.enregistrer_entree_vod_catalog(
        "20260501_1000_twitch_MN3.mp4",
        cle_unique="MN3_twitch",
        streamer_nom="MN3",
        plateforme="twitch",
        vod_ids=["twitch_live1"],
        live_id="LIVE_1",
        start_ts=1_700_000_000.0,
        end_ts=1_700_003_600.0,
        duration=3600.0,
        type_capture="vod_propre",
        statut_upload="uploade",
    )

    # Distinct Live 2: starts 2 hours after Live 1 ended, no VOD published
    seg_live2 = _creer_fichier(tmp_path / "live2.ts")
    session_live2 = {
        "session_id": "sess_live2",
        "cle_unique": "MN3_twitch",
        "nom": "MN3",
        "plateforme": "twitch",
        "id_chaine": "mn3",
        "prefixe_date": "20260501_1300",
        "debut_timestamp": 1_700_010_800.0,
        "heure_fin": 1_700_014_400.0,
        "start_ts": 1_700_010_800.0,
        "end_ts": 1_700_014_400.0,
        "live_id": "LIVE_2",
        "fichier_local": seg_live2,
        "fichiers_locaux": [seg_live2],
    }
    orch.en_attente_vod.append(session_live2)

    monkeypatch.setattr(orch, "charger_streamers", lambda: {"MN3_twitch": {"nom": "MN3", "plateforme": "twitch", "id_ou_url": "mn3"}})
    monkeypatch.setattr(orch, "lister_vods_en_ligne", lambda *a, **k: [])
    monkeypatch.setattr(orch, "obtenir_duree_locale", lambda p: 3600.0)
    monkeypatch.setattr(orch, "executer_commande_streamee", _fake_stream_ok)
    orch.discord_notifier = MagicMock()

    orch.worker_traitement_post_live(session_live2)

    queued = os.listdir(orch.DIR_QUEUE)
    assert len(queued) == 1
    assert queued[0].startswith("20260501_1300_twitch_MN3")
    assert not os.path.exists(seg_live2)
    assert orch.en_attente_vod == []


def test_normalisation_utc_stricte_avec_date_chzzk_kst(orch_isole):
    """
    CHZZK publishDate is in KST (UTC+9).
    '2026-05-01 21:00:00' KST == '2026-05-01T12:00:00Z' UTC.
    With duration=7200s, the Clean VOD UTC window is [10:00Z, 12:00Z].
    A Recording in UTC [11:00Z, 11:55Z] MUST be covered, while [20:00Z, 20:55Z] must NOT.
    """
    orch = orch_isole
    vod_chzzk = {
        "id": "998877",
        "source": "chzzk",
        "plateforme": "chzzk",
        "publishDate": "2026-05-01 21:00:00",  # KST (UTC+9) -> 12:00:00 UTC
        "ts_type": "publish",
        "duration": 7200.0,
    }
    vod_start, vod_end = orch.extraire_fenetre_vod_utc(vod_chzzk)
    expected_start = datetime(2026, 5, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp()
    expected_end = datetime(2026, 5, 1, 12, 0, 0, tzinfo=timezone.utc).timestamp()
    assert vod_start == pytest.approx(expected_start)
    assert vod_end == pytest.approx(expected_end)

    catalog = {
        "20260501_2100_chzzk_Xzi.mp4": {
            "fichier": "20260501_2100_chzzk_Xzi.mp4",
            "cle_unique": "Xzi_chzzk",
            "plateforme": "chzzk",
            "vod_ids": ["998877"],
            "type_capture": "vod_propre",
            "start_ts": vod_start,
            "end_ts": vod_end,
            "duration": 7200.0,
        }
    }

    # Recording B in UTC: 11:00Z -> 11:55Z (inside [10:00Z, 12:00Z])
    rec_covered = {
        "cle_unique": "Xzi_chzzk",
        "plateforme": "chzzk",
        "start_ts": datetime(2026, 5, 1, 11, 0, 0, tzinfo=timezone.utc).timestamp(),
        "end_ts": datetime(2026, 5, 1, 11, 55, 0, tzinfo=timezone.utc).timestamp(),
    }
    res_ok = orch.trouver_clean_vod_couvrant_recording(rec_covered, catalog=catalog)
    assert res_ok is not None
    assert res_ok["vod_id"] == "998877"
    assert res_ok["overlap_ratio"] >= 0.80

    # Recording at 20:00Z -> 20:55Z (would falsely overlap if KST 21:00 were treated as UTC!)
    rec_distinct = {
        "cle_unique": "Xzi_chzzk",
        "plateforme": "chzzk",
        "start_ts": datetime(2026, 5, 1, 20, 0, 0, tzinfo=timezone.utc).timestamp(),
        "end_ts": datetime(2026, 5, 1, 20, 55, 0, tzinfo=timezone.utc).timestamp(),
    }
    assert orch.trouver_clean_vod_couvrant_recording(rec_distinct, catalog=catalog) is None


def test_garde_fou_duree_nulle_ou_negative_crash_instantane(orch_isole):
    """
    If end_ts <= start_ts (instant crash), must NOT divide by zero, and must consider
    covered iff rec_start is inside [vod_start - 5 min, vod_end + 5 min].
    """
    orch = orch_isole
    catalog = {
        "20260501_1000_twitch_MN3.mp4": {
            "fichier": "20260501_1000_twitch_MN3.mp4",
            "cle_unique": "MN3_twitch",
            "vod_ids": ["twitch_555"],
            "type_capture": "vod_propre",
            "start_ts": 10_000.0,
            "end_ts": 13_600.0,
        }
    }

    # Instant crash (end_ts == start_ts) inside [9700, 13900]
    rec_zero_in = {"cle_unique": "MN3_twitch", "start_ts": 13_800.0, "end_ts": 13_800.0}
    res = orch.trouver_clean_vod_couvrant_recording(rec_zero_in, catalog=catalog)
    assert res is not None and res["vod_id"] == "twitch_555"

    # Negative duration (end_ts < start_ts) inside window
    rec_neg_in = {"cle_unique": "MN3_twitch", "start_ts": 9_800.0, "end_ts": 9_700.0}
    assert orch.trouver_clean_vod_couvrant_recording(rec_neg_in, catalog=catalog) is not None

    # Instant crash outside window
    rec_zero_out = {"cle_unique": "MN3_twitch", "start_ts": 14_500.0, "end_ts": 14_500.0}
    assert orch.trouver_clean_vod_couvrant_recording(rec_zero_out, catalog=catalog) is None


# ==============================================================================
# 2. MANUAL HISTORY REMOVAL & YOUTUBE BATCH SYNC + PURGE
# ==============================================================================

def _post_json(port, path, payload):
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def test_suppression_manuelle_historique_et_coherence_memoire_daemon(orch_isole, tmp_path):
    """
    Manual removal via /api/vods/catalog/remove atomically removes the entry from
    vod_catalog.json (+ .bak) AND daemon in-memory derniers_uploads (+ state.json),
    without breaking other entries or historique_vods.json, and a subsequent
    sauvegarder_etat() does NOT resurrect the removed entry.
    """
    orch = orch_isole
    orch.ajouter_historique_multiple(["twitch_111", "twitch_222"])

    orch.enregistrer_entree_vod_catalog(
        "20260501_1000_twitch_MN3.mp4",
        cle_unique="MN3_twitch",
        vod_ids=["twitch_111"],
        type_capture="vod_propre",
    )
    orch.marquer_upload_vod_catalog(
        "20260501_1000_twitch_MN3.mp4",
        video_id="VID_KEEP_01",
        url_youtube="https://youtu.be/VID_KEEP_01",
        statut_upload="uploade",
    )
    orch.enregistrer_entree_vod_catalog(
        "20260501_1015_twitch_MN3.mp4",
        cle_unique="MN3_twitch",
        vod_ids=["twitch_222"],
        type_capture="recording",
    )
    orch.marquer_upload_vod_catalog(
        "20260501_1015_twitch_MN3.mp4",
        video_id="VID_DUP_002",
        url_youtube="https://youtu.be/VID_DUP_002",
        statut_upload="uploade",
    )

    with orch.lock_state:
        orch.derniers_uploads[:] = [
            {"fichier": "20260501_1000_twitch_MN3.mp4", "video_id": "VID_KEEP_01", "titre": "Keep"},
            {"fichier": "20260501_1015_twitch_MN3.mp4", "video_id": "VID_DUP_002", "titre": "Dup"},
        ]
    orch.sauvegarder_etat()

    srv = web_ui.ServeurWebUI(host="127.0.0.1", port=0, orchestrateur_mod=orch, auth_token="")
    srv.demarrer()
    try:
        port = srv.httpd.server_address[1]
        st, body = _post_json(
            port,
            "/api/vods/catalog/remove",
            {"fichier": "20260501_1015_twitch_MN3.mp4", "video_id": "VID_DUP_002"},
        )
        assert st == 200
        assert body["ok"] is True
        assert body["trouve"] is True
        assert body["removed_catalog"] == 1
        assert body["removed_recent"] == 1
    finally:
        srv.arreter()

    # Check atomic write + .bak and remaining entries
    assert os.path.isfile(orch.FICHIER_VOD_CATALOG + ".bak")
    cat = orch.lire_vod_catalog()
    assert "20260501_1015_twitch_MN3.mp4" not in cat
    assert "20260501_1000_twitch_MN3.mp4" in cat

    # historique_vods.json must remain untouched
    assert set(orch.lire_historique()) == {"twitch_111", "twitch_222"}

    # Daemon in-memory coherence: calling sauvegarder_etat() must NOT resurrect the deleted entry
    assert [u["video_id"] for u in orch.derniers_uploads] == ["VID_KEEP_01"]
    orch.sauvegarder_etat()
    with open(orch.FICHIER_STATE, "r", encoding="utf-8") as f:
        state_disk = json.load(f)
    assert [u["video_id"] for u in state_disk["derniers_uploads"]] == ["VID_KEEP_01"]


def test_sync_youtube_par_lots_de_50_marquage_et_purge(orch_isole, monkeypatch):
    """
    Sync YouTube queries videos.list(part='status') in batches of 50 IDs (1 quota unit/batch),
    flags missing IDs as deleted on YouTube, leaves existing IDs untouched, and purge removes them
    from disk and daemon memory.
    """
    orch = orch_isole
    total_ids = 120
    deleted_expected = {"YTID_000010", "YTID_000115"}

    with orch.lock_state:
        orch.derniers_uploads.clear()

    for i in range(total_ids):
        vid = f"YTID_{i:06d}"
        fn = f"20260501_{i:04d}_twitch_MN3.mp4"
        orch.marquer_upload_vod_catalog(
            fn,
            cle_unique="MN3_twitch",
            video_id=vid,
            url_youtube=f"https://youtu.be/{vid}",
            statut_upload="uploade",
        )
        if i in (10, 115, 5):
            with orch.lock_state:
                orch.derniers_uploads.append({"fichier": fn, "video_id": vid, "titre": f"T{i}"})
    orch.sauvegarder_etat()

    batches_seen = []

    class _FakeVideosResource:
        def list(self, part, id):
            assert part == "status"
            ids_lot = [x for x in id.split(",") if x]
            assert len(ids_lot) <= 50
            batches_seen.append(ids_lot)
            items = [{"id": x, "status": {"privacyStatus": "private"}} for x in ids_lot if x not in deleted_expected]
            return SimpleNamespace(execute=lambda: {"items": items})

    fake_yt = SimpleNamespace(videos=lambda: _FakeVideosResource())
    quota_before = orch.quota_tracker.obtenir_resume()["unites_estimees"]

    res = orch.synchroniser_statut_youtube(youtube_client=fake_yt)
    assert res["ok"] is True
    assert res["checked"] == 120
    assert res["batches"] == 3
    assert [len(b) for b in batches_seen] == [50, 50, 20]
    assert res["existing"] == 118
    assert res["deleted"] == 2
    assert set(res["deleted_ids"]) == deleted_expected

    quota_after = orch.quota_tracker.obtenir_resume()["unites_estimees"]
    assert quota_after - quota_before == 3

    cat = orch.lire_vod_catalog()
    assert cat["20260501_0010_twitch_MN3.mp4"]["youtube_deleted"] is True
    assert cat["20260501_0010_twitch_MN3.mp4"]["statut_upload"] == "supprimee_youtube"
    assert cat["20260501_0005_twitch_MN3.mp4"]["youtube_deleted"] is False
    assert cat["20260501_0005_twitch_MN3.mp4"]["statut_upload"] == "uploade"

    # Purge deleted entries and verify daemon memory coherence
    res_purge = orch.purger_entrees_supprimees_youtube()
    assert res_purge["purged_catalog"] == 2
    assert res_purge["purged_recent"] == 2
    assert "20260501_0010_twitch_MN3.mp4" not in orch.lire_vod_catalog()
    assert [u["video_id"] for u in orch.derniers_uploads] == ["YTID_000005"]

    orch.sauvegarder_etat()
    with open(orch.FICHIER_STATE, "r", encoding="utf-8") as f:
        state_disk = json.load(f)
    assert [u["video_id"] for u in state_disk["derniers_uploads"]] == ["YTID_000005"]


def test_sync_youtube_erreur_reseau_ou_quota_ne_modifie_rien(orch_isole):
    """If any YouTube API batch fails (network/quota/auth), local state must remain completely untouched."""
    orch = orch_isole
    orch.marquer_upload_vod_catalog(
        "20260501_1000_twitch_MN3.mp4",
        video_id="YTID_SAFE_1",
        url_youtube="https://youtu.be/YTID_SAFE_1",
        statut_upload="uploade",
    )
    with orch.lock_state:
        orch.derniers_uploads[:] = [{"fichier": "20260501_1000_twitch_MN3.mp4", "video_id": "YTID_SAFE_1"}]
    orch.sauvegarder_etat()

    class _FailingVideos:
        def list(self, part, id):
            def _boom():
                raise RuntimeError("quotaExceeded / network error")
            return SimpleNamespace(execute=_boom)

    fake_yt = SimpleNamespace(videos=lambda: _FailingVideos())
    with pytest.raises(RuntimeError, match="quotaExceeded"):
        orch.synchroniser_statut_youtube(youtube_client=fake_yt)

    cat = orch.lire_vod_catalog()
    assert cat["20260501_1000_twitch_MN3.mp4"]["youtube_deleted"] is False
    assert cat["20260501_1000_twitch_MN3.mp4"]["statut_upload"] == "uploade"
    assert orch.derniers_uploads[0].get("youtube_deleted") is None


def test_sync_youtube_refuse_sans_token_oauth_proprietaire(orch_isole, tmp_path):
    """
    YouTube Sync must NEVER fall back to anonymous/unauthenticated calls (which would misclassify
    private videos as deleted). Missing OAuth token must raise an explicit RuntimeError and modify nothing.
    """
    orch = orch_isole
    orch.marquer_upload_vod_catalog(
        "20260501_1000_twitch_MN3.mp4",
        video_id="YTID_PRIV_1",
        url_youtube="https://youtu.be/YTID_PRIV_1",
        statut_upload="uploade",
    )
    missing_token = str(tmp_path / "nonexistent_token.json")
    with pytest.raises(RuntimeError, match="OAuth token is missing"):
        orch.synchroniser_statut_youtube(youtube_client=None, fichier_token=missing_token)

    cat = orch.lire_vod_catalog()
    assert cat["20260501_1000_twitch_MN3.mp4"]["youtube_deleted"] is False
