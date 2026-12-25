"""Unit and integration tests for Activity Pipeline / Timeline, progress parsers, persistence, and SSE."""

import json
import os
import sys
import threading
import time
import urllib.request
from unittest.mock import patch

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import pipeline_tracker
import process_runner
import web_ui
from tests.test_orchestrateur_lot1a import orch_isole  # noqa: F401


# ==============================================================================
# 1. PIPELINE TRACKER MODEL: TRANSITIONS, DURATIONS, ROTATION, MANUAL OCR
# ==============================================================================

def test_pipeline_live_clean_vod_transitions_and_durations():
    pt = pipeline_tracker.PipelineTracker(max_history=10)
    jid = pt.create_job(
        kind="live_clean_vod",
        streamer="MN3",
        cle_unique="MN3_chzzk",
        plateforme="chzzk",
        title="Ranked session",
        initial_step="recording",
        initial_detail="streamlink",
        started_at=1000.0,
    )

    pt.update_progress(jid, "recording", percent=None, speed="8.50 Mbps", downloaded_bytes=500_000_000, indeterminate=True)
    snap_rec = pt.export_snapshot(now=1060.0)
    assert len(snap_rec["active"]) == 1
    job_rec = snap_rec["active"][0]
    assert job_rec["duration_sec"] == 60.0
    assert job_rec["steps"][0]["key"] == "recording"
    assert job_rec["steps"][0]["status"] == "active"
    assert job_rec["steps"][0]["duration_sec"] == 60.0
    assert job_rec["steps"][0]["progress"]["indeterminate"] is True
    assert job_rec["steps"][0]["progress"]["percent"] is None

    pt.complete_step(jid, "recording", detail="500.0 MB", now=1100.0)
    pt.bind_session(jid, "sess_1")
    pt.start_step(jid, "waiting_vod", detail="Wait 1h", now=1100.0)
    assert pt.find_by_session("sess_1") == jid

    pt.complete_step(jid, "waiting_vod", now=1700.0)
    pt.start_step(jid, "vod_check", detail="Checking CHZZK", now=1700.0)
    pt.complete_step(jid, "vod_check", detail="VOD 99999 (CHZZK)", now=1705.0)
    pt.start_step(jid, "download", detail="CHZZK", now=1705.0)
    pt.update_progress(jid, "download", percent=50.0, speed="40.0 MB/s", downloaded_bytes=2_000_000_000, eta_sec=50)
    pt.complete_step(jid, "download", detail="CHZZK · 4000.0 MB", now=1805.0)
    pt.bind_filename(jid, "20261225_1200_chzzk_MN3.mp4")

    # OCR disabled -> skipped, then YouTube upload (real order: OCR -> Upload -> Done)
    pt.skip_step(jid, "ocr_chapters", detail="Disabled", now=1805.0)
    pt.start_step(jid, "youtube_upload", detail="4000.0 MB · unlisted", now=1805.0)
    pt.update_progress(jid, "youtube_upload", percent=75.0, speed="150.0 Mbps", downloaded_bytes=3_000_000_000, total_bytes=4_000_000_000, eta_sec=20)
    pt.update_meta(jid, video_id="AbCdEf12345", url_youtube="https://youtu.be/AbCdEf12345")
    pt.complete_step(jid, "youtube_upload", detail="AbCdEf12345", now=1905.0)
    done_job = pt.finish_job(jid, status="done", outcome="done", detail="AbCdEf12345", now=1905.0)

    assert done_job is not None
    assert done_job["status"] == "done"
    assert done_job["duration_sec"] == 905.0
    keys = [s["key"] for s in done_job["steps"]]
    assert keys == ["recording", "waiting_vod", "vod_check", "download", "ocr_chapters", "youtube_upload", "done"]
    by_key = {s["key"]: s for s in done_job["steps"]}
    assert by_key["recording"]["duration_sec"] == 100.0
    assert by_key["waiting_vod"]["duration_sec"] == 600.0
    assert by_key["vod_check"]["duration_sec"] == 5.0
    assert by_key["download"]["duration_sec"] == 100.0
    assert by_key["ocr_chapters"]["status"] == "skipped"
    assert by_key["youtube_upload"]["duration_sec"] == 100.0
    assert by_key["done"]["status"] == "done"

    snap_end = pt.export_snapshot()
    assert snap_end["active"] == []
    assert len(snap_end["recent"]) == 1
    assert snap_end["recent"][0]["video_id"] == "AbCdEf12345"


def test_pipeline_live_fallback_and_duplicate_cancelled_and_catchup():
    pt = pipeline_tracker.PipelineTracker(max_history=10)

    # 1. Live -> Fallback Recording
    j_fb = pt.create_job(kind="live_clean_vod", streamer="Proud", cle_unique="Proud_twitch", plateforme="twitch", initial_step="recording", started_at=2000.0)
    pt.complete_step(j_fb, "recording", now=2050.0)
    pt.start_step(j_fb, "waiting_vod", now=2050.0)
    pt.complete_step(j_fb, "waiting_vod", now=2100.0)
    pt.start_step(j_fb, "vod_check", now=2100.0)
    pt.switch_to_fallback(j_fb, vod_check_detail="VOD unavailable", now=2104.0)
    pt.start_step(j_fb, "ffmpeg_remux", detail="Remuxing .ts", now=2104.0)
    pt.complete_step(j_fb, "ffmpeg_remux", detail="1200.0 MB", now=2124.0)
    pt.start_step(j_fb, "ocr_chapters", detail="OCR (ko)", now=2124.0)
    pt.complete_step(j_fb, "ocr_chapters", detail="4 chapter(s)", now=2154.0)
    pt.start_step(j_fb, "youtube_upload", now=2154.0)
    pt.complete_step(j_fb, "youtube_upload", now=2200.0)
    res_fb = pt.finish_job(j_fb, status="done", outcome="done", now=2200.0)
    assert res_fb["kind"] == "live_fallback"
    assert [s["key"] for s in res_fb["steps"]] == [
        "recording", "waiting_vod", "vod_check", "ffmpeg_remux", "ocr_chapters", "youtube_upload", "done"
    ]
    assert res_fb["steps"][2]["detail"] == "VOD unavailable"
    assert res_fb["steps"][3]["duration_sec"] == 20.0

    # 2. Duplicate cancelled
    j_dup = pt.create_job(kind="live_clean_vod", streamer="Lip", cle_unique="Lip_chzzk", plateforme="chzzk", initial_step="recording", started_at=3000.0)
    pt.complete_step(j_dup, "recording", now=3020.0)
    pt.start_step(j_dup, "waiting_vod", now=3020.0)
    pt.complete_step(j_dup, "waiting_vod", now=3030.0)
    pt.start_step(j_dup, "vod_check", now=3030.0)
    pt.complete_step(j_dup, "vod_check", detail="Duplicate covered by VOD 777", now=3032.0)
    res_dup = pt.finish_job(j_dup, status="cancelled", outcome="duplicate_cancelled", skip_remaining=True, skip_detail="Duplicate cancelled", now=3032.0)
    assert res_dup["status"] == "cancelled"
    assert res_dup["outcome"] == "duplicate_cancelled"
    by_k = {s["key"]: s for s in res_dup["steps"]}
    assert by_k["download"]["status"] == "skipped"
    assert by_k["ocr_chapters"]["status"] == "skipped"
    assert by_k["youtube_upload"]["status"] == "skipped"

    # 3. Catch-up
    j_cu = pt.create_job(kind="catchup", streamer="HeeSang", cle_unique="HeeSang_twitch", plateforme="twitch", initial_step="queued", started_at=4000.0)
    assert pt.get_job(j_cu)["status"] == "queued"
    pt.complete_step(j_cu, "queued", now=4010.0)
    pt.start_step(j_cu, "download", detail="vodvod.top", now=4010.0)
    pt.complete_step(j_cu, "download", detail="vodvod.top · 900.0 MB", now=4060.0)
    pt.skip_step(j_cu, "ocr_chapters", detail="Disabled", now=4060.0)
    pt.start_step(j_cu, "youtube_upload", now=4060.0)
    pt.complete_step(j_cu, "youtube_upload", now=4100.0)
    res_cu = pt.finish_job(j_cu, status="done", outcome="done", now=4100.0)
    assert [s["key"] for s in res_cu["steps"]] == ["queued", "download", "ocr_chapters", "youtube_upload", "done"]
    assert res_cu["duration_sec"] == 100.0


def test_pipeline_manual_ocr_archives_without_zombie_and_updates_on_apply():
    pt = pipeline_tracker.PipelineTracker(max_history=10)
    jid = pt.create_job(
        kind="manual_ocr",
        streamer="AbCdEf12345",
        plateforme="youtube",
        title="Test VOD",
        video_id="AbCdEf12345",
        ocr_job_id="ocr_1",
        initial_step="fetch_local",
        started_at=5000.0,
    )
    pt.complete_step(jid, "fetch_local", detail="YouTube 720p · 42.0 MB", now=5010.0)
    pt.start_step(jid, "ocr_scan", detail="OCR (ko)", now=5010.0)
    pt.complete_step(jid, "ocr_scan", detail="6 chapter(s)", now=5040.0)
    pt.skip_step(jid, "apply_chapters", detail="Preview only", now=5040.0)
    pt.finish_job(jid, status="done", outcome="preview_only", detail="6 chapter(s)", now=5040.0)

    # Not left hanging in active jobs
    snap = pt.export_snapshot()
    assert snap["active"] == []
    assert len(snap["recent"]) == 1
    assert snap["recent"][0]["outcome"] == "preview_only"
    assert snap["recent"][0]["steps"][2]["status"] == "skipped"

    # Later user clicks Apply on YouTube -> updates archived job cleanly
    found = pt.find_latest_ocr_for_video("AbCdEf12345")
    assert found == jid
    ok = pt.update_completed_step(
        found,
        "apply_chapters",
        status="done",
        detail="Applied 6 chapter(s)",
        outcome="applied",
        done_detail="Applied (AbCdEf12345)",
        video_id="AbCdEf12345",
        url_youtube="https://youtu.be/AbCdEf12345",
        now=5090.0,
    )
    assert ok is True
    snap2 = pt.export_snapshot()
    assert snap2["active"] == []
    rec = snap2["recent"][0]
    assert rec["outcome"] == "applied"
    assert rec["url_youtube"] == "https://youtu.be/AbCdEf12345"
    assert rec["steps"][2]["status"] == "done"
    assert rec["steps"][2]["detail"] == "Applied 6 chapter(s)"


def test_pipeline_persistence_and_rotation_in_state_json(orch_isole):
    orch = orch_isole
    orch.pipeline_tracker.clear()

    # Complete 14 jobs -> only 10 most recent must be kept and persisted in state.json
    for i in range(14):
        jid = orch.pipeline_tracker.create_job(
            kind="catchup",
            streamer=f"Streamer{i}",
            cle_unique=f"Streamer{i}_chzzk",
            plateforme="chzzk",
            title=f"VOD #{i}",
            initial_step="queued",
            started_at=1000.0 + i * 10,
            job_id=f"job_{i:02d}",
        )
        orch.pipeline_tracker.finish_job(jid, status="done", outcome="done", now=1005.0 + i * 10)

    orch.sauvegarder_etat()

    with open(orch.FICHIER_STATE, "r", encoding="utf-8") as f:
        saved = json.load(f)

    assert "pipeline_history" in saved
    assert len(saved["pipeline_history"]) == 10
    assert [j["id"] for j in saved["pipeline_history"]] == [f"job_{i:02d}" for i in range(13, 3, -1)]

    # Clear memory, add a waiting session in state.json, and reload at startup
    saved["en_attente_vod"] = [{
        "session_id": "20261225_1000_MN3_chzzk_999",
        "cle_unique": "MN3_chzzk",
        "nom": "MN3",
        "plateforme": "chzzk",
        "id_chaine": "abc",
        "prefixe_date": "20261225_1000",
        "debut_timestamp": 1000.0,
        "heure_fin": 2000.0,
        "fichier_local": "dummy.ts",
    }]
    with open(orch.FICHIER_STATE, "w", encoding="utf-8") as f:
        json.dump(saved, f)

    orch.pipeline_tracker.clear()
    orch.charger_etat_au_demarrage()

    snap = orch.exporter_etat_memoire()["pipeline_jobs"]
    assert len(snap["recent"]) == 10
    assert snap["recent"][0]["id"] == "job_13"
    assert len(snap["active"]) == 1
    assert snap["active"][0]["session_id"] == "20261225_1000_MN3_chzzk_999"
    assert snap["active"][0]["steps"][1]["key"] == "waiting_vod"
    assert snap["active"][0]["steps"][1]["status"] == "active"


# ==============================================================================
# 2. PROGRESS PARSERS (CVDV2, YT-DLP, FFMPEG, YOUTUBEUPLOADER, DISK FALLBACK)
# ==============================================================================

def test_parser_progression_cvdv2_korean_real_lines():
    line = "2026-12-25 19:40:01,123 - INFO - [headless] - 진행률  42% | 속도 38.4 MB/s | 남은시간 00:04:12 | 누적 1234567890 bytes"
    p = process_runner.parser_progression_cvdv2(line)
    assert p is not None
    assert p["percent"] == 42.0
    assert p["speed"] == "38.4 MB/s"
    assert p["eta"] == "00:04:12"
    assert p["eta_sec"] == 252
    assert p["downloaded_bytes"] == 1234567890
    assert p["indeterminate"] is False

    line_na = "진행률 100% | 속도 0.0 MB/s | 남은시간 N/A | 누적 5,000,000 bytes"
    p2 = process_runner.parser_progression_cvdv2(line_na)
    assert p2 is not None
    assert p2["percent"] == 100.0
    assert p2["eta"] == ""
    assert p2["eta_sec"] is None
    assert p2["downloaded_bytes"] == 5000000


def test_parser_progression_ytdlp_detailed_variants():
    # Standard fragmented HLS line
    l1 = "[download]  45.2% of ~ 10.00GiB at   42.10MiB/s ETA 02:18 (frag 120/265)"
    p1 = process_runner.parser_progression_ytdlp_detaillee(l1)
    assert p1 is not None
    assert p1["percent"] == 45.2
    assert p1["speed"] == "42.10MiB/s"
    assert p1["eta_sec"] == 138
    assert p1["total_bytes"] == 10 * (1024 ** 3)
    assert p1["downloaded_bytes"] == int(round(p1["total_bytes"] * 0.452))
    assert p1["indeterminate"] is False

    # Unknown speed & ETA
    l2 = "[download]  12.0% of ~2.50GiB at Unknown B/s ETA Unknown"
    p2 = process_runner.parser_progression_ytdlp_detaillee(l2)
    assert p2 is not None
    assert p2["percent"] == 12.0
    assert p2["speed"] == ""
    assert p2["eta_sec"] is None

    # Size-only line (no total size -> indeterminate, never fake 0%)
    l3 = "[download]   125.50MiB at   18.20MiB/s (00:00:07)"
    p3 = process_runner.parser_progression_ytdlp_detaillee(l3)
    assert p3 is not None
    assert p3["percent"] is None
    assert p3["indeterminate"] is True
    assert p3["downloaded_bytes"] == int(round(125.5 * 1024 * 1024))
    assert p3["speed"] == "18.20MiB/s"


def test_parser_progression_ffmpeg_with_and_without_duration():
    line = "frame= 1234 fps=400 q=-1.0 size=  51200kB time=00:15:00.00 bitrate=1700.0kbits/s speed=20.0x"

    # With total source duration (30 min = 1800s -> 50%, remaining 900s / 20x = 45s)
    p_det = process_runner.parser_progression_ffmpeg(line, total_duration_sec=1800.0)
    assert p_det is not None
    assert p_det["percent"] == 50.0
    assert p_det["eta_sec"] == 45
    assert p_det["indeterminate"] is False
    assert p_det["downloaded_bytes"] == 51200 * 1024

    # Without source duration -> indeterminate (no fake 0%)
    p_ind = process_runner.parser_progression_ffmpeg(line)
    assert p_ind is not None
    assert p_ind["percent"] is None
    assert p_ind["eta_sec"] is None
    assert p_ind["indeterminate"] is True
    assert p_ind["downloaded_bytes"] == 51200 * 1024


def test_parser_progression_youtubeuploader_normalized_fields():
    line = "Progress: 196.02 Mbit/s (23.37 MiB/s), 5405920k / 10811840k (50.0%) ETA 3m45s, Elapsed 3m45s"
    p = process_runner.parser_progression_youtubeuploader(line)
    assert p is not None
    assert p["percent"] == 50.0
    assert p["downloaded_bytes"] == 5405920 * 1024
    assert p["total_bytes"] == 10811840 * 1024
    assert p["eta_sec"] == 225
    assert p["speed"] == "196.0 Mbps"
    assert p["indeterminate"] is False


def test_disk_monitor_fallback_emits_indeterminate_bytes_without_fake_zero(tmp_path):
    events = []
    f_out = tmp_path / "downloading.mp4"
    f_out.write_bytes(b"x" * (2 * 1024 * 1024))

    with process_runner.MoniteurDisqueProgression(
        str(tmp_path),
        events.append,
        has_structured_progress=lambda: False,
        interval=0.2,
    ):
        time.sleep(0.35)
        f_out.write_bytes(b"x" * (4 * 1024 * 1024))
        time.sleep(0.35)

    assert len(events) >= 1
    assert all(e["percent"] is None and e["indeterminate"] is True for e in events)
    assert events[-1]["downloaded_bytes"] >= 2 * 1024 * 1024


def test_telecharger_vod_isolee_cvdv2_env_and_ytdlp_flags_and_zero_disk_writes_on_ticks(orch_isole, tmp_path):
    orch = orch_isole
    orch.pipeline_tracker.clear()

    captured_cvdv2 = {}
    progress_received = []

    def fake_exec_cvdv2(cmd, env=None, on_line=None, **kwargs):
        captured_cvdv2["cmd"] = list(cmd)
        captured_cvdv2["env"] = dict(env or {})
        if on_line:
            on_line("2026-12-25 19:40:01,123 - INFO - [headless] - 진행률  35% | 속도 25.0 MB/s | 남은시간 00:02:00 | 누적 500000000 bytes")
            on_line("2026-12-25 19:40:02,123 - INFO - [headless] - 진행률  70% | 속도 30.0 MB/s | 남은시간 00:01:00 | 누적 1000000000 bytes")
        out_file = tmp_path / "cvd" / "video.mp4"
        out_file.write_bytes(b"0" * 4096)
        return process_runner.ResultatCommande(returncode=0, lignes=["ok"], sortie_extrait="ok", duree_sec=2.0)

    with (
        patch("orchestrateur.executer_commande_streamee", side_effect=fake_exec_cvdv2),
        patch("orchestrateur.sauvegarder_etat") as mock_save,
    ):
        res_path = orch.telecharger_vod_isolee(
            "chzzk",
            "https://chzzk.naver.com/video/12345",
            str(tmp_path / "cvd"),
            on_progress=progress_received.append,
        )

    assert res_path is not None
    # Guardrail #1: Windows UTF-8 & unbuffered env + -u
    assert "-u" in captured_cvdv2["cmd"]
    assert captured_cvdv2["env"].get("PYTHONUNBUFFERED") == "1"
    assert captured_cvdv2["env"].get("PYTHONUTF8") == "1"
    assert captured_cvdv2["env"].get("PYTHONIOENCODING") == "utf-8"
    assert len(progress_received) >= 2
    assert progress_received[-1]["percent"] == 70.0
    # Guardrail #4: zero state.json writes on progress ticks
    assert mock_save.call_count == 0

    # Twitch yt-dlp must pass --progress and --newline
    captured_ytdlp = {}

    def fake_exec_ytdlp(cmd, on_line=None, **kwargs):
        captured_ytdlp["cmd"] = list(cmd)
        if on_line:
            on_line("[download]  60.0% of ~ 2.00GiB at 20.00MiB/s ETA 00:40")
        out_file = tmp_path / "tw" / "v1.mp4"
        out_file.write_bytes(b"0" * 4096)
        return process_runner.ResultatCommande(returncode=0, lignes=["ok"], sortie_extrait="ok", duree_sec=1.0)

    with patch("orchestrateur.executer_commande_streamee", side_effect=fake_exec_ytdlp):
        res_tw = orch.telecharger_vod_isolee(
            "twitch",
            "https://www.twitch.tv/videos/123456",
            str(tmp_path / "tw"),
        )
    assert res_tw is not None
    assert "--progress" in captured_ytdlp["cmd"]
    assert "--newline" in captured_ytdlp["cmd"]


# ==============================================================================
# 3. ORCHESTRATOR END-TO-END FLOWS (FALLBACK & DUPLICATE) + API & SSE
# ==============================================================================

def test_worker_post_live_fallback_updates_pipeline(orch_isole, tmp_path):
    orch = orch_isole
    orch.pipeline_tracker.clear()

    rec_file = os.path.join(orch.DIR_TEMP_RECORDS, "20261225_1000_MN3_chzzk.ts")
    os.makedirs(os.path.dirname(rec_file), exist_ok=True)
    with open(rec_file, "wb") as f:
        f.write(b"0" * 4096)

    session = {
        "session_id": "sess_fb_1",
        "cle_unique": "MN3_chzzk",
        "nom": "MN3",
        "plateforme": "chzzk",
        "id_chaine": "chan1",
        "prefixe_date": "20261225_1000",
        "debut_timestamp": time.time() - 7200,
        "heure_fin": time.time() - 5000,
        "fichier_local": rec_file,
        "fichiers_locaux": [rec_file],
    }
    orch.en_attente_vod.append(dict(session))

    def fake_remux(cmd, on_line=None, **kwargs):
        if on_line:
            on_line("frame= 500 fps=300 q=-1.0 size= 20480kB time=00:05:00.00 bitrate=1000kbits/s speed=15.0x")
        out_tmp = cmd[-1]
        with open(out_tmp, "wb") as f:
            f.write(b"1" * 4096)
        return process_runner.ResultatCommande(returncode=0, lignes=["ok"], sortie_extrait="ok", duree_sec=1.0)

    with (
        patch("orchestrateur.lister_vods_en_ligne", return_value=[]),
        patch("orchestrateur.obtenir_duree_locale", return_value=600.0),
        patch("orchestrateur.executer_commande_streamee", side_effect=fake_remux),
    ):
        orch.worker_traitement_post_live(session)

    snap = orch.obtenir_snapshot_statut()["pipeline_jobs"]
    assert len(snap["active"]) == 1
    job = snap["active"][0]
    assert job["kind"] == "live_fallback"
    by_k = {s["key"]: s for s in job["steps"]}
    assert by_k["vod_check"]["status"] == "done"
    assert by_k["ffmpeg_remux"]["status"] == "done"
    assert job["filename"].endswith(".mp4")


def test_webui_status_and_sse_pipeline_event_and_dashboard_html(orch_isole):
    orch = orch_isole
    orch.pipeline_tracker.clear()

    srv = web_ui.ServeurWebUI(host="127.0.0.1", port=0, orchestrateur_mod=orch, auth_token="")
    srv.demarrer()
    port = srv.httpd.server_address[1]
    base = f"http://127.0.0.1:{port}"
    try:
        # 1. /api/status exposes pipeline_jobs
        with urllib.request.urlopen(f"{base}/api/status", timeout=5) as r:
            status = json.loads(r.read().decode("utf-8"))
        assert "pipeline_jobs" in status
        assert status["pipeline_jobs"]["active"] == []

        # 2. SSE /api/logs/stream emits `event: pipeline` when a pipeline update occurs
        def _mutate_pipeline():
            time.sleep(0.15)
            jid = orch.pipeline_tracker.create_job(
                kind="catchup",
                streamer="Proper",
                cle_unique="Proper_chzzk",
                plateforme="chzzk",
                title="VOD 42",
                initial_step="download",
                initial_detail="CHZZK",
            )
            orch.pipeline_tracker.update_progress(jid, "download", percent=42.5, speed="35.0 MB/s")

        t = threading.Thread(target=_mutate_pipeline, daemon=True)
        t.start()

        seen_event = None
        seen_data = None
        with urllib.request.urlopen(f"{base}/api/logs/stream?since_id=9999999", timeout=5.0) as resp:
            assert "text/event-stream" in resp.headers.get("Content-Type", "")
            for _ in range(30):
                line = resp.readline().decode("utf-8", errors="replace").strip()
                if line.startswith("event: "):
                    seen_event = line[7:].strip()
                elif line.startswith("data: ") and seen_event == "pipeline":
                    seen_data = json.loads(line[6:])
                    break
        t.join(timeout=2.0)

        assert seen_event == "pipeline"
        assert seen_data is not None
        assert len(seen_data["active"]) == 1
        assert seen_data["active"][0]["streamer"] == "Proper"
        assert seen_data["active"][0]["steps"][1]["progress"]["percent"] == 42.5

        # 3. Dashboard HTML replaced #card-downloads with #card-pipeline and subscribes to SSE pipeline event
        with urllib.request.urlopen(f"{base}/", timeout=5) as r:
            html = r.read().decode("utf-8")
        assert 'id="card-downloads"' not in html
        assert 'id="card-pipeline"' in html
        assert "addEventListener('pipeline'" in html
        assert 'id="box-postlive"' in html
    finally:
        srv.arreter()
