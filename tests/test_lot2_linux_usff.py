import os
import sys
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import vod_common
import ow2_chapters
import twitch_recovery
from tests.test_orchestrateur_lot1a import orch_isole  # noqa: F401


# ==============================================================================
# 1. CHEMINS PORTABLES (ENV VARS) & GARDE-FOU CHEMIN WINDOWS SOUS LINUX
# ==============================================================================

def test_resoudre_chemins_runtime_et_garde_fou_windows(monkeypatch, tmp_path):
    monkeypatch.setenv("ORCH_CONFIG_DIR", str(tmp_path / "cfg"))
    monkeypatch.setenv("ORCH_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("ORCH_SECRETS_DIR", str(tmp_path / "sec"))
    monkeypatch.setenv("ORCH_LOGS_DIR", str(tmp_path / "logs"))

    ch = vod_common.resoudre_chemins_runtime(str(tmp_path / "app"))
    assert ch["fichier_config"] == os.path.join(str(tmp_path / "cfg"), "config.json")
    assert ch["fichier_state"] == os.path.join(str(tmp_path / "state"), "state.json")
    assert ch["fichier_client_secrets"] == os.path.join(str(tmp_path / "sec"), "client_secrets.json")
    assert ch["fichier_yt_uploader_token"] == os.path.join(str(tmp_path / "sec"), "request.token")
    assert ch["fichier_yt_chapters_token"] == os.path.join(str(tmp_path / "sec"), "yt_chapters_token.json")
    assert ch["dir_logs"] == str(tmp_path / "logs")

    # Simule Linux recevant un config.json avec un chemin Windows -> bascule vers défaut Linux
    with patch("vod_common.os.name", "posix"):
        res = vod_common.resoudre_chemin_portable(
            r"C:\Users\Example\Videos\Recordings",
            "/srv/vod_recordings",
            nom_param="base_dir",
        )
        assert res == "/srv/vod_recordings"

    # Priorité variable d'environnement
    monkeypatch.setenv("ORCH_DATA_DIR", "/mnt/ssd/vods")
    assert vod_common.resoudre_chemin_portable(
        r"C:\Users\Example\Videos\Recordings",
        "/srv/vod_recordings",
        env_var="ORCH_DATA_DIR",
    ) == "/mnt/ssd/vods"


# ==============================================================================
# 2. VERROU D'INSTANCE UNIQUE OS (FLOCK / MSVCRT)
# ==============================================================================

def test_verrou_instance_unique_exclusif(tmp_path):
    lock_path = str(tmp_path / "orchestrateur.lock")
    pid_path = str(tmp_path / "orchestrateur.pid")

    v1 = vod_common.VerrouInstanceUnique(lock_path, chemin_pid=pid_path)
    v2 = vod_common.VerrouInstanceUnique(lock_path, chemin_pid=pid_path)

    assert v1.acquerir() is True
    assert os.path.isfile(pid_path)
    with open(pid_path, "r", encoding="utf-8") as f:
        assert f.read().strip() == str(os.getpid())

    # Un 2e verrou simultané sur le même fichier doit être refusé immédiatement
    assert v2.acquerir() is False

    # Une fois libéré, le 2e verrou passe et le PID est réécrit
    v1.liberer()
    assert not os.path.exists(pid_path)
    assert v2.acquerir() is True
    v2.liberer()


# ==============================================================================
# 3. GARDE-FOU DISQUE, HYGIÈNE AU DÉMARRAGE & PLAFOND GLOBAL FINAL_VODS
# ==============================================================================

def test_garde_fou_disque_et_nettoyage_temporaires(orch_isole, tmp_path):
    orch = orch_isole
    orch.DIR_REC_LOGS = str(tmp_path / "rec_logs")
    os.makedirs(orch.DIR_REC_LOGS, exist_ok=True)

    # 1. Garde-fou espace disque
    with patch("orchestrateur.obtenir_espace_disque", return_value={"chemin": "/", "libre_go": 8.5, "pct_utilise": 95.0}):
        assert orch.espace_disque_suffisant(30.0, "rattrapage") is False
        assert orch.espace_disque_suffisant(5.0, "live") is True

    # 2. Nettoyage au démarrage : supprime résidus mais préserve .mp4, .chapters.txt et fichiers en_attente_vod
    dossier_crash = os.path.join(orch.DIR_TEMP_DOWNLOADS, "rattrapage_crash")
    os.makedirs(dossier_crash, exist_ok=True)
    open(os.path.join(dossier_crash, "partiel.mp4"), "wb").close()

    q_mp4 = os.path.join(orch.DIR_QUEUE, "20261222_1000_chzzk_MN3.mp4")
    q_chap = os.path.join(orch.DIR_QUEUE, "20261222_1000_chzzk_MN3.chapters.txt")
    q_tmp = os.path.join(orch.DIR_QUEUE, "20261222_1000_chzzk_MN3.mp4.tmp.123")
    q_jpg = os.path.join(orch.DIR_QUEUE, "20261222_1000_chzzk_MN3.jpg")
    q_meta = os.path.join(orch.DIR_QUEUE, "20261222_1000_chzzk_MN3.meta.json")
    for p in (q_mp4, q_chap, q_tmp, q_jpg, q_meta):
        open(p, "wb").close()

    # Fichiers temp_records : 1 vieux orphelin (>24h) + 1 protégé dans en_attente_vod
    rec_dir = os.path.join(orch.DIR_TEMP_RECORDS, "MN3_chzzk")
    os.makedirs(rec_dir, exist_ok=True)
    rec_orphelin = os.path.join(rec_dir, "vieux.ts")
    rec_protege = os.path.join(rec_dir, "attente.ts")
    for p in (rec_orphelin, rec_protege):
        open(p, "wb").close()
        vieux_ts = time.time() - (48 * 3600)
        os.utime(p, (vieux_ts, vieux_ts))
    orch.en_attente_vod.append({"session_id": "s1", "fichier_local": rec_protege})

    # Logs d'enregistrement : 1 vieux (40j) + 1 récent
    log_vieux = os.path.join(orch.DIR_REC_LOGS, "vieux.log")
    log_recent = os.path.join(orch.DIR_REC_LOGS, "recent.log")
    open(log_vieux, "w").close()
    open(log_recent, "w").close()
    ts_40j = time.time() - (40 * 86400)
    os.utime(log_vieux, (ts_40j, ts_40j))

    orch.nettoyer_temporaires_au_demarrage()

    assert not os.path.exists(dossier_crash)
    assert os.path.exists(q_mp4)
    assert os.path.exists(q_chap)
    assert not os.path.exists(q_tmp)
    assert not os.path.exists(q_jpg)
    assert not os.path.exists(q_meta)
    assert not os.path.exists(rec_orphelin)
    assert os.path.exists(rec_protege)
    assert not os.path.exists(log_vieux)
    assert os.path.exists(log_recent)

    # 3. Espace disque exposé dans le snapshot Web UI
    snap = orch.obtenir_snapshot_statut()
    assert "espace_disque" in snap
    assert snap["espace_disque"]["total_go"] > 0


# ==============================================================================
# 4. OCR USFF (AUTO_LIVE + FFMPEG -THREADS 2)
# ==============================================================================

def test_ow2_profil_auto_live_et_ffmpeg_threads():
    dico = ow2_chapters.charger_dictionnaire_maps(ow2_chapters.FICHIER_MAPS_DEFAUT)
    noms_auto = [p["nom"] for p in ow2_chapters.obtenir_profils_roi(dico, profil_roi="auto")]
    noms_live = [p["nom"] for p in ow2_chapters.obtenir_profils_roi(dico, profil_roi="auto_live")]
    assert noms_auto == ["ban_top_right", "vs_bottom_right", "tab_top_left"]
    assert noms_live == ["ban_top_right", "vs_bottom_right"]

    cmds_capturees = []

    def fake_pipe(cmd, w, h, **kwargs):
        cmds_capturees.append(list(cmd))
        yield 10.0, None

    roi = {"x1": 0.7, "y1": 0.03, "x2": 0.99, "y2": 0.15}
    with (
        patch("ow2_chapters.detecter_option_fps_mode", return_value=["-fps_mode", "passthrough"]),
        patch("ow2_chapters._executer_pipe_ffmpeg", side_effect=fake_pipe),
    ):
        list(ow2_chapters.iterer_keyframes_roi("fake.mp4", roi, infos_video=(1920, 1080, 600.0), ffmpeg_threads=2))

    assert len(cmds_capturees) == 1
    idx_thr = cmds_capturees[0].index("-threads")
    assert cmds_capturees[0][idx_thr + 1] == "2"


# ==============================================================================
# 5. TWITCH RECOVERY : CHUNKING CLOUDFRONT, GQL NATIF & TKINTER HEADLESS
# ==============================================================================

def test_twitch_gql_natif_chunking_et_desactivation_tkinter(tmp_path):
    mgr = twitch_recovery.TwitchRecoveryManager(str(tmp_path), MagicMock(), max_workers=4)

    # 1. Résolution GQL seekPreviewsURL native (zéro tkinter)
    fake_gql_resp = MagicMock()
    fake_gql_resp.status_code = 200
    fake_gql_resp.json.return_value = {
        "data": {
            "video": {
                "seekPreviewsURL": "https://d2nvs31859zcd8.cloudfront.net/abc123_mn3_999_1700000000/storyboards/2924879273-info.json"
            }
        }
    }
    url_attendue = "https://d2nvs31859zcd8.cloudfront.net/abc123_mn3_999_1700000000/chunked/index-dvr.m3u8"

    with (
        patch("twitch_recovery.requests.post", return_value=fake_gql_resp),
        patch.object(mgr, "_tester_lot_urls", return_value=url_attendue) as mock_test,
    ):
        res = mgr.resoudre_m3u8_via_gql_twitch("https://www.twitch.tv/videos/2924879273")
    assert res == url_attendue
    assert url_attendue in mock_test.call_args[0][0]

    # 2. Chunking _tester_lot_urls : trouve dans le 1er lot et ne soumet pas les lots suivants
    urls = [f"https://cdn.example.com/u{i}.m3u8" for i in range(40)]
    appelees = []

    class FakeSession:
        def mount(self, *_a, **_k):
            pass
        def head(self, u, **_k):
            appelees.append(u)
            return SimpleNamespace(status_code=200 if u.endswith("u2.m3u8") else 404)
        def get(self, u, **_k):
            return SimpleNamespace(status_code=200, text="#EXTM3U\n#EXTINF:10.0,\n0.ts\n")
        def close(self):
            pass

    with patch("twitch_recovery.requests.Session", side_effect=FakeSession):
        trouvee = mgr._tester_lot_urls(urls, taille_lot=8)
    assert trouvee == "https://cdn.example.com/u2.m3u8"
    # Le lot 2 (>= index 16) n'a jamais été parcouru
    assert len(appelees) <= 16

    # 3. Désactivation propre si VodRecovery CLI échoue sur _tkinter absent (Linux headless)
    (tmp_path / "vod_recovery.py").write_text("", encoding="utf-8")
    fake_proc = SimpleNamespace(returncode=1, stdout="", stderr="ModuleNotFoundError: No module named '_tkinter'")
    with patch("twitch_recovery.subprocess.run", return_value=fake_proc):
        assert mgr.recuperer_m3u8_via_vodrecovery_cli("https://www.twitch.tv/videos/123") is None
    assert mgr.utiliser_cli_fallback is False
