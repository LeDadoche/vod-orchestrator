import json
import os
import sys
import threading
import time
from unittest.mock import MagicMock, patch

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import process_runner
from tests.test_orchestrateur_lot1a import orch_isole  # noqa: F401 (fixture réutilisée)


# ==============================================================================
# 1. PARSEURS DE PROGRESSION TEMPS RÉEL (YOUTUBEUPLOADER, YT-DLP, FFMPEG)
# ==============================================================================

def test_parser_progression_youtubeuploader_lignes_reelles():
    ligne_normale = (
        "Progress: 196.02 Mbit/s (23.37 MiB/s), 10811841k / 10811841k (100.0%) ETA   0s, Elapsed 7m39s"
    )
    p = process_runner.parser_progression_youtubeuploader(ligne_normale)
    assert p is not None
    assert p["mbps"] == 196.02
    assert p["mib_s"] == 23.37
    assert p["pct"] == 100.0
    assert p["eta"] == "0s"
    assert p["elapsed"] == "7m39s"
    assert p["total_mo"] == round(10811841 / 1024.0, 1)

    # Cas réel observé dans orchestrateur.log : texte playlist collé sans saut de ligne après Elapsed
    ligne_collee = (
        'Progress: 189.89 Mbit/s (22.64 MiB/s), 10859763k / 10859763k (100.0%) '
        'ETA   0s, Elapsed 7m53sVideo added to playlist "Proud VODs" (PLflR7iwoxi7o)'
    )
    p2 = process_runner.parser_progression_youtubeuploader(ligne_collee)
    assert p2 is not None
    assert p2["elapsed"] == "7m53s"
    assert process_runner.extraire_playlists_youtubeuploader(ligne_collee) == [
        ("Proud VODs", "PLflR7iwoxi7o")
    ]

    sortie_id = "Upload successful! Video ID: 1XYX7E62Ve8\nDone."
    assert process_runner.extraire_video_id_youtubeuploader(sortie_id) == "1XYX7E62Ve8"


def test_parser_progression_ytdlp_et_ffmpeg():
    p_yt = process_runner.parser_progression_ytdlp(
        "[download]  45.2% of ~ 10.45GiB at  42.10MiB/s ETA 02:18"
    )
    assert p_yt == {"pct": 45.2, "taille": "10.45GiB", "vitesse": "42.10MiB/s", "eta": "02:18"}

    p_ff = process_runner.parser_progression_ffmpeg(
        "frame= 1234 fps=400 q=-1.0 size= 1048576kB time=01:23:45.50 bitrate=1700.0kbits/s speed=24.5x"
    )
    assert p_ff is not None
    assert p_ff["size_mo"] == 1024.0
    assert p_ff["time_sec"] == 5025.5
    assert p_ff["speed"] == "24.5x"


# ==============================================================================
# 2. EXÉCUTION STREAMÉE : \r, UTF-8, RING-BUFFER, STOP_EVENT & TIMEOUTS
# ==============================================================================

def test_executer_commande_streamee_cr_utf8_et_ring_buffer():
    script = (
        "import sys\n"
        "sys.stdout.reconfigure(encoding='utf-8')\n"
        "for i in range(1, 26):\n"
        "    sys.stdout.write(f'Progress {i}% 네팔\\r')\n"
        "    sys.stdout.flush()\n"
        "print('FIN_OK')\n"
    )
    vues = []
    reg = process_runner.ProcessRegistry()
    res = process_runner.executer_commande_streamee(
        [sys.executable, "-c", script],
        on_line=vues.append,
        max_lignes_buffer=10,
        registry=reg,
        label="test-stream",
    )
    assert res.returncode == 0
    assert res.raison_arret is None
    assert len(vues) == 26
    assert "네팔" in vues[0]
    assert vues[-1] == "FIN_OK"
    # Buffer strictement borné à 10 lignes
    assert len(res.lignes) == 10
    assert res.lignes[-1] == "FIN_OK"
    # Registre bien vidé après fin
    assert reg.lister_actifs() == []


def test_executer_commande_streamee_stop_event_et_inactivite():
    # 1. Interruption par stop_event
    ev = threading.Event()
    reg = process_runner.ProcessRegistry()

    def _declencher_stop():
        time.sleep(0.4)
        ev.set()

    threading.Thread(target=_declencher_stop, daemon=True).start()
    t0 = time.monotonic()
    res = process_runner.executer_commande_streamee(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        stop_event=ev,
        registry=reg,
        label="test-stop",
    )
    assert res.raison_arret == "stop_event"
    assert res.returncode != 0
    assert (time.monotonic() - t0) < 5.0
    assert reg.lister_actifs() == []

    # 2. Timeout d'inactivité
    res_inact = process_runner.executer_commande_streamee(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        timeout_inactivite=0.7,
        label="test-inactif",
    )
    assert res_inact.raison_arret == "timeout_inactivite"
    assert res_inact.returncode != 0


# ==============================================================================
# 3. INTÉGRATION ORCHESTRATEUR LOT 1B (UPLOAD STREAMÉ, SNAPSHOT, STREAMLINK .TS)
# ==============================================================================

def test_lancer_upload_go_streame_capture_progression_et_video_id(orch_isole):
    orch = orch_isole
    vid = os.path.join(orch.DIR_QUEUE, "20261222_1030_chzzk_Proud.mp4")
    with open(vid, "wb") as f:
        f.write(b"0" * 4096)

    snapshots_pendant_upload = []

    def fake_exec(cmd, cwd=None, on_line=None, **kwargs):
        lignes = [
            "Progress: 120.50 Mbit/s (14.36 MiB/s), 512000k / 1024000k (50.0%) ETA 30s, Elapsed 30s",
            'Progress: 150.00 Mbit/s (17.88 MiB/s), 1024000k / 1024000k (100.0%) ETA 0s, Elapsed 1m0s',
            "Upload successful! Video ID: AbCdEf12345",
            'Video added to playlist "Proud VODs" (PLflR7iwoxi7o)',
        ]
        for l in lignes:
            if on_line:
                on_line(l)
            if "50.0%" in l:
                snapshots_pendant_upload.append(orch.obtenir_snapshot_statut())
        return process_runner.ResultatCommande(
            returncode=0,
            lignes=lignes,
            sortie_extrait=lignes[-1],
            raison_arret=None,
            duree_sec=60.0,
        )

    streamer_cfg = {
        "nom": "Proud",
        "nom_youtube": "T1 Proud",
        "plateforme": "chzzk",
        "visibilite_youtube": "public",
        "auto_chapters": False,
        "playlist_ids": ["PLflR7iwoxi7o"],
        "description_defaut": "Test",
    }

    with (
        patch("orchestrateur.subprocess.run"),
        patch("orchestrateur.executer_commande_streamee", side_effect=fake_exec),
    ):
        succes, type_q, err = orch.lancer_upload_go(streamer_cfg, vid, os.path.basename(vid))

    assert succes is True
    assert type_q is None
    assert err == ""

    # Pendant l'upload à 50%, le snapshot temps réel contenait les métriques live
    assert len(snapshots_pendant_upload) == 1
    up_live = snapshots_pendant_upload[0]["upload_actif"]
    assert up_live is not None
    assert up_live["phase"] == "upload"
    assert up_live["upload_pct"] == 50.0
    assert up_live["upload_mbps"] == 120.5
    assert up_live["upload_eta"] == "30s"

    # Après l'upload, upload_actif est nettoyé et video_id est historisé + sérialisable JSON
    snap_fin = orch.obtenir_snapshot_statut()
    assert snap_fin["upload_actif"] is None
    assert len(snap_fin["derniers_uploads"]) == 1
    assert snap_fin["derniers_uploads"][0]["video_id"] == "AbCdEf12345"
    assert snap_fin["derniers_uploads"][0]["url_youtube"] == "https://youtu.be/AbCdEf12345"
    assert snap_fin["quota_youtube"]["unites_estimees"] == 50  # playlist seule : l'envoi a son propre compteur (pas de miniature créée par mock)
    assert snap_fin["quota_youtube"]["uploads_jour"] == 1
    assert json.dumps(snap_fin)


def test_demarrer_enregistrement_live_streamlink_ts_puis_bascule_ytdlp(orch_isole):
    orch = orch_isole
    streamer = {"nom": "MN3", "plateforme": "chzzk", "id_ou_url": "d73b2c4629f5bfd8e31fb9a04fec16cf"}

    appels_cmd = []

    def fake_lancer(cmd, chemin_log):
        appels_cmd.append(list(cmd))
        p = MagicMock()
        p.pid = 1000 + len(appels_cmd)
        # 1er appel (streamlink) échoue immédiatement -> bascule sur yt-dlp
        p.poll.return_value = 1 if len(appels_cmd) == 1 else None
        return p

    with patch("orchestrateur.lancer_processus_enregistrement", side_effect=fake_lancer):
        orch.demarrer_enregistrement_live("MN3_chzzk", streamer)

    assert len(appels_cmd) == 2
    # 1er appel : streamlink avec --hls-live-restart et sortie .ts
    assert appels_cmd[0][0] == "streamlink"
    assert "--hls-live-restart" in appels_cmd[0]
    assert appels_cmd[0][-1].endswith(".ts")
    # 2e appel (secours) : yt-dlp avec --no-live-from-start
    assert appels_cmd[1][0] == "yt-dlp"
    assert "--no-live-from-start" in appels_cmd[1]
    assert "--live-from-start" not in appels_cmd[1]

    assert "MN3_chzzk" in orch.enregistrements_en_cours
    assert orch.enregistrements_en_cours["MN3_chzzk"]["meta"]["outil"] == "yt-dlp"
    assert "MN3_chzzk" not in orch.enregistrements_en_demarrage
