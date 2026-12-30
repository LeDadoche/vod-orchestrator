"""Une vidéo qui a déjà un ID YouTube n'est jamais renvoyée. Aucun appel réseau : youtubeuploader est simulé."""

import json
import os
import sys
import time
from unittest.mock import MagicMock

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import process_runner
from tests.test_orchestrateur_lot1a import orch_isole  # noqa: F401

FICHIER = "20261222_1030_chzzk_Proud.mp4"
ID = "AbCdEf12345"
LIGNE_ID = f"Upload successful! Video ID: {ID}"
ERR_MINIATURE = "error making YouTube API call: googleapi: Error 403: thumbnail forbidden"
ERR_PLAYLIST = "error adding video to playlist: googleapi: Error 404: playlistNotFound"
CFG = {
    "nom": "Proud", "nom_youtube": "T1 Proud", "plateforme": "chzzk", "id_ou_url": "x",
    "visibilite_youtube": "public", "auto_chapters": False, "auto_upload": True,
    "playlist_ids": ["PLflR7iwoxi7o"], "description_defaut": "Test",
}


@pytest.fixture
def orch(orch_isole, tmp_path, monkeypatch):
    o = orch_isole
    monkeypatch.setattr(o, "FICHIER_VOD_CATALOG", str(tmp_path / "vod_catalog.json"))
    o._cache_vod_catalog.clear()
    o.derniers_uploads.clear()
    arret = o.stop_event
    arret.clear()
    o.pause_uploads_event.clear()
    o.discord_notifier = MagicMock()
    monkeypatch.setattr(o.subprocess, "run", lambda *a, **k: None)  # miniature ffmpeg
    monkeypatch.setattr(o, "charger_streamers", lambda: {"Proud_chzzk": CFG})
    yield o
    arret.clear()
    o.pause_uploads_event.clear()
    o._cache_vod_catalog.clear()
    o.derniers_uploads.clear()


def _video(orch, nom=FICHIER, octets=4096):
    chemin = os.path.join(orch.DIR_QUEUE, nom)
    with open(chemin, "wb") as f:
        f.write(b"0" * octets)
    return chemin


def _uploader(orch, monkeypatch, scenarios):
    """Chaque appel consomme un scénario (lignes, code, raison_arret, action) ; retourne la liste des envois."""
    envois = []

    def fake(cmd, on_line=None, **kwargs):
        lignes, code, raison, action = scenarios[min(len(envois), len(scenarios) - 1)]
        envois.append(os.path.basename(cmd[cmd.index("-filename") + 1]))
        for ligne in lignes:
            on_line(ligne)
        if action:
            action()
        return process_runner.ResultatCommande(
            returncode=code, lignes=list(lignes), sortie_extrait=lignes[-1] if lignes else "",
            raison_arret=raison, duree_sec=1.0,
        )

    monkeypatch.setattr(orch, "executer_commande_streamee", fake)
    return envois


def _tours_de_file(orch, monkeypatch, nb):
    """Exécute `nb` tours du vrai worker de file, sans attente ; les retries sont immédiatement échus."""
    tours = {"n": 0}

    class Stop:
        def is_set(self):
            return tours["n"] >= nb

        def wait(self, timeout=None):
            tours["n"] += 1
            for m in orch.failed_retries.values():
                m["prochain_essai"] = 0.0

    monkeypatch.setattr(orch, "stop_event", Stop())
    orch.thread_gestion_queue()


# --- Erreur après l'attribution de l'ID ---------------------------------------------------------

@pytest.mark.parametrize("erreur", [ERR_MINIATURE, ERR_PLAYLIST])
def test_erreur_apres_id_un_seul_envoi_sur_plusieurs_tours(orch, monkeypatch, erreur):
    _video(orch)
    envois = _uploader(orch, monkeypatch, [([LIGNE_ID, erreur], 1, None, None)])

    _tours_de_file(orch, monkeypatch, 4)

    assert envois == [FICHIER]
    assert os.listdir(orch.DIR_QUEUE) == [] and os.listdir(orch.DIR_FAILED) == []
    assert os.listdir(os.path.join(orch.DIR_FINAL, "Proud_chzzk")) == [FICHIER]
    assert orch.lire_vod_catalog()[FICHIER]["video_id"] == ID
    assert orch.derniers_uploads[-1]["video_id"] == ID
    assert orch.derniers_uploads[-1]["playlists"] == []
    assert "check thumbnail" in orch.discord_notifier.notifier_upload_reussi.call_args.kwargs["titre"]


@pytest.mark.parametrize("raison", ["stop_event", "timeout_inactivite"])
def test_pause_ou_timeout_apres_id_ne_garde_pas_en_file(orch, monkeypatch, raison):
    chemin = _video(orch)
    _uploader(orch, monkeypatch, [([LIGNE_ID], -1, raison, orch.pause_uploads_event.set)])
    assert orch.lancer_upload_go(CFG, chemin, FICHIER) == (True, None, "")


def test_exception_apres_id_reste_un_succes(orch, monkeypatch):
    chemin = _video(orch)
    _uploader(orch, monkeypatch, [([LIGNE_ID], 0, None, None)])
    orch.discord_notifier.notifier_upload_reussi.side_effect = RuntimeError("boum")
    assert orch.lancer_upload_go(CFG, chemin, FICHIER)[0] is True


def test_id_memorise_avant_la_fin_du_processus_puis_redemarrage(orch, monkeypatch):
    """Coupure brutale pendant la miniature : au redémarrage, seul vod_catalog.json subsiste."""
    chemin = _video(orch)

    def coupure():
        raise KeyboardInterrupt

    envois = _uploader(orch, monkeypatch, [([LIGNE_ID], 1, None, coupure), ([LIGNE_ID], 0, None, None)])
    with pytest.raises(KeyboardInterrupt):
        orch.lancer_upload_go(CFG, chemin, FICHIER)
    orch._cache_vod_catalog.clear()
    orch.derniers_uploads.clear()

    assert orch.lancer_upload_go(CFG, chemin, FICHIER)[0] is True
    assert len(envois) == 1


def test_deplacement_final_bloque_ne_provoque_pas_de_renvoi(orch, monkeypatch):
    """Windows : fichier verrouillé au moment du déplacement vers final_vods."""
    _video(orch)
    envois = _uploader(orch, monkeypatch, [([LIGNE_ID], 0, None, None)])
    vrai_move, appels = orch.shutil.move, []

    def move(src, dst):
        appels.append(src)
        if len(appels) == 1:
            raise PermissionError("verrouillé")
        return vrai_move(src, dst)

    monkeypatch.setattr(orch.shutil, "move", move)
    _tours_de_file(orch, monkeypatch, 3)
    assert envois == [FICHIER]
    assert os.listdir(orch.DIR_QUEUE) == []


# --- Ce qui doit continuer d'être envoyé --------------------------------------------------------

def test_erreur_avant_id_est_bien_reessayee(orch, monkeypatch):
    _video(orch)
    envois = _uploader(orch, monkeypatch, [(["connection reset"], 1, None, None), ([LIGNE_ID], 0, None, None)])
    _tours_de_file(orch, monkeypatch, 3)
    assert envois == [FICHIER, FICHIER]
    assert orch.lire_vod_catalog()[FICHIER]["video_id"] == ID


@pytest.mark.parametrize("cas", ["supprimee", "entree_retiree", "autre_contenu"])
def test_renvoi_volontaire_reste_possible(orch, monkeypatch, cas):
    chemin = _video(orch)
    envois = _uploader(orch, monkeypatch, [([LIGNE_ID], 0, None, None)])
    orch.lancer_upload_go(CFG, chemin, FICHIER)
    if cas == "supprimee":
        orch.marquer_statuts_youtube_catalog([], [ID])
    elif cas == "entree_retiree":
        orch.supprimer_entree_catalog_upload(fichier=FICHIER, video_id=ID)
    else:
        _video(orch, octets=9999)
    orch.lancer_upload_go(CFG, chemin, FICHIER)
    assert len(envois) == 2


def test_vraie_commande_simulee_code_1_apres_id(orch, tmp_path, monkeypatch):
    """Passe par le vrai executer_commande_streamee avec un faux programme youtubeuploader."""
    chemin = _video(orch)
    journal = tmp_path / "appels.txt"
    faux = tmp_path / "faux_uploader.py"
    faux.write_text(
        f"import sys\nopen({str(journal)!r}, 'a').write('x')\n"
        f"print({LIGNE_ID!r}, flush=True)\nprint({ERR_PLAYLIST!r}, file=sys.stderr)\nsys.exit(1)\n",
        encoding="utf-8",
    )
    reel = orch.executer_commande_streamee
    monkeypatch.setattr(orch, "executer_commande_streamee", lambda cmd, **k: reel([sys.executable, str(faux)], **k))
    for _ in range(2):
        assert orch.lancer_upload_go(CFG, chemin, FICHIER)[0] is True
    assert journal.read_text() == "x"


# --- Live coupé puis repris (23 et 25 décembre) -------------------------------------------------

def _session(sid, debut, fin, live_id="L1"):
    return {
        "session_id": sid, "cle_unique": "Proud_chzzk", "nom": "Proud", "plateforme": "chzzk", "id_chaine": "x",
        "prefixe_date": "20261223_1729", "debut_timestamp": debut, "heure_fin": fin, "start_ts": debut, "end_ts": fin,
        "live_id": live_id, "fichier_local": "absent.ts", "fichiers_locaux": [],
    }


def test_premier_morceau_attend_la_suite_du_meme_live(orch):
    now = time.time()
    a = _session("a", now - 20000, now - 12000)
    b = _session("b", now - 11900, now - 60)
    orch.en_attente_vod.extend([a, b])
    assert orch.session_prete_pour_post_live(a) is False
    orch.en_attente_vod.remove(b)
    assert orch.session_prete_pour_post_live(a) is True


def test_twitch_meme_heure_de_debut_un_seul_attend(orch):
    now = time.time()
    a, b = _session("a", now - 20000, now - 12000), _session("b", now - 20000, now - 7000)
    orch.en_attente_vod.extend([a, b])
    assert orch.session_prete_pour_post_live(a) is False
    assert orch.session_prete_pour_post_live(b) is True


@pytest.mark.parametrize("live_b,ecart,attend", [("L2", 100, False), ("", 100, True), ("", 7200, False)])
def test_lives_distincts_ne_se_bloquent_pas(orch, live_b, ecart, attend):
    now = time.time()
    a = _session("a", now - 30000, now - 20000)
    b = _session("b", now - 20000 + ecart, now - 60, live_id=live_b)
    orch.en_attente_vod.extend([a, b])
    assert orch.session_prete_pour_post_live(a) is (not attend)


def _recording(orch, nom, debut, fin, video_id=ID):
    orch.enregistrer_entree_vod_catalog(
        nom, cle_unique="Proud_chzzk", plateforme="chzzk", start_ts=debut, end_ts=fin, type_capture="recording"
    )
    if video_id:
        orch.marquer_upload_vod_catalog(nom, video_id=video_id)


def _lancer_un_rattrapage(orch, monkeypatch, vod):
    telecharges, etat = [], {"fini": False}

    class Stop:
        def is_set(self):
            return etat["fini"]

    def dl(cle, streamer, v, hist_set=None):
        telecharges.append(v["id"])
        return True

    vrai_info = orch.logger.info

    def info(msg, *a, **k):
        if "Cycle finished" in str(msg):
            etat["fini"] = True
        vrai_info(msg, *a, **k)

    monkeypatch.setattr(orch, "FICHIER_HISTORIQUE", orch.FICHIER_HISTORIQUE + ".vide")
    monkeypatch.setattr(orch, "stop_event", Stop())
    monkeypatch.setattr(orch.logger, "info", info)
    monkeypatch.setattr(orch, "lister_vods_en_ligne", lambda *a, **k: [vod])
    monkeypatch.setattr(orch, "espace_disque_suffisant", lambda *a, **k: True)
    monkeypatch.setattr(orch, "obtenir_ids_ignores_set", lambda *a, **k: set())
    monkeypatch.setattr(orch, "_telecharger_et_enfiler_vod_rattrapage", dl)
    orch.thread_rattrapage_continu()
    return telecharges


@pytest.mark.parametrize("fin_b,attendu", [(1_798_010_000, []), (1_798_004_000, ["99"])])
def test_rattrapage_ignore_vod_deja_envoyee_en_secours(orch, monkeypatch, fin_b, attendu):
    """VOD officielle publiée après l'envoi des secours : ignorée s'ils couvrent tout, prise sinon."""
    t0 = 1_798_000_000
    _recording(orch, "20261223_1729_chzzk_Proud.mp4", t0, t0 + 3000)
    _recording(orch, "20261223_1914_chzzk_Proud.mp4", t0 + 3100, fin_b, video_id="ZyXwVu98765")
    vod = {"id": "99", "alt_ids": [], "source": "chzzk", "ts_type": "publish",
           "timestamp": t0 + 10_000, "duration": 10_000.0}
    assert _lancer_un_rattrapage(orch, monkeypatch, vod) == attendu


def test_25_decembre_second_morceau_annule_par_la_protection_existante(orch):
    """Horaires réels du journal : VOD MN3 de 2:55:21 publiée vers 16:00, second morceau 14:44:38 -> 16:00:07."""
    fin = 1_798_210_807.0
    orch.enregistrer_entree_vod_catalog(
        "20261225_2103_chzzk_MN3.mp4", cle_unique="MN3_chzzk", plateforme="chzzk", vod_ids=["16850542"],
        start_ts=fin - 10_521, end_ts=fin, type_capture="vod_propre",
    )
    b = _session("b", fin - 4529, fin, live_id="")
    b["cle_unique"] = "MN3_chzzk"
    assert orch.trouver_clean_vod_couvrant_recording(b)["vod_id"] == "16850542"
