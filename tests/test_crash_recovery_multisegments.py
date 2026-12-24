import os
import sys
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from tests.test_orchestrateur_lot1a import orch_isole  # noqa: F401,E402


def _session(cle="twitch_x", **kw):
    base = {
        "session_id": f"s_{cle}",
        "cle_unique": cle,
        "nom": "X",
        "plateforme": "twitch",
        "id_chaine": "x",
        "prefixe_date": "2026-01-01_10-00",
        "debut_timestamp": 1000.0,
        "heure_fin": time.time(),
        "fichier_local": "a.ts",
        "twitch_broadcast_id": "",
        "twitch_started_timestamp": 0.0,
    }
    base.update(kw)
    return base


# 1. Blocage waiting room --------------------------------------------------

def test_waiting_room_bloquee_pendant_grace_et_live_actif(orch_isole):
    orch = orch_isole
    now = time.time()
    s = _session(recovery_grace_until=now + 100)
    assert orch.session_bloquee_waiting_room(s, now) is True

    s2 = _session()
    assert orch.session_bloquee_waiting_room(s2, now) is False

    orch.enregistrements_en_cours["twitch_x"] = {"processus": MagicMock(), "meta": {}}
    try:
        assert orch.session_bloquee_waiting_room(s2, now) is True
    finally:
        orch.enregistrements_en_cours.pop("twitch_x", None)
    assert orch.session_bloquee_waiting_room(_session(recovery_grace_until=now - 1), now) is False


def test_retrocompat_fichier_local(orch_isole):
    orch = orch_isole
    assert orch.liste_fichiers_session({"fichier_local": "a.ts"}) == ["a.ts"]
    assert orch.liste_fichiers_session({"fichiers_locaux": ["a.ts", "b.ts"], "fichier_local": "b.ts"}) == ["a.ts", "b.ts"]


# 2. Rattachement ----------------------------------------------------------

def test_rattachement_par_broadcast_id_et_par_ecart(orch_isole):
    orch = orch_isole
    now = time.time()
    orch.en_attente_vod.clear()
    rec = _session(crash_recovered=True, twitch_broadcast_id="B1", heure_fin=now)
    orch.en_attente_vod.append(rec)
    assert orch.rattacher_session_crash_recuperee("twitch_x", "B2", now) is None
    assert orch.rattacher_session_crash_recuperee("autre", "B1", now) is None
    assert orch.rattacher_session_crash_recuperee("twitch_x", "B1", now + 99999) is rec
    assert orch.en_attente_vod == []

    rec2 = _session(crash_recovered=True, heure_fin=now)
    orch.en_attente_vod.append(rec2)
    assert orch.rattacher_session_crash_recuperee("twitch_x", "", now + 31 * 60) is None
    assert orch.rattacher_session_crash_recuperee("twitch_x", "", now + 10 * 60) is rec2
    orch.en_attente_vod.clear()


def test_demarrage_rattache_segment_recupere(orch_isole, monkeypatch):
    orch = orch_isole
    now = time.time()
    orch.en_attente_vod.clear()
    orch.en_attente_vod.append(_session(
        crash_recovered=True, fichier_local="old.ts", fichiers_locaux=["old.ts"], debut_timestamp=555.0, heure_fin=now,
    ))
    monkeypatch.setattr(orch, "espace_disque_suffisant", lambda *a, **k: True)
    monkeypatch.setattr(orch, "sauvegarder_etat", lambda: None)
    monkeypatch.setattr(orch, "lancer_processus_enregistrement", lambda *a, **k: MagicMock(poll=lambda: None, pid=1))
    monkeypatch.setattr(orch.stop_event, "wait", lambda timeout=None: False)
    monkeypatch.setattr(orch.time, "monotonic", iter([0.0, 0.0, 99.0, 99.0, 99.0]).__next__)
    orch.discord_notifier = MagicMock()
    orch.enregistrements_en_cours.pop("twitch_x", None)

    orch.demarrer_enregistrement_live("twitch_x", {"nom": "X", "plateforme": "twitch", "id_ou_url": "x"}, {})

    try:
        meta = orch.enregistrements_en_cours["twitch_x"]["meta"]
        assert orch.en_attente_vod == []
        assert meta["debut_timestamp"] == 555.0
        assert meta["fichiers_locaux_prefixe"] == ["old.ts"]
        assert orch.fichiers_segments_meta(meta) == ["old.ts", meta["fichier_actif"]]
    finally:
        orch.enregistrements_en_cours.pop("twitch_x", None)


# 3/4. Decision finale -----------------------------------------------------

def _prepare_worker(orch, monkeypatch, tmp_path, vod_ok):
    s1, s2 = tmp_path / "a.ts", tmp_path / "b.ts"
    s1.write_bytes(b"a" * 4096)
    s2.write_bytes(b"b" * 8192)
    session = _session(fichier_local=str(s2), fichiers_locaux=[str(s1), str(s2)])
    orch.en_attente_vod.clear()
    orch.en_attente_vod.append(session)
    orch.DIR_QUEUE = str(tmp_path / "queue")
    orch.DIR_TEMP_DOWNLOADS = str(tmp_path / "dl")
    os.makedirs(orch.DIR_QUEUE, exist_ok=True)
    monkeypatch.setattr(orch, "sauvegarder_etat", lambda: None)
    monkeypatch.setattr(orch, "charger_streamers", lambda: {})
    monkeypatch.setattr(orch, "lire_historique", lambda: [])
    monkeypatch.setattr(orch, "obtenir_duree_locale", lambda p: 100.0)
    monkeypatch.setattr(orch, "enregistrer_entree_vod_catalog", lambda *a, **k: None)
    monkeypatch.setattr(orch, "ajouter_historique_multiple", lambda *a, **k: None)
    orch.discord_notifier = MagicMock()
    if vod_ok:
        vod = {"id": "v1", "url": "u", "title": "t", "alt_ids": []}
        monkeypatch.setattr(orch, "lister_vods_en_ligne", lambda *a, **k: [vod])
        monkeypatch.setattr(orch, "vod_deja_dans_historique", lambda *a, **k: False)
        monkeypatch.setattr(orch, "vod_correspond_a_session", lambda *a, **k: True)

        def fake_dl(ptf, url, dossier, **k):
            os.makedirs(dossier, exist_ok=True)
            p = os.path.join(dossier, "vod.mp4")
            with open(p, "wb") as f:
                f.write(b"v" * 4096)
            return p

        monkeypatch.setattr(orch, "telecharger_vod_isolee", fake_dl)
    else:
        monkeypatch.setattr(orch, "lister_vods_en_ligne", lambda *a, **k: [])
    return session, s1, s2


def test_clean_vod_ok_supprime_tous_les_segments(orch_isole, monkeypatch, tmp_path):
    orch = orch_isole
    session, s1, s2 = _prepare_worker(orch, monkeypatch, tmp_path, vod_ok=True)
    orch.sessions_en_traitement.add(session["session_id"])
    orch.worker_traitement_post_live(session)
    assert not s1.exists() and not s2.exists()
    assert len(os.listdir(orch.DIR_QUEUE)) == 1
    assert orch.en_attente_vod == []


def test_clean_vod_ko_fusion_ffmpeg_concat(orch_isole, monkeypatch, tmp_path):
    orch = orch_isole
    session, s1, s2 = _prepare_worker(orch, monkeypatch, tmp_path, vod_ok=False)
    appels = []

    def fake_run(cmd, **k):
        appels.append(cmd)
        liste = cmd[cmd.index("-i") + 1]
        contenu = open(liste, encoding="utf-8").read()
        assert contenu.count("file '") == 2 and "\\" not in contenu
        with open(cmd[-1], "wb") as f:
            f.write(b"m" * 4096)
        return SimpleNamespace(returncode=0, raison_arret=None, sortie_extrait="")

    monkeypatch.setattr(orch, "executer_commande_streamee", fake_run)
    orch.sessions_en_traitement.add(session["session_id"])
    orch.worker_traitement_post_live(session)

    cmd = appels[0]
    assert cmd[cmd.index("-f") + 1] == "concat"
    assert "-safe" in cmd and "0" in cmd and "-c" in cmd and "copy" in cmd
    assert cmd[cmd.index("-fflags") + 1] == "+genpts"
    assert not s1.exists() and not s2.exists()
    assert len(os.listdir(orch.DIR_QUEUE)) == 1
    assert not [f for f in os.listdir(orch.DIR_TEMP_DOWNLOADS) if f.startswith("concat_")]


def test_clean_vod_ko_fusion_echoue_fallback_sans_perte(orch_isole, monkeypatch, tmp_path):
    orch = orch_isole
    session, s1, s2 = _prepare_worker(orch, monkeypatch, tmp_path, vod_ok=False)
    appels = []

    def fake_run(cmd, **k):
        appels.append(cmd)
        if "concat" in cmd:
            return SimpleNamespace(returncode=1, raison_arret=None, sortie_extrait="codec mismatch")
        with open(cmd[-1], "wb") as f:
            f.write(b"m" * 4096)
        return SimpleNamespace(returncode=0, raison_arret=None, sortie_extrait="")

    monkeypatch.setattr(orch, "executer_commande_streamee", fake_run)
    orch.sessions_en_traitement.add(session["session_id"])
    orch.worker_traitement_post_live(session)

    assert len(appels) == 2  # concat KO puis remux du segment principal
    assert s1.exists()        # segment non principal conserve
    assert not s2.exists()    # principal (le plus gros) envoye
    assert len(os.listdir(orch.DIR_QUEUE)) == 1


def test_liste_concat_portable_apostrophes(orch_isole, tmp_path):
    orch = orch_isole
    liste = tmp_path / "list.txt"
    orch.generer_liste_concat_ffmpeg([str(tmp_path / "it's.ts")], str(liste))
    ligne = liste.read_text(encoding="utf-8").strip()
    assert ligne.startswith("file '") and "'\\''" in ligne and "\\" not in ligne.replace("'\\''", "")
