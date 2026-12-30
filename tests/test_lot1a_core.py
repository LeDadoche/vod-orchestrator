import json
import os
import sys
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import vod_common
import ow2_chapters
import retro_chapitres
import twitch_recovery


# ==============================================================================
# 1. TESTS VOD_COMMON : PERSISTANCE ATOMIQUE, .BAK & VALIDATION SÉCURITÉ
# ==============================================================================

def test_ecrire_et_lire_json_atomique_avec_backup(tmp_path):
    cible = str(tmp_path / "historique_vods.json")

    vod_common.ecrire_json_atomique(cible, ["id_1", "id_2"], garder_backup=True)
    assert os.path.isfile(cible)
    assert not os.path.exists(f"{cible}.bak")

    # 2e écriture -> crée le .bak avec l'ancienne version
    vod_common.ecrire_json_atomique(cible, ["id_1", "id_2", "id_3"], garder_backup=True)
    assert os.path.isfile(f"{cible}.bak")
    # Aucun fichier .tmp résiduel
    assert not [f for f in os.listdir(tmp_path) if f.endswith(".tmp")]

    data, depuis_bak = vod_common.lire_json_avec_secours(cible, type_attendu=list)
    assert data == ["id_1", "id_2", "id_3"]
    assert depuis_bak is False

    # Corruption du fichier principal -> bascule automatique sur .bak
    with open(cible, "w", encoding="utf-8") as f:
        f.write("{corrompu")

    data_rec, depuis_bak = vod_common.lire_json_avec_secours(cible, type_attendu=list)
    assert data_rec == ["id_1", "id_2"]
    assert depuis_bak is True


def test_lire_json_corrompu_sans_backup_leve_erreur(tmp_path):
    cible = str(tmp_path / "historique_vods.json")
    with open(cible, "w", encoding="utf-8") as f:
        f.write("[invalide")

    with pytest.raises(vod_common.LectureJsonErreur):
        vod_common.lire_json_avec_secours(cible, autoriser_backup=True, type_attendu=list)


def test_validations_securite_entrees():
    assert vod_common.valider_identifiant_numerique("322965111003") == "322965111003"
    assert vod_common.valider_identifiant_numerique("../../evil") is None
    assert vod_common.valider_identifiant_numerique("123;rm -rf") is None

    assert vod_common.valider_video_id_youtube("dQw4w9WgXcQ") == "dQw4w9WgXcQ"
    assert vod_common.valider_video_id_youtube("../../passwd") is None
    assert vod_common.valider_video_id_youtube("trop_court") is None

    seg = vod_common.sanitiser_segment_chemin("../../dir/evil:name*?")
    assert ".." not in seg and "/" not in seg and "\\" not in seg and ":" not in seg
    assert vod_common.sanitiser_segment_chemin("Asking_ow") == "Asking_ow"

    assert vod_common.valider_url_http("https://d1m7jfoe9zdc1j.cloudfront.net/a/0.ts", https_uniquement=True)
    assert not vod_common.valider_url_http("http://example.com/a.ts", https_uniquement=True)
    assert not vod_common.valider_url_http("file:///etc/passwd", https_uniquement=True)


def test_extraire_extrait_logs_nettoie_retours_chariot():
    brut = "Progress: 50%\rProgress: 100%\rVideo ID: abc12345678\nVideo added to playlist"
    extrait = vod_common.extraire_extrait_logs(brut, max_lignes=2)
    assert extrait == "Video ID: abc12345678 | Video added to playlist"


def test_deviner_config_chapitres_depuis_streamers_json():
    chemin_streamers = os.path.join(ROOT_DIR, "streamers.json")
    assert vod_common.deviner_config_chapitres_depuis_titre("Kermit_ow - 21 12 2026 - VOD from Twitch", chemin_streamers) == ("fr_en", "en")
    assert vod_common.deviner_config_chapitres_depuis_titre("Asking - 15 12 2026 - VOD from Twitch", chemin_streamers) == ("fr_en", "en")
    assert vod_common.deviner_config_chapitres_depuis_titre("T1 Proud - 21 12 2026 - VOD from CHZZK", chemin_streamers) == ("ko", "ko_en")
    assert vod_common.deviner_config_chapitres_depuis_titre("엠엔쓰리 (MN3) - 21 12 2026 - VOD from CHZZK", chemin_streamers) == ("ko", "ko_en")


# ==============================================================================
# 2. TESTS QUOTA YOUTUBE & RESET MINUIT AMERICA/LOS_ANGELES
# ==============================================================================

def test_timezone_pacifique_hiver_et_ete():
    # Janvier -> PST (UTC-8)
    dt_hiver = datetime(2026, 1, 15, 18, 0, tzinfo=timezone.utc)
    tz_h = vod_common.obtenir_tz_pacifique(dt_hiver)
    assert dt_hiver.astimezone(tz_h).utcoffset().total_seconds() == -8 * 3600

    # Juillet -> PDT (UTC-7)
    dt_ete = datetime(2026, 7, 15, 18, 0, tzinfo=timezone.utc)
    tz_e = vod_common.obtenir_tz_pacifique(dt_ete)
    assert dt_ete.astimezone(tz_e).utcoffset().total_seconds() == -7 * 3600


def test_youtube_quota_tracker_conso_et_circuit_breaker(tmp_path):
    fichier_quota = str(tmp_path / "quota_usage.json")
    tracker = vod_common.YouTubeQuotaTracker(fichier_quota, limite_journaliere=10000)

    # 22 déc 2026 15:00 UTC = 07:00 PST (reset à 23 déc 08:00 UTC = 00:00 PST)
    t_matin = datetime(2026, 12, 22, 15, 0, tzinfo=timezone.utc).timestamp()

    tracker.enregistrer_upload_orchestrateur(nb_playlists=2, avec_miniature=True, maintenant=t_matin)
    tracker.enregistrer_consommation("retro_chapitres", "videos.update", 50, maintenant=t_matin)

    resume = tracker.obtenir_resume(maintenant=t_matin)
    assert resume["jour_pt"] == "2026-12-22"
    # L'envoi compte dans son propre compteur, seuls miniature + playlists + update coûtent des unités
    assert resume["unites_estimees"] == 50 + 100 + 50
    assert resume["par_source"] == {"orchestrateur": 150, "retro_chapitres": 50}
    assert resume["uploads_jour"] == 1
    assert resume["limite_uploads_jour"] == 100
    assert resume["uploads_complets_restants"] == 98  # limité par les unités : 9 800 // 100
    assert resume["bloque"] is False

    # Déclenchement quotaExceeded -> bloque jusqu'au lendemain 00:02 PST (08:02 UTC)
    jusqua = tracker.signaler_quota_depasse("orchestrateur", type_erreur="quota", raison="quotaExceeded", maintenant=t_matin)
    attendu_reset = datetime(2026, 12, 23, 8, 2, tzinfo=timezone.utc).timestamp()
    assert abs(jusqua - attendu_reset) < 2.0

    bloque, _, _ = tracker.est_bloque(maintenant=t_matin + 3600)
    assert bloque is True
    resume_bloque = tracker.obtenir_resume(maintenant=t_matin + 3600)
    assert resume_bloque["uploads_complets_restants"] == 0
    assert resume_bloque["unites_estimees"] == 200  # compteur non faussé par le blocage

    # Après minuit PST (+3 min) -> reset automatique des compteurs et levée du blocage
    t_lendemain = datetime(2026, 12, 23, 8, 5, tzinfo=timezone.utc).timestamp()
    bloque_apres, _, _ = tracker.est_bloque(maintenant=t_lendemain)
    assert bloque_apres is False
    resume_lendemain = tracker.obtenir_resume(maintenant=t_lendemain)
    assert resume_lendemain["jour_pt"] == "2026-12-23"
    assert resume_lendemain["unites_estimees"] == 0
    assert resume_lendemain["uploads_jour"] == 0


def test_youtube_quota_limite_cent_envois(tmp_path):
    tracker = vod_common.YouTubeQuotaTracker(str(tmp_path / "quota_usage.json"))
    t = datetime(2026, 12, 22, 15, 0, tzinfo=timezone.utc).timestamp()
    for _ in range(100):
        tracker.enregistrer_upload_orchestrateur(nb_playlists=0, avec_miniature=False, maintenant=t)
    resume = tracker.obtenir_resume(maintenant=t)
    assert resume["unites_estimees"] == 0
    assert resume["pourcentage_uploads"] == 100.0
    assert resume["uploads_complets_restants"] == 0


def test_detecter_type_erreur_quota():
    assert vod_common.detecter_type_erreur_quota_youtube("googleapi: Error 403: quotaExceeded") == "quota"
    assert vod_common.detecter_type_erreur_quota_youtube("uploadLimitExceeded: exceeded the number of videos") == "upload_limit"
    assert vod_common.detecter_type_erreur_quota_youtube("connection reset by peer") is None


# ==============================================================================
# 3. TESTS OW2_CHAPTERS : DESCRIPTIONS, JAMO, SCOREBOARD & MACHINE À ÉTATS
# ==============================================================================

def test_description_extraction_remplacement_et_plafond_5000():
    desc_orig = "Mon intro\n\nChapters:\n0:00 Queue\n10:00 Nepal\n25:00 Ilios"
    base, entrees = ow2_chapters.extraire_bloc_chapitres_fin(desc_orig)
    assert base == "Mon intro"
    assert entrees == [(0, "Queue"), (600, "Nepal"), (1500, "Ilios")]

    # Rejet si timestamps non croissants
    desc_non_monotone = "Notes:\n0:00 Debut\n20:00 Milieu\n10:00 Erreur"
    _, entrees_bad = ow2_chapters.extraire_bloc_chapitres_fin(desc_non_monotone)
    assert entrees_bad == []

    # Plafond strict 5 000 caractères (YouTube Data API v3)
    longue_desc = "A" * 4980
    bloc = "0:00 Queue\n5:00 네팔 (Nepal)\n20:00 일리오스 (Ilios)"
    nouvelle, remplace = ow2_chapters.mettre_a_jour_description_chapitres(longue_desc, bloc, max_len=5000)
    assert remplace is False
    assert len(nouvelle) <= 5000
    assert nouvelle.endswith(bloc)


def test_matching_jamo_et_exclusion_scoreboard_ban_top_right():
    dico = ow2_chapters.charger_dictionnaire_maps(ow2_chapters.FICHIER_MAPS_DEFAUT)

    # Hangul Jamo sur >= 3 chars corrige les confusions d'un trait
    assert ow2_chapters.score_similarite("파라미주", "파라이수") >= 75.0

    # ban_top_right : doit rejeter le scoreboard TAB ouvert en cours de match
    det_ban = ow2_chapters.DetecteurMapOW2(dico, lang="ko", type_tags="modes")
    match_tab = det_ban.identifier_map([("호위 - 경쟁전 | 감시 기지: 지브롤터", 0.95), ("시간: 8:12", 0.92)])
    assert match_tab is None

    # ban_top_right : accepte le vrai badge de ban (map + mode)
    match_ok = det_ban.identifier_map([("왕의 길 [겨울]", 0.95), ("혼합", 0.92)])
    assert match_ok is not None
    assert match_ok["map_id"] == "kings_row"
    assert match_ok["mode_confirme"] is True

    # tab_top_left : extrait chrono + map depuis le bandeau TAB
    det_tab = ow2_chapters.DetecteurMapOW2(dico, lang="ko", type_tags="scoreboard")
    match_sb = det_tab.identifier_map([("밀기 - 경쟁전 | 콜로세오", 0.95), ("시간: 3:20", 0.90)])
    assert match_sb is not None
    assert match_sb["map_id"] == "colosseo"
    assert match_sb["temps_ecoule_sec"] == 200.0


def test_machine_etats_chapitres_recalage_fusion_et_leavers():
    params = {
        "confirmations_min": 1,
        "score_confirmation_immediate": 92,
        "fusionner_meme_map_consecutive": True,
        "duree_min_partie_valide_sec": 270,
        "mode_partie_annulee": "tag",
        "marge_fin_vod_sec": 75,
    }
    m = ow2_chapters.MachineEtatsChapitres(params)

    # Partie 1 : Nepal à 600s
    c1 = m.ajouter_detection(600.0, {"map_id": "nepal", "score": 96.0, "mode_confirme": True, "texte_brut": "네팔"})
    assert c1 is not None and c1["timestamp"] == 600.0

    # Même map consécutive (changement de côté) -> fusionnée
    c1_dup = m.ajouter_detection(900.0, {"map_id": "nepal", "score": 96.0, "mode_confirme": True, "texte_brut": "네팔"})
    assert c1_dup is None

    # Partie 2 : leaver (< 270s) à 1500s
    m.ajouter_detection(1500.0, {"map_id": "ilios", "score": 96.0, "mode_confirme": True, "texte_brut": "일리오스"})

    # Partie 3 : Rialto à 1650s (donc Ilios n'a duré que 150s -> [Cancelled])
    m.ajouter_detection(1650.0, {"map_id": "rialto", "score": 96.0, "mode_confirme": True, "texte_brut": "리알토"})

    # Partie 4 : crash à 2960s sur VOD de 3000s (< 75s de la fin -> ignorée)
    m.ajouter_detection(2960.0, {"map_id": "dorado", "score": 96.0, "mode_confirme": True, "texte_brut": "도라도"})

    finaux = m.post_traiter_chapitres(duree_video_sec=3000.0)
    assert [c["map_id"] for c in finaux] == ["nepal", "ilios", "rialto"]
    assert finaux[0]["annulee"] is False
    assert finaux[1]["annulee"] is True
    assert finaux[2]["annulee"] is False


def test_fusion_params_profil_inclut_cles_vs_bottom_right():
    dico = ow2_chapters.charger_dictionnaire_maps(ow2_chapters.FICHIER_MAPS_DEFAUT)
    profil_vs = [p for p in dico["profils_roi"] if p["nom"] == "vs_bottom_right"][0]
    params = ow2_chapters._fusionner_params_profil(dico, profil_vs)
    assert params["text_max_ratio"] == profil_vs["text_max_ratio"]
    assert params["score_min_logo_confirme"] == profil_vs["score_min_logo_confirme"]


# ==============================================================================
# 4. TESTS RETRO_CHAPITRES & TWITCH_RECOVERY (SÉCURITÉ & QUOTAS)
# ==============================================================================

def test_retro_extraire_video_id_et_detection_quota_http():
    assert retro_chapitres.extraire_video_id("https://youtu.be/1XYX7E62Ve8?t=42") == "1XYX7E62Ve8"
    assert retro_chapitres.extraire_video_id("https://www.youtube.com/watch?v=1XYX7E62Ve8&list=PL123") == "1XYX7E62Ve8"
    assert retro_chapitres.extraire_video_id("https://www.youtube.com/live/1XYX7E62Ve8") == "1XYX7E62Ve8"

    with pytest.raises(ValueError):
        retro_chapitres.extraire_video_id("https://youtu.be/../../evil")
    with pytest.raises(ValueError):
        retro_chapitres.extraire_video_id("https://www.youtube.com/watch?v=../../etc/passwd")

    assert retro_chapitres.deviner_langue_et_format("Kermit_ow - 21 12 2026 - VOD from Twitch") == ("fr_en", "en")

    fausse_err_quota = SimpleNamespace(
        resp=SimpleNamespace(status=403),
        content=b'{"error":{"errors":[{"reason":"quotaExceeded"}]}}',
    )
    assert retro_chapitres.est_erreur_quota_http(fausse_err_quota) == "quota"

    fausse_err_500 = SimpleNamespace(resp=SimpleNamespace(status=500), content=b"Internal Server Error")
    assert retro_chapitres.est_erreur_quota_http(fausse_err_500) is None


def test_twitch_helix_placeholder_et_anti_double_refresh(tmp_path):
    f_sec = tmp_path / "secrets.json"
    f_sec.write_text(json.dumps({
        "twitch_client_id": "TON_TWITCH_CLIENT_ID",
        "twitch_client_secret": "TON_TWITCH_CLIENT_SECRET",
    }), encoding="utf-8")

    client = twitch_recovery.TwitchHelixClient(str(f_sec))
    assert client.est_configure is False

    # Vérifie que _obtenir_token réutilise le nouveau token si un autre thread l'a déjà rafraîchi
    client.client_id = "cid_ok"
    client.client_secret = "csec_ok"
    client._access_token = "nouveau_token"
    client._token_expire_at = 9999999999.0
    assert client._obtenir_token(forcer=True, token_echoue="ancien_token") == "nouveau_token"


def test_twitch_recovery_filtre_stream_id_et_m3u8_https_strict(tmp_path):
    helix = MagicMock()
    mgr = twitch_recovery.TwitchRecoveryManager("", helix)

    # 1. StreamID malveillant rejeté sur api.vodvod.top
    fake_resp = MagicMock()
    fake_resp.status_code = 200
    fake_resp.json.return_value = [
        {"Metadata": {"StreamID": "../../evil", "StartTime": "2026-12-20T10:00:00Z", "HlsDurationSeconds": {"Valid": True, "Float64": 3600}}},
        {"Metadata": {"StreamID": "322965111003", "StartTime": "2026-12-20T10:00:00Z", "HlsDurationSeconds": {"Valid": True, "Float64": 3600}}},
    ]
    with patch("twitch_recovery.requests.get", return_value=fake_resp):
        streams = mgr.lister_streams_caches_vodvod("ow_kermit", max_age_jours=14)
    assert [s["broadcast_id"] for s in streams] == ["322965111003"]

    # 2. Playlist M3U8 contenant une tentative file:// dans un segment -> rejetée proprement
    fake_m3u8 = MagicMock()
    fake_m3u8.status_code = 200
    fake_m3u8.text = "#EXTM3U\n#EXTINF:10.0,\nfile:///etc/passwd-unmuted.ts\n"
    m3u8_url = "https://d1m7jfoe9zdc1j.cloudfront.net/abc/chunked/index-dvr.m3u8"
    with patch("twitch_recovery.requests.get", return_value=fake_m3u8):
        src, est_local, _ = mgr.preparer_source_m3u8(m3u8_url, str(tmp_path))
    assert src == m3u8_url
    assert est_local is False
