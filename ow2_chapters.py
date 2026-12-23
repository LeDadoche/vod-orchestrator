import os
import re
import sys
import json
import time
import queue
import logging
import argparse
import threading
import subprocess
import unicodedata
from difflib import SequenceMatcher

import numpy as np

try:
    import cv2
except ImportError:
    cv2 = None

try:
    from rapidfuzz import fuzz as rapidfuzz_fuzz
except ImportError:
    rapidfuzz_fuzz = None

try:
    import requests
except ImportError:
    requests = None

try:
    from vod_common import (
        ecrire_json_atomique as _ecrire_json_atomique_commun,
        extraire_date_vod as _extraire_date_vod_commun,
    )
except ImportError:
    _ecrire_json_atomique_commun = None
    _extraire_date_vod_commun = None

logger = logging.getLogger("OrchestrateurVOD.Chapters")

DIR_SCRIPT = os.path.dirname(os.path.abspath(__file__))
FICHIER_MAPS_DEFAUT = os.path.join(DIR_SCRIPT, "ow2_maps.json")
OVERFAST_MAPS_URL = "https://overfast-api.tekrop.fr/maps"
MODES_COMPETITIFS = {"control", "escort", "hybrid", "push", "flashpoint", "clash"}
MAX_LEN_DESCRIPTION_YOUTUBE = 5000

_FFMPEG_FPS_MODE_CACHE = None

# Variantes saisonnières OW2 (ex: "왕의 길 [겨울]", "Blizzard World (Winter)", "Hollywood (Halloween)")
RE_VARIANTE_SAISONNIERE = re.compile(
    r"[\[\(]\s*(?:겨울|할로윈|설날|여름|winter|hiver|halloween|lunar(?:\s+new\s+year)?|night|day|evening|morning)\s*[\]\)]",
    re.IGNORECASE,
)

# Détection d'une ligne de chapitre YouTube (ex: "0:00 Queue", "01:07:40 네팔 (Nepal)")
RE_LIGNE_CHAPITRE = re.compile(r"^\s*(?:(\d{1,2}):)?(\d{1,2}):(\d{2})\s+(\S.*)$")
RE_ENTETE_CHAPITRES = re.compile(
    r"^\s*(?:chapters?|chapitres?|timestamps?|timeline|타임스탬프|챕터|목차)\s*:?\s*$",
    re.IGNORECASE,
)
RE_TAG_CANCELLED = re.compile(r"\s*[\[\(]\s*(?:cancelled|canceled|annul[ée]e?|leaver)\s*[\]\)]\s*$", re.IGNORECASE)


# ==============================================================================
# 1. OUTILS TEXTE, DESCRIPTION YOUTUBE, DICTIONNAIRE & SYNC OVERFAST API
# ==============================================================================

def nettoyer_variantes_saisonnieres(texte):
    """Retire les suffixes saisonniers OW2 comme '[겨울]' ou '(Winter)'."""
    if not texte:
        return ""
    s = RE_VARIANTE_SAISONNIERE.sub(" ", str(texte))
    return re.sub(r"\s+", " ", s).strip()


def normaliser_texte(texte, garder_hangul=True):
    """Normalise un texte OCR pour comparaison tolérante (accents, ponctuation, casse)."""
    if not texte:
        return ""
    s = nettoyer_variantes_saisonnieres(texte)
    s = unicodedata.normalize("NFKC", s).strip().lower()
    resultat = []
    for ch in s:
        if "\uac00" <= ch <= "\ud7a3":
            if garder_hangul:
                resultat.append(ch)
        else:
            decomp = unicodedata.normalize("NFD", ch)
            for c in decomp:
                if unicodedata.category(c) != "Mn":
                    resultat.append(c)
    s = "".join(resultat)
    s = re.sub(r"[^a-z0-9\uac00-\ud7a3]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def slugifier_map_id(nom_en):
    norm = normaliser_texte(nom_en, garder_hangul=False)
    return re.sub(r"\s+", "_", norm).strip("_")


def contient_hangul(texte):
    return any("\uac00" <= ch <= "\ud7a3" for ch in (texte or ""))


def decomposer_hangul_jamo(texte):
    """Décompose les syllabes Hangul en Jamo (NFD) pour tolérer une confusion de consonne/voyelle OCR."""
    if not texte:
        return ""
    return "".join(
        unicodedata.normalize("NFD", ch) if ("가" <= ch <= "힣") else ch
        for ch in texte
    )


def _ratio_brut(a, b):
    if rapidfuzz_fuzz is not None:
        return float(rapidfuzz_fuzz.ratio(a, b))
    return SequenceMatcher(None, a, b).ratio() * 100.0


def score_similarite(a, b):
    """
    Retourne un score de similarité entre 0 et 100.
    Pour le coréen (mots >= 3 caractères), évalue aussi la décomposition en Jamo (NFD) :
    ex. '파라미주' vs '파라이수' passe de 50% (syllabes) à 75% (Jamo), '경쟁진' vs '경쟁전' à 88.9%.
    """
    if not a or not b:
        return 0.0
    if a == b:
        return 100.0

    sc = _ratio_brut(a, b)
    # Décomposition Jamo activée pour les mots Hangul de >= 3 caractères (évite tout faux positif sur 2 chars)
    if contient_hangul(a) and contient_hangul(b) and len(b.replace(" ", "")) >= 3:
        sc_jamo = _ratio_brut(decomposer_hangul_jamo(a), decomposer_hangul_jamo(b))
        if sc_jamo > sc:
            sc = sc_jamo
    return sc


def formater_timecode(secondes):
    """Formate en M:SS (< 1h) ou H:MM:SS (>= 1h), ex: 0:00, 8:05, 1:07:40."""
    sec = max(0, int(round(float(secondes))))
    heures, reste = divmod(sec, 3600)
    minutes, s = divmod(reste, 60)
    if heures > 0:
        return f"{heures}:{minutes:02d}:{s:02d}"
    return f"{minutes}:{s:02d}"


def _est_ligne_debut_zero(ligne):
    m = RE_LIGNE_CHAPITRE.match(ligne)
    if not m:
        return False
    h = int(m.group(1) or 0)
    mn = int(m.group(2))
    s = int(m.group(3))
    return h == 0 and mn == 0 and s == 0


def extraire_bloc_chapitres_fin(description):
    """
    Extrait un éventuel bloc de chapitres YouTube situé en fin de description.
    Retourne (description_sans_chapitres, lignes_chapitres: list[tuple[int, str]]).
    Si aucun bloc de chapitres valide (commençant par 0:00 et >= 2 lignes) n'existe,
    retourne (description_propre, []).
    """
    if not description:
        return "", []

    lignes = description.replace("\r\n", "\n").replace("\r", "\n").split("\n")

    fin = len(lignes)
    while fin > 0 and not lignes[fin - 1].strip():
        fin -= 1
    if fin == 0:
        return "", []

    idx = fin - 1
    indices_ts = []

    while idx >= 0:
        ligne = lignes[idx]
        if RE_LIGNE_CHAPITRE.match(ligne):
            indices_ts.append(idx)
            idx -= 1
        elif not ligne.strip() and idx > 0 and RE_LIGNE_CHAPITRE.match(lignes[idx - 1]):
            idx -= 1
        else:
            break

    if len(indices_ts) >= 2:
        premier_idx_ts = min(indices_ts)
        if _est_ligne_debut_zero(lignes[premier_idx_ts]):
            entrees = []
            for i_ts in sorted(indices_ts):
                m = RE_LIGNE_CHAPITRE.match(lignes[i_ts])
                if not m:
                    continue
                h = int(m.group(1) or 0)
                mn = int(m.group(2))
                s = int(m.group(3))
                sec = h * 3600 + mn * 60 + s
                libelle = m.group(4).strip()
                entrees.append((sec, libelle))

            # Vérifie que les timecodes sont bien ordonnés de façon croissante (exigence YouTube)
            est_monotone = (
                len(entrees) >= 2
                and all(entrees[i][0] >= entrees[i - 1][0] for i in range(1, len(entrees)))
            )
            if est_monotone:
                coupure = premier_idx_ts
                while coupure > 0 and not lignes[coupure - 1].strip():
                    coupure -= 1
                if coupure > 0 and (
                    RE_ENTETE_CHAPITRES.match(lignes[coupure - 1])
                    or re.fullmatch(r"\s*[-_=]{3,}\s*", lignes[coupure - 1])
                ):
                    coupure -= 1
                while coupure > 0 and not lignes[coupure - 1].strip():
                    coupure -= 1

                base_propre = "\n".join(lignes[:coupure]).rstrip()
                return base_propre, entrees

    return "\n".join(lignes[:fin]).rstrip(), []


def retirer_bloc_chapitres_fin(description):
    """Retourne (description_sans_chapitres, avait_chapitres: bool)."""
    base, entrees = extraire_bloc_chapitres_fin(description)
    return base, (len(entrees) >= 2)


def _tronquer_bloc_par_lignes(bloc, max_len):
    """Tronque proprement un bloc de chapitres ligne par ligne sans couper un libellé en deux."""
    lignes_ok = []
    taille = 0
    for ligne in bloc.splitlines():
        ajout = len(ligne) + (1 if lignes_ok else 0)
        if taille + ajout > max_len:
            break
        lignes_ok.append(ligne)
        taille += ajout
    return "\n".join(lignes_ok)


def mettre_a_jour_description_chapitres(description_actuelle, bloc_chapitres, max_len=MAX_LEN_DESCRIPTION_YOUTUBE):
    """
    Remplace un éventuel ancien bloc de chapitres en bas de description,
    ou ajoute le nouveau bloc tout en bas sans toucher au reste.
    Garantit que la description finale respecte la limite YouTube (5 000 caractères).
    Retourne (nouvelle_description, ancien_bloc_remplace: bool).
    """
    bloc_propre = (bloc_chapitres or "").strip()
    if not bloc_propre:
        return description_actuelle or "", False

    base, avait_chapitres = retirer_bloc_chapitres_fin(description_actuelle or "")
    if max_len and len(bloc_propre) > max_len:
        logger.warning(
            f"[Description] Chapter block too long ({len(bloc_propre)} > {max_len} chars), truncating cleanly."
        )
        bloc_propre = _tronquer_bloc_par_lignes(bloc_propre, max_len)

    if not base:
        return bloc_propre, avait_chapitres

    resultat = f"{base}\n\n{bloc_propre}"
    if max_len and len(resultat) > max_len:
        suffixe = f"\n...\n\n{bloc_propre}"
        budget_base = max_len - len(suffixe)
        if budget_base >= 20:
            base_tronquee = base[:budget_base].rstrip()
            resultat = f"{base_tronquee}{suffixe}"
        else:
            resultat = bloc_propre[:max_len]
        logger.warning(
            f"[Description] Description capped at {len(resultat)}/{max_len} characters "
            f"to comply with YouTube Data API v3 limit."
        )
    return resultat, avait_chapitres


def charger_dictionnaire_maps(chemin_json=FICHIER_MAPS_DEFAUT):
    with open(chemin_json, "r", encoding="utf-8") as f:
        return json.load(f)


def sauvegarder_dictionnaire_maps(dico, chemin_json=FICHIER_MAPS_DEFAUT):
    if _ecrire_json_atomique_commun is not None:
        _ecrire_json_atomique_commun(chemin_json, dico, garder_backup=True)
        return
    tmp = f"{chemin_json}.tmp.{os.getpid()}"
    try:
        with open(tmp, "w", encoding="utf-8", newline="\n") as f:
            json.dump(dico, f, indent=2, ensure_ascii=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, chemin_json)
    except Exception:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass
        raise


def synchroniser_maps_overfast(chemin_json=FICHIER_MAPS_DEFAUT, timeout=15):
    """
    Interroge OverFast API (/maps) et ajoute à ow2_maps.json toute nouvelle map
    des modes compétitifs absente du fichier local, sans jamais écraser les entrées existantes.
    """
    if requests is None:
        raise RuntimeError("The 'requests' module is required for --sync-maps.")

    dico = charger_dictionnaire_maps(chemin_json)
    logger.info(f"[Sync Maps] Querying OverFast API ({OVERFAST_MAPS_URL})...")
    resp = requests.get(
        OVERFAST_MAPS_URL,
        headers={"User-Agent": "OrchestrateurVOD/2.0", "Accept": "application/json"},
        timeout=timeout,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"OverFast API returned HTTP {resp.status_code}")

    maps_api = resp.json()
    if not isinstance(maps_api, list):
        raise RuntimeError("Unexpected OverFast API response (list expected).")

    noms_existants = set()
    ids_existants = set()
    for m in dico.get("maps", []):
        ids_existants.add(m.get("id", ""))
        for cand in [m.get("en", "")] + list(m.get("aliases_en", [])):
            norm = normaliser_texte(cand, garder_hangul=False)
            if norm:
                noms_existants.add(norm)

    ajoutees = []
    for item in maps_api:
        if not isinstance(item, dict):
            continue
        nom_en = str(item.get("name", "")).strip()
        gamemodes = [str(g).strip().lower() for g in (item.get("gamemodes") or [])]
        modes_ok = [g for g in gamemodes if g in MODES_COMPETITIFS]
        if not nom_en or not modes_ok:
            continue

        norm_en = normaliser_texte(nom_en, garder_hangul=False)
        mid = slugifier_map_id(nom_en)
        if not norm_en or norm_en in noms_existants or mid in ids_existants:
            continue

        nouvelle_entree = {
            "id": mid,
            "mode": modes_ok[0],
            "en": nom_en,
            "ko": "",
            "fr": nom_en,
            "aliases_en": [],
            "aliases_ko": [],
            "aliases_fr": [],
        }
        dico.setdefault("maps", []).append(nouvelle_entree)
        noms_existants.add(norm_en)
        ids_existants.add(mid)
        ajoutees.append(nouvelle_entree)

    if ajoutees:
        dico["version"] = time.strftime("%Y-%m-%d")
        sauvegarder_dictionnaire_maps(dico, chemin_json)
        logger.info(f"[Sync Maps] {len(ajoutees)} new map(s) added to {chemin_json}.")
    else:
        logger.info("[Sync Maps] No new competitive maps detected: ow2_maps.json is up to date.")

    return ajoutees


def lister_maps_sans_traduction_ko(chemin_json=FICHIER_MAPS_DEFAUT):
    """Retourne les maps de ow2_maps.json dont le nom coréen (`ko`) est encore vide."""
    if not chemin_json or not os.path.isfile(chemin_json):
        return []
    try:
        dico = charger_dictionnaire_maps(chemin_json)
    except Exception:
        return []
    manquantes = []
    for m in dico.get("maps", []):
        if not isinstance(m, dict):
            continue
        if not str(m.get("ko") or "").strip():
            manquantes.append({
                "id": str(m.get("id") or ""),
                "en": str(m.get("en") or ""),
                "mode": str(m.get("mode") or ""),
            })
    return manquantes


def mettre_a_jour_traduction_map_ko(map_id, nom_ko, chemin_json=FICHIER_MAPS_DEFAUT):
    """Met à jour atomiquement le champ `ko` d'une map identifiée par `map_id` dans ow2_maps.json."""
    mid = str(map_id or "").strip()
    ko_val = str(nom_ko or "").strip()
    if not mid or not ko_val:
        raise ValueError("Map ID and Korean name are required.")
    dico = charger_dictionnaire_maps(chemin_json)
    cible = None
    for m in dico.get("maps", []):
        if str(m.get("id") or "") == mid:
            m["ko"] = ko_val
            cible = dict(m)
            break
    if cible is None:
        raise ValueError(f"Map not found in ow2_maps.json: {mid}")
    dico["version"] = time.strftime("%Y-%m-%d")
    sauvegarder_dictionnaire_maps(dico, chemin_json)
    logger.info(f"[Maps] Korean translation updated: {cible.get('en')} -> {ko_val}")
    return cible


def parser_roi_str(roi_str):
    """Converts '0.70,0.028,0.998,0.155' into dict {'x1':..., 'y1':..., 'x2':..., 'y2':...}."""
    parties = [float(p.strip()) for p in roi_str.split(",")]
    if len(parties) != 4:
        raise ValueError("ROI must contain exactly 4 numbers: x1,y1,x2,y2 (between 0 and 1).")
    x1, y1, x2, y2 = parties
    if not (0.0 <= x1 < x2 <= 1.0 and 0.0 <= y1 < y2 <= 1.0):
        raise ValueError("Invalid ROI coordinates: expected 0 <= x1 < x2 <= 1 and 0 <= y1 < y2 <= 1.")
    return {"x1": x1, "y1": y1, "x2": x2, "y2": y2}


# ==============================================================================
# 2. MOTEUR OCR CPU LÉGER (RAPIDOCR v3 / ONNX RUNTIME - THREADS MAÎTRISÉS)
# ==============================================================================

class MoteurOCR:
    """Wrapper RapidOCR (ONNX CPU) optimisé pour vitesse, précision 720p et faible charge CPU."""

    def __init__(self, lang="ko", num_threads=2):
        self.lang = lang
        self.num_threads = max(1, int(num_threads))
        logging.getLogger("RapidOCR").setLevel(logging.ERROR)
        self.engine = self._charger_moteur(lang, self.num_threads)

    @staticmethod
    def _charger_moteur(lang, num_threads):
        try:
            from rapidocr import RapidOCR, LangRec, ModelType, OCRVersion
        except ImportError as e:
            raise RuntimeError(
                "RapidOCR is not installed. Install dependencies with:\n"
                "  pip install -r requirements_chapitres.txt"
            ) from e

        lang_enum = LangRec.KOREAN if lang == "ko" else LangRec.LATIN
        det_v4 = getattr(OCRVersion, "PPOCRV4", None)
        rec_versions = [
            getattr(OCRVersion, v) for v in ("PPOCRV5", "PPOCRV4", "PPOCRV3")
            if hasattr(OCRVersion, v)
        ]

        configs_candidates = []
        for rec_v in rec_versions:
            if det_v4 is not None:
                configs_candidates.append((
                    f"det=PPOCRV4_MOBILE rec={rec_v.name} threads={num_threads}",
                    {
                        "Global.use_cls": False,
                        "Global.text_score": 0.45,
                        "Global.log_level": "error",
                        "Det.ocr_version": det_v4,
                        "Det.model_type": ModelType.MOBILE,
                        "Det.limit_side_len": 416,
                        "Rec.lang_type": lang_enum,
                        "Rec.ocr_version": rec_v,
                        "Rec.model_type": ModelType.MOBILE,
                        "EngineConfig.onnxruntime.intra_op_num_threads": num_threads,
                        "EngineConfig.onnxruntime.inter_op_num_threads": 1,
                    },
                ))
            configs_candidates.append((
                f"det=auto rec={rec_v.name} threads={num_threads}",
                {
                    "Global.use_cls": False,
                    "Global.text_score": 0.45,
                    "Rec.lang_type": lang_enum,
                    "Rec.ocr_version": rec_v,
                    "Rec.model_type": ModelType.MOBILE,
                    "EngineConfig.onnxruntime.intra_op_num_threads": num_threads,
                    "EngineConfig.onnxruntime.inter_op_num_threads": 1,
                },
            ))
            configs_candidates.append((
                f"det=auto rec={rec_v.name} simple",
                {
                    "Global.use_cls": False,
                    "Global.text_score": 0.45,
                    "Rec.lang_type": lang_enum,
                    "Rec.ocr_version": rec_v,
                    "Rec.model_type": ModelType.MOBILE,
                },
            ))

        derniere_erreur = None
        for label, params in configs_candidates:
            try:
                engine = RapidOCR(params=params)
                logging.getLogger("RapidOCR").setLevel(logging.ERROR)
                logger.info(f"[OCR] RapidOCR initialized (lang={lang}, {label}).")
                return engine
            except Exception as e:
                derniere_erreur = e
                logger.debug(f"[OCR] Config {label} skipped: {e}")

        try:
            engine = RapidOCR(params={"Global.use_cls": False, "Rec.lang_type": lang_enum})
            logging.getLogger("RapidOCR").setLevel(logging.ERROR)
            logger.info(f"[OCR] RapidOCR initialized in auto mode (lang={lang}).")
            return engine
        except Exception as e:
            raise RuntimeError(f"Failed to initialize RapidOCR (lang={lang}): {derniere_erreur or e}") from e

    def lire_image(self, image_bgr):
        """
        Exécute l'OCR sur un numpy array BGR (ou chemin fichier).
        Ajoute une fine bordure sombre (16 px) pour éviter tout effet de bord sur le détecteur DB en 720p.
        """
        img = image_bgr
        if isinstance(img, np.ndarray) and cv2 is not None:
            h, w = img.shape[:2]
            if h < 100:
                facteur = 1.6
                img = cv2.resize(img, None, fx=facteur, fy=facteur, interpolation=cv2.INTER_CUBIC)
            elif w > 420:
                facteur = 420.0 / float(w)
                img = cv2.resize(img, None, fx=facteur, fy=facteur, interpolation=cv2.INTER_AREA)

            img = cv2.copyMakeBorder(img, 16, 16, 16, 16, cv2.BORDER_REPLICATE)

        res = self.engine(img)
        if res is None:
            return []

        txts = getattr(res, "txts", None)
        scores = getattr(res, "scores", None)
        if txts is not None:
            if not txts:
                return []
            scores_list = list(scores) if scores is not None else [1.0] * len(txts)
            return [(str(t).strip(), float(s)) for t, s in zip(txts, scores_list) if str(t).strip()]

        if isinstance(res, tuple) and res and isinstance(res[0], list):
            sortie = []
            for item in res[0]:
                if len(item) >= 3:
                    sortie.append((str(item[1]).strip(), float(item[2])))
            return sortie

        return []


# ==============================================================================
# 3. PRÉ-FILTRE VISUEL, STABILITÉ & MATCHING DICTIONNAIRE OW2 (KO / EN / FR)
# ==============================================================================

def calculer_stats_prefiltre_roi(frame_bgr, params):
    """
    Filtre ultra-rapide (< 0.2 ms) avant l'OCR.
    Retourne (passe: bool, dark_ratio: float, white_ratio: float).
    """
    if frame_bgr is None or frame_bgr.size == 0:
        return False, 0.0, 0.0

    b = frame_bgr[:, :, 0]
    g = frame_bgr[:, :, 1]
    r = frame_bgr[:, :, 2]

    gray = (r.astype(np.uint16) + g.astype(np.uint16) + b.astype(np.uint16)) // 3
    dark_ratio = float(np.mean(gray < 105))
    if dark_ratio < float(params.get("min_ratio_sombre", 0.60)):
        return False, dark_ratio, 0.0

    white_mask = (r > 180) & (g > 180) & (b > 180)
    white_ratio = float(np.mean(white_mask))
    min_w = float(params.get("min_ratio_blanc", 0.0025))
    max_w = float(params.get("max_ratio_blanc", 0.28))
    return (min_w <= white_ratio <= max_w), dark_ratio, white_ratio


def passer_prefiltre_roi(frame_bgr, params):
    passe, _, _ = calculer_stats_prefiltre_roi(frame_bgr, params)
    return passe


def calculer_prefiltre_ow_logo_vs(frame_bgr, params):
    """
    Pré-filtre indépendant de la luminosité ET tolérant aux fondus (fade-in/fade-out
    jusqu'à ~50% de luminosité, fréquents quand les keyframes YouTube sont espacées de 6s) :
    - Vérifie la présence du logo circulaire Overwatch (anneau orange + emblème clair neutre)
      sur la partie droite du crop (x >= logo_split_ratio).
    - Vérifie la présence de texte clair neutre dans la partie gauche (zone texte).
    - Si la frame est assombrie par un fondu (max < 215), renormalise son contraste pour l'OCR.
    Retourne (passe: bool, zone_texte_bgr: np.ndarray, infos: dict).
    """
    if frame_bgr is None or frame_bgr.size == 0:
        return False, frame_bgr, {}

    w = frame_bgr.shape[1]
    split_ratio = float(params.get("logo_split_ratio", 0.816))
    text_max_ratio = float(params.get("text_max_ratio", max(split_ratio, 0.830)))
    split_x = max(2, min(w - 2, int(round(w * split_ratio))))
    text_x = max(split_x, min(w - 2, int(round(w * text_max_ratio))))

    zone_texte = frame_bgr[:, :text_x]
    zone_logo = frame_bgr[:, split_x:]

    lb = zone_logo[:, :, 0].astype(np.int16)
    lg = zone_logo[:, :, 1].astype(np.int16)
    lr = zone_logo[:, :, 2].astype(np.int16)

    # Seuils stricts sur le logo Overwatch (rejette >99% du gameplay -> ~15 appels OCR sur 4h)
    ow_orange = (lr > 160) & (lg > 40) & (lg < 175) & (lb < 95) & ((lr - lb) > 85)
    ow_white = (lr > 200) & (lg > 200) & (lb > 200)

    logo_orange_ratio = float(np.mean(ow_orange))
    logo_white_ratio = float(np.mean(ow_white))

    if (
        logo_orange_ratio < float(params.get("min_ratio_logo_orange", 0.015))
        or logo_white_ratio < float(params.get("min_ratio_logo_blanc", 0.040))
    ):
        return False, zone_texte, {
            "logo_orange": round(logo_orange_ratio, 4),
            "logo_white": round(logo_white_ratio, 4),
        }

    tb = zone_texte[:, :, 0].astype(np.int16)
    tg = zone_texte[:, :, 1].astype(np.int16)
    tr = zone_texte[:, :, 2].astype(np.int16)
    txt_white_ratio = float(np.mean((tr > 200) & (tg > 200) & (tb > 200)))

    min_w = float(params.get("min_ratio_blanc", 0.003))
    max_w = float(params.get("max_ratio_blanc", 0.50))
    passe = (min_w <= txt_white_ratio <= max_w)

    zone_ocr = zone_texte
    if passe:
        # Si la keyframe tombe pendant un fondu (image sombre), on remonte la dynamique pour aider RapidOCR
        p99 = float(np.percentile(zone_texte, 99.5))
        if 80.0 < p99 < 215.0:
            gain = min(2.2, 245.0 / p99)
            zone_ocr = np.clip(zone_texte.astype(np.float32) * gain, 0, 255).astype(np.uint8)

    return passe, zone_ocr, {
        "logo_orange": round(logo_orange_ratio, 4),
        "logo_white": round(logo_white_ratio, 4),
        "txt_white": round(txt_white_ratio, 4),
    }


def difference_moyenne_frames(frame_a, frame_b):
    """Calcule rapidement la différence moyenne absolue (0..255) sur un sous-échantillonnage 2x2."""
    if frame_a is None or frame_b is None or frame_a.shape != frame_b.shape:
        return 255.0
    a = frame_a[::2, ::2, :].astype(np.int16)
    b = frame_b[::2, ::2, :].astype(np.int16)
    return float(np.mean(np.abs(a - b)))


class DetecteurMapOW2:
    """
    Identifie une map Overwatch 2 + son contexte (mode de jeu sur le badge de bans,
    ou tag '경쟁전 / Competitive / Compétitif' sur l'écran de chargement VS).
    Charge toujours les 3 langues (KO / FR / EN).
    """

    def __init__(self, dico_maps, lang="ko", type_tags="modes"):
        self.dico = dico_maps
        self.lang = lang
        self.type_tags = type_tags  # "modes" ou "loading_tags"
        self.params = dico_maps.get("parametres_detection", {})
        self.maps_par_id = {m["id"]: m for m in dico_maps.get("maps", [])}
        self.langues_cibles = ("ko", "fr", "en")

        self.index_modes = self._construire_index_modes()
        self.index_loading_tags = self._construire_index_loading_tags()
        self.index_exclusions_ban = self._construire_index_exclusions_ban()
        self.index_maps = self._construire_index_maps()

    def _construire_index_modes(self):
        index = []
        for mode_key, trads in self.dico.get("modes", {}).items():
            for lg in self.langues_cibles:
                for lib in trads.get(lg, []):
                    norm = normaliser_texte(lib)
                    if norm:
                        index.append((mode_key, norm))
        return index

    def _construire_index_loading_tags(self):
        index = []
        raw_tags = self.dico.get("loading_tags", {
            "en": ["Competitive", "Competitive Play", "Quick Play"],
            "ko": ["경쟁전", "빠른 대전", "역할 고정"],
            "fr": ["Partie compétitive", "Compétitif", "Partie rapide"],
        })
        for lg in self.langues_cibles:
            for lib in raw_tags.get(lg, []):
                norm = normaliser_texte(lib)
                if norm:
                    index.append(norm)
        return index

    def _construire_index_exclusions_ban(self):
        bruts = self.dico.get("exclusions_ban_top_right", [
            "시간", "경기 등급", "등급 범위", "점수판", "경쟁전", "빠른 대전",
            "competitive", "quick play", "match range", "scoreboard", "time", "temps",
        ])
        res = []
        for lib in bruts:
            norm = normaliser_texte(lib)
            if norm:
                res.append((norm, norm.replace(" ", "")))
        return res

    def _contient_marqueur_scoreboard(self, lignes_norm):
        """
        Rejette le scoreboard TAB ('점수판') lorsqu'il est ouvert en plein match
        (ex: changement de côté : '호위 - 경쟁전 | 감시 기지: 지브롤터 | 시간: 8:12').
        """
        if self.type_tags != "modes":
            return False
        for ligne in lignes_norm:
            ligne_ns = ligne.replace(" ", "")
            for excl_norm, excl_ns in self.index_exclusions_ban:
                if excl_norm in ligne or (len(excl_ns) >= 3 and excl_ns in ligne_ns):
                    return True
            # Vérification tolérante sur les mots individuels (ex: '경쟁진' -> '경쟁전')
            for mot in ligne.split():
                if len(mot) < 2:
                    continue
                for excl_norm, excl_ns in self.index_exclusions_ban:
                    if " " in excl_norm or len(excl_ns) < 2:
                        continue
                    seuil = 95.0 if len(excl_ns) <= 2 else 85.0
                    if score_similarite(mot, excl_ns) >= seuil:
                        return True
        return False

    def _construire_index_maps(self):
        index = []
        for m in self.dico.get("maps", []):
            mid = m["id"]
            mode_key = m["mode"]
            vus = set()
            for lg in self.langues_cibles:
                candidats = [m.get(lg, "")] + list(m.get(f"aliases_{lg}", []))
                for cand in candidats:
                    norm = normaliser_texte(cand)
                    if norm and norm not in vus:
                        vus.add(norm)
                        index.append((mid, mode_key, norm, norm.replace(" ", "")))
        return index

    def _est_ligne_mode(self, ligne_norm):
        meilleur_mode = None
        meilleur_score = 0.0
        mots = ligne_norm.split()
        morceaux = [ligne_norm] + mots
        for n in (2, 3):
            if len(mots) >= n:
                morceaux.extend(" ".join(mots[i:i + n]) for i in range(len(mots) - n + 1))

        for morceau in morceaux:
            morceau_ns = morceau.replace(" ", "")
            for mode_key, mode_norm in self.index_modes:
                mode_ns = mode_norm.replace(" ", "")
                sc = max(score_similarite(morceau, mode_norm), score_similarite(morceau_ns, mode_ns))
                seuil = 95.0 if len(mode_ns) <= 2 else 80.0
                if sc >= seuil and sc > meilleur_score:
                    meilleur_score = sc
                    meilleur_mode = mode_key
        return meilleur_mode, meilleur_score

    def _est_ligne_loading_tag(self, ligne_norm):
        meilleur_score = 0.0
        mots = ligne_norm.split()
        morceaux = [ligne_norm] + mots
        for n in (2, 3):
            if len(mots) >= n:
                morceaux.extend(" ".join(mots[i:i + n]) for i in range(len(mots) - n + 1))

        for morceau in morceaux:
            morceau_ns = morceau.replace(" ", "")
            for tag_norm in self.index_loading_tags:
                tag_ns = tag_norm.replace(" ", "")
                sc = max(score_similarite(morceau, tag_norm), score_similarite(morceau_ns, tag_ns))
                if contient_hangul(tag_ns) and len(tag_ns) == 3:
                    seuil = 65.0
                else:
                    seuil = 82.0 if len(tag_ns) >= 3 else 95.0
                if sc >= seuil and sc > meilleur_score:
                    meilleur_score = sc
        return meilleur_score > 0.0, meilleur_score

    def detecter_mode(self, lignes_norm):
        meilleur_mode = None
        meilleur_score = 0.0
        idx_mode = -1
        for i, ligne in enumerate(lignes_norm):
            mk, sc = self._est_ligne_mode(ligne)
            if mk and sc > meilleur_score:
                meilleur_mode = mk
                meilleur_score = sc
                idx_mode = i
        return meilleur_mode, meilleur_score, idx_mode

    def detecter_loading_tag(self, lignes_norm):
        meilleur_score = 0.0
        idx_tag = -1
        for i, ligne in enumerate(lignes_norm):
            ok, sc = self._est_ligne_loading_tag(ligne)
            if ok and sc > meilleur_score:
                meilleur_score = sc
                idx_tag = i
        return (idx_tag != -1), meilleur_score, idx_tag

    @staticmethod
    def extraire_temps_ecoule_scoreboard(lignes_brutes):
        """
        Extrait le chrono écoulé de la partie sur le scoreboard TAB
        (ex: '시간: 0:00', '시간: 8:12', 'TIME: 3:45') en secondes, ou None si absent.
        """
        re_label = re.compile(r"(?:시간|time|temps)\s*[:：.;]?\s*(\d{1,2})\s*[:：.;]\s*(\d{2})", re.IGNORECASE)
        re_brut = re.compile(r"(?<!\d)(\d{1,2})\s*[:：]\s*(\d{2})(?!\d)")
        re_horloge = re.compile(r"(?:오전|오후|am|pm)", re.IGNORECASE)

        for brut in lignes_brutes:
            if not brut or re_horloge.search(brut):
                continue
            m = re_label.search(brut)
            if m:
                mn, sec = int(m.group(1)), int(m.group(2))
                if 0 <= mn <= 45 and 0 <= sec < 60:
                    return float(mn * 60 + sec)

        for brut in lignes_brutes:
            if not brut or re_horloge.search(brut):
                continue
            m = re_brut.search(brut)
            if m:
                mn, sec = int(m.group(1)), int(m.group(2))
                if 0 <= mn <= 35 and 0 <= sec < 60:
                    return float(mn * 60 + sec)
        return None

    @staticmethod
    def extraire_segments_scoreboard(lignes_brutes):
        """
        Découpe les lignes OCR du bandeau TAB (ex: '밀기 - 경쟁전 | 콜로세오',
        '호위 - 경쟁전 | 감시 기지: 지브롤터', 'ESCORT - COMPETITIVE | WATCHPOINT: GIBRALTAR')
        pour isoler proprement le nom de la map.
        """
        segments = []
        re_apres_tag = re.compile(
            r"(?:경쟁전|경쟁진|경쟁적|빠른\s*대전|역할\s*고정|competitive(?:\s+play)?|quick\s+play|partie\s+comp[ée]titive|comp[ée]titif)\s*[\|ㅣ/\:Il1\-–—]*\s*(.+)$",
            re.IGNORECASE,
        )
        for brut in lignes_brutes:
            if not brut:
                continue
            # 1. Partie après le mot-clé compétitif/rapide
            m_tag = re_apres_tag.search(brut)
            if m_tag:
                part = m_tag.group(1).strip()
                norm_p = normaliser_texte(part)
                if norm_p:
                    segments.append(norm_p)
            # 2. Découpage explicite sur séparateurs visuels (|, ㅣ, /, —, –)
            for morceau in re.split(r"[\|ㅣ/—–]+|\s+-\s+", brut):
                norm_m = normaliser_texte(morceau)
                if norm_m:
                    segments.append(norm_m)
        return segments

    def identifier_map_depuis_texte_libre(self, texte):
        """
        Identifie une map depuis un libellé de chapitre existant (ex: 'Eichenwald',
        'Blizzard World', '네팔 (Nepal)', 'Throne of Anubis').
        Retourne map_id ou None.
        """
        if not texte:
            return None
        propre = RE_TAG_CANCELLED.sub("", str(texte)).strip()

        # Si déjà au format "네팔 (Nepal)", teste aussi la partie parenthésée et la partie avant parenthèse
        morceaux = [propre]
        m_par = re.match(r"^(.*?)\s*\(([^)]+)\)\s*$", propre)
        if m_par:
            morceaux.extend([m_par.group(1).strip(), m_par.group(2).strip()])

        meilleur_id = None
        meilleur_sc = 0.0
        for morceau in morceaux:
            norm = normaliser_texte(morceau)
            if not norm:
                continue
            norm_ns = norm.replace(" ", "")
            for map_id, _mode, ref_norm, ref_ns in self.index_maps:
                sc = max(score_similarite(norm, ref_norm), score_similarite(norm_ns, ref_ns))
                seuil = 95.0 if len(ref_ns) <= 2 else 84.0
                if sc >= seuil and sc > meilleur_sc:
                    meilleur_sc = sc
                    meilleur_id = map_id
        return meilleur_id

    def identifier_map(self, detections_ocr, prefiltre_logo_ok=False):
        if not detections_ocr:
            return None

        lignes_brutes = [t for t, conf in detections_ocr if t and conf >= 0.40]
        if not lignes_brutes:
            return None

        lignes_filtrees = []
        brutes_filtrees = []
        for brut in lignes_brutes:
            norm = normaliser_texte(brut)
            if not norm:
                continue
            if re.search(r"\b(fps|tmp|vrm|png|rtt|ind)\b", norm):
                continue
            if re.fullmatch(r"\d+(?:\s+\d+)*", norm):
                continue
            lignes_filtrees.append(norm)
            brutes_filtrees.append(nettoyer_variantes_saisonnieres(brut).strip())

        if not lignes_filtrees:
            return None

        # En mode badge de bans (ban_top_right), rejette le scoreboard TAB ouvert en cours de game
        if self._contient_marqueur_scoreboard(lignes_filtrees):
            return None

        mode_detecte = None
        idx_mode = -1
        loading_tag_detecte = False
        idx_loading = -1
        temps_ecoule_sec = None

        if self.type_tags == "loading_tags":
            loading_tag_detecte, _, idx_loading = self.detecter_loading_tag(lignes_filtrees)
        elif self.type_tags == "scoreboard":
            mode_detecte, _, idx_mode = self.detecter_mode(lignes_filtrees)
            loading_tag_detecte, _, idx_loading = self.detecter_loading_tag(lignes_filtrees)
            temps_ecoule_sec = self.extraire_temps_ecoule_scoreboard(lignes_brutes)
            # Sur TAB, exige au moins un marqueur de scoreboard (mode, 경쟁전/Competitive ou chrono)
            if mode_detecte is None and not loading_tag_detecte and temps_ecoule_sec is None:
                return None
        else:
            mode_detecte, _, idx_mode = self.detecter_mode(lignes_filtrees)

        candidats_texte = list(lignes_filtrees)
        for i in range(len(lignes_filtrees) - 1):
            candidats_texte.append(f"{lignes_filtrees[i]} {lignes_filtrees[i+1]}")
        if self.type_tags == "scoreboard":
            for seg in self.extraire_segments_scoreboard(lignes_brutes):
                if seg not in candidats_texte:
                    candidats_texte.append(seg)

        score_min_avec_tag = float(self.params.get("score_min_avec_mode", 72))
        score_min_sans_tag = float(self.params.get("score_min_sans_mode", 88))

        meilleur = None
        meilleur_rang = -1.0

        for texte in candidats_texte:
            texte_ns = texte.replace(" ", "")
            if len(texte_ns) < 2:
                continue

            for map_id, map_mode, ref_norm, ref_ns in self.index_maps:
                if self.type_tags == "loading_tags":
                    tag_confirme = loading_tag_detecte
                elif self.type_tags == "scoreboard":
                    mode_ok = (mode_detecte is not None and mode_detecte == map_mode)
                    tag_confirme = bool(mode_ok or loading_tag_detecte)
                else:
                    tag_confirme = (mode_detecte is not None and mode_detecte == map_mode)

                sc = max(score_similarite(texte, ref_norm), score_similarite(texte_ns, ref_ns))

                # Gestion de l'icône/drapeau collé à gauche du nom de la map (ex: '소네팔' -> '네팔')
                if tag_confirme and len(texte_ns) > len(ref_ns):
                    exces = len(texte_ns) - len(ref_ns)
                    if exces <= 2 and texte_ns.endswith(ref_ns):
                        sc = max(sc, 97.0)
                    elif exces <= 2 and len(ref_ns) >= 3:
                        for trim in (1, 2):
                            sc_trim = score_similarite(texte_ns[trim:], ref_ns)
                            if sc_trim >= 85.0:
                                sc = max(sc, sc_trim - 2.0)

                # Sur l'écran de chargement VS, le tag '경쟁전' peut être collé sur la même ligne OCR
                if self.type_tags == "loading_tags" and not tag_confirme and len(texte_ns) > len(ref_ns):
                    for tag_norm in self.index_loading_tags:
                        t_ns = tag_norm.replace(" ", "")
                        if texte_ns.startswith(t_ns) or texte_ns.endswith(t_ns):
                            reste = texte_ns.replace(t_ns, "").strip()
                            if reste:
                                sc_r = score_similarite(reste, ref_ns)
                                if sc_r >= score_min_avec_tag:
                                    sc = max(sc, sc_r)
                                    tag_confirme = True

                score_min_logo = float(self.params.get("score_min_logo_confirme", 74.0))
                if len(ref_ns) <= 2:
                    seuil = 95.0 if (tag_confirme or prefiltre_logo_ok) else 100.0
                elif tag_confirme:
                    seuil = score_min_avec_tag
                elif prefiltre_logo_ok:
                    seuil = score_min_logo
                else:
                    seuil = score_min_sans_tag

                if sc >= seuil:
                    rang = sc + (15.0 if tag_confirme else 0.0)
                    if rang > meilleur_rang:
                        meilleur_rang = rang
                        meilleur = {
                            "map_id": map_id,
                            "score": round(sc, 1),
                            "mode_confirme": bool(tag_confirme or prefiltre_logo_ok),
                            "mode_detecte": mode_detecte or ("loading_vs" if (loading_tag_detecte or prefiltre_logo_ok) else None),
                            "texte_brut": " | ".join(lignes_brutes),
                            "inconnue": False,
                            "nom_brut": "",
                            "longueur_ref": len(ref_ns),
                            "temps_ecoule_sec": temps_ecoule_sec,
                        }

        if meilleur is not None:
            return meilleur

        # Repli "Nouvelle map inconnue" (uniquement en mode badge de bans où le mode est au-dessous)
        if self.type_tags == "modes" and mode_detecte is not None and idx_mode > 0:
            nom_candidat_brut = brutes_filtrees[idx_mode - 1].strip()
            nom_candidat_norm = lignes_filtrees[idx_mode - 1].replace(" ", "")
            if len(nom_candidat_norm) >= 2 and not self._est_ligne_mode(lignes_filtrees[idx_mode - 1])[0]:
                return {
                    "map_id": f"unknown:{nom_candidat_norm}",
                    "score": 80.0,
                    "mode_confirme": True,
                    "mode_detecte": mode_detecte,
                    "texte_brut": " | ".join(lignes_brutes),
                    "inconnue": True,
                    "nom_brut": nom_candidat_brut,
                    "longueur_ref": len(nom_candidat_norm),
                }

        return None

    def formater_nom_map(self, map_id, format_affichage="ko_en", nom_brut_fallback=""):
        if map_id.startswith("unknown:"):
            return nom_brut_fallback or map_id.split(":", 1)[1]

        m = self.maps_par_id.get(map_id)
        if not m:
            return nom_brut_fallback or map_id

        nom_en = m["en"]
        if format_affichage == "en":
            return nom_en
        elif format_affichage == "ko_en":
            nom_ko = m.get("ko", "").strip()
            if nom_ko and nom_ko.lower() != nom_en.lower():
                return f"{nom_ko} ({nom_en})"
            return nom_en
        elif format_affichage == "fr_en":
            nom_fr = m.get("fr", "").strip()
            if nom_fr and normaliser_texte(nom_fr) != normaliser_texte(nom_en):
                return f"{nom_fr} ({nom_en})"
            return nom_en
        return nom_en


def traduire_chapitres_existants(description, format_affichage="ko_en", chemin_maps=FICHIER_MAPS_DEFAUT):
    """
    Traduit/reformate un bloc de chapitres déjà présent en bas de description YouTube
    (ex: '8:05 Blizzard World' -> '8:05 블리자드 월드 (Blizzard World)')
    sans télécharger la vidéo et en préservant exactement les timecodes d'origine.
    Retourne (lignes_traduites: list[str], bloc_texte: str, nb_maps_traduites: int).
    """
    _, entrees = extraire_bloc_chapitres_fin(description)
    if len(entrees) < 2:
        return [], "", 0

    dico = charger_dictionnaire_maps(chemin_maps)
    detecteur = DetecteurMapOW2(dico, lang="ko")

    lignes_out = []
    nb_trad = 0
    for sec, libelle in entrees:
        a_cancelled = bool(RE_TAG_CANCELLED.search(libelle))
        map_id = detecteur.identifier_map_depuis_texte_libre(libelle)
        if map_id:
            nom_fmt = detecteur.formater_nom_map(map_id, format_affichage)
            if a_cancelled:
                nom_fmt = f"{nom_fmt} [Cancelled]"
            lignes_out.append(f"{formater_timecode(sec)} {nom_fmt}")
            nb_trad += 1
        else:
            lignes_out.append(f"{formater_timecode(sec)} {libelle}")

    return lignes_out, "\n".join(lignes_out), nb_trad


# ==============================================================================
# 4. MACHINE À ÉTATS TEMPORELLE (CONFIRMATION IMMÉDIATE + MULTI-PROFILS + LEAVERS)
# ==============================================================================

class MachineEtatsChapitres:
    """Agrège les détections brutes par frame en chapitres propres (1 par partie)."""

    def __init__(self, params):
        self.confirmations_min = int(params.get("confirmations_min", 2))
        self.score_confirmation_immediate = float(params.get("score_confirmation_immediate", 92))
        self.fenetre_confirmation_sec = float(params.get("fenetre_confirmation_sec", 35))
        self.cooldown_meme_map_sec = float(params.get("cooldown_meme_map_sec", 240))
        self.cooldown_changement_map_sec = float(params.get("cooldown_changement_map_sec", 25))
        self.fusionner_meme_map_consecutive = bool(params.get("fusionner_meme_map_consecutive", True))
        self.duree_min_partie_valide_sec = float(params.get("duree_min_partie_valide_sec", 270))
        self.mode_partie_annulee = str(params.get("mode_partie_annulee", "tag")).lower()
        self.marge_fin_vod_sec = float(params.get("marge_fin_vod_sec", 75))
        self.decalage_timecode_sec = float(params.get("decalage_timecode_sec", 0))

        self.pending = []
        self.chapitres = []

    @property
    def a_candidat_en_attente(self):
        return len(self.pending) > 0

    def ajouter_detection(self, ts, detection):
        map_id = detection["map_id"]
        est_inconnue = bool(detection.get("inconnue", False))
        mode_confirme = bool(detection.get("mode_confirme", False))
        score = float(detection.get("score", 0.0))
        longueur_ref = int(detection.get("longueur_ref", 3))

        self.pending = [
            p for p in self.pending
            if (ts - p["ts"]) <= self.fenetre_confirmation_sec
        ]
        self.pending.append({
            "ts": ts,
            "map_id": map_id,
            "score": score,
            "mode_confirme": mode_confirme,
            "mode_detecte": detection.get("mode_detecte"),
            "texte_brut": detection["texte_brut"],
            "inconnue": est_inconnue,
            "nom_brut": detection.get("nom_brut", ""),
            "temps_ecoule_sec": detection.get("temps_ecoule_sec"),
        })

        hits = [p for p in self.pending if p["map_id"] == map_id]

        # Confirmation immédiate en 1 keyframe :
        # - Paire connue (Map + Tag/Mode exact) >= score_confirmation_immediate
        # - OU en mode profil 1-frame (écran VS) : nom >= 3 caractères avec score >= 92%
        confirmation_immediate = (
            not est_inconnue
            and (
                (mode_confirme and score >= self.score_confirmation_immediate)
                or (self.confirmations_min == 1 and longueur_ref >= 3 and score >= 92.0)
                or (self.confirmations_min == 1 and score >= 95.0)
            )
        )

        if not confirmation_immediate:
            requis = max(self.confirmations_min + 1, 3) if est_inconnue else self.confirmations_min
            if len(hits) < requis:
                return None

            a_mode = any(h["mode_confirme"] for h in hits)
            if not a_mode and len(hits) < max(self.confirmations_min + 1, 2):
                return None
        else:
            a_mode = mode_confirme

        ts_brut = hits[0]["ts"]
        temps_ecoule = hits[0].get("temps_ecoule_sec")
        if temps_ecoule is not None and 0.0 <= float(temps_ecoule) <= 1500.0:
            ts_estime = max(0.0, ts_brut - float(temps_ecoule))
            # Garde-fou : si l'OCR a surévalué le chrono et remonte avant le chapitre précédent, on garde ts_brut
            if self.chapitres and ts_estime <= (self.chapitres[-1]["timestamp"] + 25.0):
                ts_debut = max(0.0, ts_brut + self.decalage_timecode_sec)
            else:
                ts_debut = max(0.0, ts_estime + self.decalage_timecode_sec)
        else:
            ts_debut = max(0.0, ts_brut + self.decalage_timecode_sec)

        if self.chapitres:
            dernier = self.chapitres[-1]
            ecart = ts_debut - dernier["timestamp"]
            if dernier["map_id"] == map_id and (
                self.fusionner_meme_map_consecutive or ecart < self.cooldown_meme_map_sec
            ):
                self.pending = [p for p in self.pending if p["map_id"] != map_id]
                return None
            if dernier["map_id"] != map_id and ecart < self.cooldown_changement_map_sec:
                return None

        chapitre = {
            "timestamp": ts_debut,
            "map_id": map_id,
            "score": max(h["score"] for h in hits),
            "mode_confirme": a_mode,
            "mode_detecte": hits[0].get("mode_detecte"),
            "texte_brut": hits[0]["texte_brut"],
            "inconnue": est_inconnue,
            "nom_brut": hits[0].get("nom_brut", ""),
            "annulee": False,
        }
        self.chapitres.append(chapitre)
        self.pending.clear()
        return chapitre

    def post_traiter_chapitres(self, duree_video_sec):
        if not self.chapitres:
            return []

        filtres = []
        for ch in self.chapitres:
            if duree_video_sec > 0 and self.marge_fin_vod_sec > 0:
                if (duree_video_sec - ch["timestamp"]) < self.marge_fin_vod_sec:
                    logger.info(
                        f"[Post-filter] End-of-VOD map ignored (crash/early stop): "
                        f"{formater_timecode(ch['timestamp'])} ({ch['map_id']})"
                    )
                    continue
            filtres.append(dict(ch))

        if filtres and self.duree_min_partie_valide_sec > 0:
            resultat = []
            for i, ch in enumerate(filtres):
                if i + 1 < len(filtres):
                    duree_segment = filtres[i + 1]["timestamp"] - ch["timestamp"]
                    est_dernier = False
                elif duree_video_sec > 0:
                    duree_segment = duree_video_sec - ch["timestamp"]
                    est_dernier = True
                else:
                    duree_segment = None
                    est_dernier = True

                if duree_segment is not None and duree_segment < self.duree_min_partie_valide_sec:
                    contexte = "last match in VOD" if est_dernier else "probable leaver"
                    if self.mode_partie_annulee == "ignorer":
                        logger.info(
                            f"[Post-filter] Short match ({int(duree_segment)}s, {contexte}) "
                            f"ignored: {formater_timecode(ch['timestamp'])} ({ch['map_id']})"
                        )
                        continue
                    elif self.mode_partie_annulee == "tag":
                        ch["annulee"] = True
                        logger.info(
                            f"[Post-filter] Short match ({int(duree_segment)}s, {contexte}) "
                            f"tagged [Cancelled]: {formater_timecode(ch['timestamp'])} ({ch['map_id']})"
                        )
                resultat.append(ch)
            filtres = resultat

        self.chapitres = filtres
        return filtres


# ==============================================================================
# 5. EXTRACTION FRAMES FFMPEG (KEYFRAMES OU DEEP-SCAN) & CASCADE MULTI-ROI
# ==============================================================================

def detecter_option_fps_mode():
    global _FFMPEG_FPS_MODE_CACHE
    if _FFMPEG_FPS_MODE_CACHE is not None:
        return list(_FFMPEG_FPS_MODE_CACHE)

    try:
        res = subprocess.run(
            ["ffmpeg", "-hide_banner", "-h", "full"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=15,
        )
        aide = (res.stdout or "") + "\n" + (res.stderr or "")
        if "-fps_mode" in aide:
            _FFMPEG_FPS_MODE_CACHE = ["-fps_mode", "passthrough"]
        else:
            _FFMPEG_FPS_MODE_CACHE = ["-vsync", "0"]
    except Exception:
        _FFMPEG_FPS_MODE_CACHE = ["-fps_mode", "passthrough"]

    return list(_FFMPEG_FPS_MODE_CACHE)


def obtenir_infos_video(chemin_video):
    cmd = [
        "ffprobe",
        "-v", "error",
        "-select_streams", "v:0",
        "-show_entries", "stream=width,height:format=duration",
        "-of", "json",
        chemin_video,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=30)
    if res.returncode != 0:
        raise RuntimeError(f"ffprobe failed on {chemin_video}: {res.stderr.strip()}")
    data = json.loads(res.stdout)
    streams = data.get("streams", [])
    if not streams:
        raise RuntimeError(f"No video stream found in {chemin_video}")
    width = int(streams[0]["width"])
    height = int(streams[0]["height"])
    duration = float(data.get("format", {}).get("duration") or 0.0)
    return width, height, duration


def calculer_crop_pixels(width, height, roi):
    x1 = max(0, min(width - 2, int(round(width * float(roi["x1"])))))
    y1 = max(0, min(height - 2, int(round(height * float(roi["y1"])))))
    x2 = max(x1 + 2, min(width, int(round(width * float(roi["x2"])))))
    y2 = max(y1 + 2, min(height, int(round(height * float(roi["y2"])))))
    w = max(2, (x2 - x1) - ((x2 - x1) % 2))
    h = max(2, (y2 - y1) - ((y2 - y1) % 2))
    return x1, y1, w, h


def lire_exactement(stream, nb_octets):
    chunks = []
    restant = nb_octets
    while restant > 0:
        bloc = stream.read(restant)
        if not bloc:
            break
        chunks.append(bloc)
        restant -= len(bloc)
    if restant != 0:
        return None
    return b"".join(chunks)


def _lire_image_unicode(chemin_image):
    """Lit une image OpenCV en supportant les chemins Unicode/non-ASCII sous Windows et Linux."""
    if cv2 is None:
        return None
    try:
        donnees = np.fromfile(chemin_image, dtype=np.uint8)
        if donnees.size == 0:
            return None
        return cv2.imdecode(donnees, cv2.IMREAD_COLOR)
    except Exception:
        return cv2.imread(chemin_image)


def _ecrire_image_unicode(chemin_image, image_bgr):
    """Sauvegarde une image OpenCV en supportant les chemins Unicode/non-ASCII sous Windows et Linux."""
    if cv2 is None or image_bgr is None:
        return False
    ext = os.path.splitext(chemin_image)[1] or ".png"
    try:
        ok, buf = cv2.imencode(ext, image_bgr)
        if not ok:
            return False
        buf.tofile(chemin_image)
        return True
    except Exception:
        return bool(cv2.imwrite(chemin_image, image_bgr))


def _executer_pipe_ffmpeg(cmd, w, h, pas_sec_fallback=2.0, stop_event=None):
    taille_frame = w * h * 3
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        bufsize=taille_frame * 4,
    )

    pts_queue = queue.Queue()
    erreurs_stderr = []
    re_pts = re.compile(r"pts_time:\s*([0-9]+(?:\.[0-9]+)?)")

    def lecteur_stderr():
        try:
            for raw_line in proc.stderr:
                ligne = raw_line.decode("utf-8", errors="replace").strip()
                if not ligne:
                    continue
                if "Parsed_showinfo" in ligne and "pts_time:" in ligne:
                    m = re_pts.search(ligne)
                    pts_queue.put(float(m.group(1)) if m else None)
                else:
                    erreurs_stderr.append(ligne)
                    if len(erreurs_stderr) > 30:
                        erreurs_stderr.pop(0)
        except Exception:
            pass
        finally:
            pts_queue.put("EOF")

    t_err = threading.Thread(target=lecteur_stderr, daemon=True)
    t_err.start()

    dernier_pts = 0.0
    frames_lues = 0
    interrompu = False
    try:
        while True:
            if stop_event is not None and stop_event.is_set():
                interrompu = True
                break

            brut = lire_exactement(proc.stdout, taille_frame)
            if brut is None:
                break

            try:
                pts_val = pts_queue.get(timeout=5.0)
            except queue.Empty:
                pts_val = None

            if pts_val == "EOF":
                pts_val = None

            if pts_val is not None:
                dernier_pts = pts_val
            else:
                dernier_pts += pas_sec_fallback

            frames_lues += 1
            frame = np.frombuffer(brut, dtype=np.uint8).reshape((h, w, 3))
            yield dernier_pts, frame
    finally:
        try:
            if proc.stdout:
                proc.stdout.close()
        except Exception:
            pass
        if interrompu and proc.poll() is None:
            try:
                proc.terminate()
            except Exception:
                pass
        try:
            proc.wait(timeout=5)
        except Exception:
            try:
                proc.terminate()
                proc.wait(timeout=3)
            except Exception:
                try:
                    proc.kill()
                    proc.wait(timeout=3)
                except Exception:
                    pass
        t_err.join(timeout=2)
        try:
            if proc.stderr:
                proc.stderr.close()
        except Exception:
            pass

        if not interrompu and (frames_lues == 0 or (proc.returncode not in (0, None))):
            extrait = " | ".join(erreurs_stderr[-8:]) if erreurs_stderr else "(no stderr output)"
            logger.error(
                f"[FFmpeg] Exit code={proc.returncode}, frames={frames_lues} | "
                f"Command: {' '.join(cmd)} | Details: {extrait}"
            )


def iterer_keyframes_roi(chemin_video, roi, infos_video=None, deep_scan_sec=0.0, stop_event=None, ffmpeg_threads=2):
    """
    Si deep_scan_sec <= 0 : extrait uniquement les keyframes (-skip_frame nokey, ultra rapide).
    Si deep_scan_sec > 0  : extrait 1 frame toutes les `deep_scan_sec` secondes (utile si
                            un écran de chargement VS de 5s tombe entre deux keyframes YouTube de 6s).
    """
    if infos_video is None:
        infos_video = obtenir_infos_video(chemin_video)
    width, height, duration = infos_video
    x, y, w, h = calculer_crop_pixels(width, height, roi)
    fps_flag = detecter_option_fps_mode()
    nb_threads = max(1, int(ffmpeg_threads or 2))

    if deep_scan_sec and float(deep_scan_sec) > 0:
        pas = float(deep_scan_sec)
        logger.info(
            f"[FFmpeg] Deep-scan (1 frame / {pas:.1f}s, threads={nb_threads}) | {width}x{height} ({formater_timecode(duration)}), "
            f"ROI crop={w}x{h}+{x}+{y}"
        )
        cmd_deep = [
            "ffmpeg",
            "-hide_banner",
            "-loglevel", "info",
            "-threads", str(nb_threads),
            "-i", chemin_video,
            "-map", "0:v:0",
            "-vf", f"fps=1/{pas},crop={w}:{h}:{x}:{y},showinfo",
            "-f", "rawvideo",
            "-pix_fmt", "bgr24",
            "pipe:1",
        ]
        for pts, frame in _executer_pipe_ffmpeg(cmd_deep, w, h, pas_sec_fallback=pas, stop_event=stop_event):
            yield pts, frame, duration
        return

    logger.info(
        f"[FFmpeg] Video {width}x{height} ({formater_timecode(duration)}), "
        f"ROI crop={w}x{h}+{x}+{y}, sync={' '.join(fps_flag)}, threads={nb_threads}"
    )

    cmd_rapide = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel", "info",
        "-threads", str(nb_threads),
        "-skip_frame", "nokey",
        "-i", chemin_video,
        "-map", "0:v:0",
        "-vf", f"crop={w}:{h}:{x}:{y},showinfo",
        *fps_flag,
        "-f", "rawvideo",
        "-pix_fmt", "bgr24",
        "pipe:1",
    ]

    nb = 0
    for pts, frame in _executer_pipe_ffmpeg(cmd_rapide, w, h, stop_event=stop_event):
        nb += 1
        yield pts, frame, duration

    if nb == 0 and not (stop_event is not None and stop_event.is_set()):
        logger.warning("[FFmpeg] 0 keyframes received with -skip_frame nokey. Falling back to select filter...")
        cmd_repli = [
            "ffmpeg",
            "-hide_banner",
            "-loglevel", "info",
            "-threads", str(nb_threads),
            "-i", chemin_video,
            "-map", "0:v:0",
            "-vf", f"select=eq(pict_type\\,I),crop={w}:{h}:{x}:{y},showinfo",
            *fps_flag,
            "-f", "rawvideo",
            "-pix_fmt", "bgr24",
            "pipe:1",
        ]
        for pts, frame in _executer_pipe_ffmpeg(cmd_repli, w, h, stop_event=stop_event):
            yield pts, frame, duration


def formater_chapitres_youtube(chapitres, detecteur, format_affichage="ko_en", label_debut="Queue"):
    if not chapitres:
        return [], ""

    def _libelle(ch):
        nom = detecteur.formater_nom_map(
            ch["map_id"],
            format_affichage,
            nom_brut_fallback=ch.get("nom_brut", ""),
        )
        if ch.get("annulee"):
            nom = f"{nom} [Cancelled]"
        return nom

    entrees = []
    if chapitres[0]["timestamp"] >= 10.0:
        entrees.append((0, label_debut))
        depart_idx = 0
    else:
        entrees.append((0, _libelle(chapitres[0])))
        depart_idx = 1

    for ch in chapitres[depart_idx:]:
        sec = int(round(ch["timestamp"]))
        if entrees and (sec - entrees[-1][0]) < 10:
            continue
        entrees.append((sec, _libelle(ch)))

    lignes = [f"{formater_timecode(sec)} {nom}" for sec, nom in entrees]
    return lignes, "\n".join(lignes)


def _profil_compatible_date(profil, date_vod):
    """Vérifie si un profil ROI est applicable à `date_vod` ('YYYY-MM-DD') via ses bornes `date_min` / `date_max`."""
    if not date_vod:
        return True
    d_min = str(profil.get("date_min") or "").strip()
    d_max = str(profil.get("date_max") or "").strip()
    if d_min and date_vod < d_min:
        return False
    if d_max and date_vod > d_max:
        return False
    return True


def obtenir_profils_roi(dico, profil_roi="auto", roi_override=None, date_vod=None):
    """
    Construit la liste ordonnée des profils ROI à exécuter.
    En mode 'auto' ou 'auto_live', filtre automatiquement les profils selon la date de la VOD
    (`date_min` / `date_max` définies dans `ow2_maps.json`, ex: `ban_top_right` dès le 2025-06-24).
    """
    if roi_override is not None:
        return [{
            "nom": "custom_roi",
            "roi": roi_override,
            "type_tags": "modes",
            "utiliser_filtre_mouvement": True,
        }]

    profils = dico.get("profils_roi")
    if not profils:
        profils = [{
            "nom": "ban_top_right",
            "roi": dico.get("roi_defaut", {"x1": 0.70, "y1": 0.028, "x2": 0.998, "y2": 0.155}),
            "type_tags": "modes",
            "utiliser_filtre_mouvement": True,
        }]

    if profil_roi == "auto_live":
        # Cascade rapide pour les lives : évite la passe legacy tab_top_left
        live_filtres = [p for p in profils if p.get("nom") in ("ban_top_right", "vs_bottom_right")]
        candidats = live_filtres or profils[:2]
        if date_vod:
            compat = [p for p in candidats if _profil_compatible_date(p, date_vod)]
            if compat:
                return compat
        return candidats

    if profil_roi and profil_roi != "auto":
        filtres = [p for p in profils if p.get("nom") == profil_roi]
        if not filtres:
            noms = ", ".join(p.get("nom", "?") for p in profils)
            raise ValueError(f"Unknown ROI profile '{profil_roi}'. Available profiles: {noms}")
        return filtres

    if date_vod:
        compat = [p for p in profils if _profil_compatible_date(p, date_vod)]
        if compat:
            return compat

    return list(profils)


CLES_SURCHARGE_PROFIL = (
    "intervalle_min_sec",
    "min_ratio_sombre",
    "min_ratio_blanc",
    "max_ratio_blanc",
    "confirmations_min",
    "score_confirmation_immediate",
    "utiliser_filtre_mouvement",
    "prefiltre_mode",
    "logo_split_ratio",
    "min_ratio_logo_orange",
    "min_ratio_logo_blanc",
    "text_max_ratio",
    "score_min_logo_confirme",
)


def _fusionner_params_profil(dico, profil):
    """Fusionne parametres_detection globaux et surcharges propres à un profil ROI."""
    params = dict(dico.get("parametres_detection", {}))
    for cle in CLES_SURCHARGE_PROFIL:
        if cle in profil:
            params[cle] = profil[cle]
    return params


def _analyser_video_avec_profil(
    chemin_video,
    infos_video,
    dico,
    profil,
    ocr,
    lang,
    format_affichage,
    dossier_debug=None,
    afficher_progression=True,
    deep_scan_sec=0.0,
    stop_event=None,
    on_progress=None,
):
    t0 = time.time()
    nom_profil = profil.get("nom", "default")
    roi = profil["roi"]
    type_tags = profil.get("type_tags", "modes")

    params = _fusionner_params_profil(dico, profil)
    prefiltre_mode = str(params.get("prefiltre_mode", "sombre_blanc"))

    utiliser_filtre_mvt = bool(params.get("utiliser_filtre_mouvement", True))
    intervalle_min = float(params.get("intervalle_min_sec", 3.0))
    ratio_sombre_menu = float(params.get("ratio_sombre_ecran_menu", 0.85))
    diff_max_stabilite = float(params.get("diff_max_stabilite_ecran", 14.0))
    diff_max_menu_sombre = float(params.get("diff_max_stabilite_menu_sombre", 32.0))
    diff_min_nouvel_ocr = float(params.get("diff_min_nouvel_ocr", 3.5))
    max_essais_statique = int(params.get("max_essais_ecran_statique", 2))
    label_debut = str(params.get("label_debut", "Queue"))

    detecteur = DetecteurMapOW2(dico, lang=lang, type_tags=type_tags)
    detecteur.params = params
    machine = MachineEtatsChapitres(params)

    if dossier_debug:
        os.makedirs(dossier_debug, exist_ok=True)

    keyframes_lues = 0
    appels_ocr = 0
    rejets_mouvement = 0
    rejets_statique_deja_lu = 0
    dernier_ts_traite = -999.0
    frame_precedente = None
    derniere_frame_ocr = None
    essais_ecran_statique = 0
    ecran_statique_confirme = False
    dernier_prog_ts = 0.0
    dernier_cb_ts = 0.0
    duree_video = infos_video[2]

    def _notifier_progression(pts_courant, duree_courante, forcer=False):
        nonlocal dernier_cb_ts
        if on_progress is None:
            return
        maintenant = time.time()
        if not forcer and (maintenant - dernier_cb_ts) < 2.0:
            return
        dernier_cb_ts = maintenant
        pct_val = min(100.0, (pts_courant / duree_courante) * 100.0) if duree_courante > 0 else 0.0
        try:
            on_progress({
                "profil": nom_profil,
                "pct": round(pct_val, 1),
                "pts": round(float(pts_courant), 1),
                "duree": round(float(duree_courante), 1),
                "keyframes": keyframes_lues,
                "appels_ocr": appels_ocr,
                "maps": len(machine.chapitres),
            })
        except Exception:
            pass

    logger.info(f"[Profile '{nom_profil}'] Starting analysis ({profil.get('description', type_tags)})...")
    _notifier_progression(0.0, duree_video, forcer=True)

    ffmpeg_threads = int(params.get("ffmpeg_threads", params.get("ocr_threads", 2)))
    for pts, frame, duree_totale in iterer_keyframes_roi(
        chemin_video,
        roi,
        infos_video=infos_video,
        deep_scan_sec=deep_scan_sec,
        stop_event=stop_event,
        ffmpeg_threads=ffmpeg_threads,
    ):
        duree_video = duree_totale
        keyframes_lues += 1

        if (pts - dernier_ts_traite) < intervalle_min:
            continue
        dernier_ts_traite = pts

        _notifier_progression(pts, duree_totale, forcer=False)

        if afficher_progression and (time.time() - dernier_prog_ts) >= 5.0 and duree_totale > 0:
            pct = min(100.0, (pts / duree_totale) * 100.0)
            logger.info(
                f"[Scan:{nom_profil}] {pct:5.1f}% ({formater_timecode(pts)} / {formater_timecode(duree_totale)}) "
                f"| frames={keyframes_lues} | OCR={appels_ocr} | maps={len(machine.chapitres)}"
            )
            dernier_prog_ts = time.time()

        prev = frame_precedente
        frame_precedente = frame.copy()

        if prefiltre_mode == "ow_logo_vs":
            passe_pre, frame_ocr, _ = calculer_prefiltre_ow_logo_vs(frame, params)
            dark_ratio = 0.0
        else:
            passe_pre, dark_ratio, _ = calculer_stats_prefiltre_roi(frame, params)
            frame_ocr = frame

        if not passe_pre:
            continue

        if utiliser_filtre_mvt and prev is not None:
            diff_prev = difference_moyenne_frames(frame, prev)
            seuil_mvt = diff_max_menu_sombre if dark_ratio >= ratio_sombre_menu else diff_max_stabilite
            if diff_prev > seuil_mvt:
                rejets_mouvement += 1
                continue

        est_meme_ecran_statique = False
        if derniere_frame_ocr is not None:
            diff_last = difference_moyenne_frames(frame_ocr, derniere_frame_ocr)
            if diff_last < diff_min_nouvel_ocr:
                est_meme_ecran_statique = True
                if not machine.a_candidat_en_attente and (
                    ecran_statique_confirme or essais_ecran_statique >= max_essais_statique
                ):
                    rejets_statique_deja_lu += 1
                    continue

        if est_meme_ecran_statique:
            essais_ecran_statique += 1
        else:
            essais_ecran_statique = 1
            ecran_statique_confirme = False

        appels_ocr += 1
        derniere_frame_ocr = frame_ocr.copy()
        detections = ocr.lire_image(frame_ocr)
        match = detecteur.identifier_map(detections, prefiltre_logo_ok=(prefiltre_mode == "ow_logo_vs"))

        if not match and prefiltre_mode == "ow_logo_vs" and detections:
            brut_miss = " | ".join(t for t, _ in detections[:4])
            logger.debug(f"[OCR-miss:{nom_profil}] {formater_timecode(pts)} -> '{brut_miss}'")
        if match:
            nouveau = machine.ajouter_detection(pts, match)
            if nouveau:
                ecran_statique_confirme = True
                nom_fmt = detecteur.formater_nom_map(
                    nouveau["map_id"],
                    format_affichage,
                    nom_brut_fallback=nouveau.get("nom_brut", ""),
                )
                if nouveau.get("inconnue"):
                    logger.warning(
                        f"[Unknown map?] {formater_timecode(nouveau['timestamp'])} -> '{nom_fmt}' "
                        f"(mode={nouveau.get('mode_detecte')}, ocr='{nouveau['texte_brut']}') — "
                        f"run --sync-maps or add it to ow2_maps.json."
                    )
                else:
                    logger.info(
                        f"[Map detected:{nom_profil}] {formater_timecode(nouveau['timestamp'])} -> {nom_fmt} "
                        f"(score={nouveau['score']}, tag_ok={nouveau['mode_confirme']}, ocr='{nouveau['texte_brut']}')"
                    )
                if dossier_debug and cv2 is not None:
                    tc_safe = formater_timecode(nouveau["timestamp"]).replace(":", "-")
                    id_safe = re.sub(r"[^a-zA-Z0-9_-]+", "_", nouveau["map_id"])
                    nom_img = f"{nom_profil}_{tc_safe}_{id_safe}.png"
                    _ecrire_image_unicode(os.path.join(dossier_debug, nom_img), frame)
                _notifier_progression(pts, duree_video, forcer=True)

    _notifier_progression(duree_video, duree_video, forcer=True)
    chapitres_finaux = machine.post_traiter_chapitres(duree_video)
    lignes, bloc_texte = formater_chapitres_youtube(
        chapitres_finaux,
        detecteur,
        format_affichage=format_affichage,
        label_debut=label_debut,
    )

    stats = {
        "profil_utilise": nom_profil,
        "duree_video_sec": round(duree_video, 1),
        "temps_analyse_sec": round(time.time() - t0, 1),
        "keyframes_lues": keyframes_lues,
        "appels_ocr": appels_ocr,
        "rejets_mouvement": rejets_mouvement,
        "rejets_statique": rejets_statique_deja_lu,
        "maps_detectees": len(chapitres_finaux),
    }

    return {
        "chapitres": chapitres_finaux,
        "lignes": lignes,
        "bloc_texte": bloc_texte,
        "stats": stats,
    }


def detecter_chapitres_video(
    chemin_video,
    lang="ko",
    format_affichage="ko_en",
    roi_override=None,
    chemin_maps=FICHIER_MAPS_DEFAUT,
    dossier_debug=None,
    moteur_ocr=None,
    afficher_progression=True,
    profil_roi="auto",
    deep_scan_sec=0.0,
    stop_event=None,
    on_progress=None,
    date_vod=None,
):
    """
    Pipeline multi-ROI en cascade avec sélection intelligente par date :
    - Si `date_vod` ('YYYY-MM-DD') est fournie ou déduite du nom de fichier, les profils hors plage
      (ex: `ban_top_right` avant le 2025-06-24) sont automatiquement ignorés en mode `auto`/`auto_live`.
    - Enchaîne les profils compatibles jusqu'à atteindre `min_maps_arret_cascade`.
    """
    t_total = time.time()
    dico = charger_dictionnaire_maps(chemin_maps)
    params_glob = dico.get("parametres_detection", {})
    ocr_threads = int(params_glob.get("ocr_threads", 2))
    min_maps_arret = int(params_glob.get("min_maps_arret_cascade", 2))

    if not date_vod and _extraire_date_vod_commun is not None:
        date_vod = _extraire_date_vod_commun(nom_fichier=os.path.basename(str(chemin_video)))

    infos_video = obtenir_infos_video(chemin_video)
    ocr = moteur_ocr or MoteurOCR(lang=lang, num_threads=ocr_threads)
    profils = obtenir_profils_roi(dico, profil_roi=profil_roi, roi_override=roi_override, date_vod=date_vod)
    noms_cascade = [p.get("nom", "?") for p in profils]
    if profil_roi in ("auto", "auto_live"):
        logger.info(
            f"[ROI auto-select] VOD date={date_vod or 'unknown'} | Mode={profil_roi} "
            f"-> cascade: {' -> '.join(noms_cascade)}"
        )

    meilleur_resultat = None
    total_ocr = 0

    for idx, profil in enumerate(profils):
        if stop_event is not None and stop_event.is_set():
            break
        res = _analyser_video_avec_profil(
            chemin_video=chemin_video,
            infos_video=infos_video,
            dico=dico,
            profil=profil,
            ocr=ocr,
            lang=lang,
            format_affichage=format_affichage,
            dossier_debug=dossier_debug,
            afficher_progression=afficher_progression,
            deep_scan_sec=deep_scan_sec,
            stop_event=stop_event,
            on_progress=on_progress,
        )
        total_ocr += res["stats"]["appels_ocr"]

        if meilleur_resultat is None or len(res["chapitres"]) > len(meilleur_resultat["chapitres"]):
            meilleur_resultat = res

        if len(res["chapitres"]) >= min_maps_arret or (stop_event is not None and stop_event.is_set()):
            break

        if idx + 1 < len(profils):
            prochain = profils[idx + 1].get("nom", "next")
            logger.info(
                f"[ROI cascade] Only {len(res['chapitres'])} map(s) found with "
                f"'{profil.get('nom')}' -> switching automatically to '{prochain}'..."
            )

    if meilleur_resultat is not None:
        meilleur_resultat["stats"]["temps_total_sec"] = round(time.time() - t_total, 1)
        meilleur_resultat["stats"]["appels_ocr_total"] = total_ocr
        meilleur_resultat["stats"]["date_vod"] = date_vod
        meilleur_resultat["stats"]["cascade_profils"] = noms_cascade

    return meilleur_resultat


def analyser_image_unique(chemin_image, lang="ko", format_affichage="ko_en", roi_override=None,
                          chemin_maps=FICHIER_MAPS_DEFAUT, dossier_debug=None, profil_roi="auto",
                          date_vod=None):
    """
    Analyse une capture d'écran unique.
    En mode `profil_roi='auto'`, teste automatiquement tous les profils ROI compatibles dans l'ordre
    (< 1 s sur une seule image) et retourne le profil gagnant (map détectée > pré-filtre OK > premier profil).
    """
    if cv2 is None:
        raise RuntimeError("opencv-python-headless is required (pip install -r requirements_chapitres.txt).")

    dico = charger_dictionnaire_maps(chemin_maps)
    if not date_vod and _extraire_date_vod_commun is not None:
        date_vod = _extraire_date_vod_commun(nom_fichier=os.path.basename(str(chemin_image)))
    profils = obtenir_profils_roi(dico, profil_roi=profil_roi, roi_override=roi_override, date_vod=date_vod)

    img = _lire_image_unicode(chemin_image)
    if img is None:
        raise RuntimeError(f"Unable to read image: {chemin_image}")

    h_img, w_img = img.shape[:2]
    ocr_threads = int(dico.get("parametres_detection", {}).get("ocr_threads", 2))
    moteur = MoteurOCR(lang=lang, num_threads=ocr_threads)

    meilleur = None
    meilleur_crop = None
    profils_testes = []

    for profil in profils:
        roi = profil["roi"]
        params = _fusionner_params_profil(dico, profil)
        x, y, w, h = calculer_crop_pixels(w_img, h_img, roi)
        crop = img[y:y + h, x:x + w]

        if str(params.get("prefiltre_mode", "sombre_blanc")) == "ow_logo_vs":
            prefiltre_ok, crop_ocr, extra_pre = calculer_prefiltre_ow_logo_vs(crop, params)
            dark_r = extra_pre.get("logo_orange", 0.0)
            white_r = extra_pre.get("txt_white", 0.0)
        else:
            prefiltre_ok, dark_r, white_r = calculer_stats_prefiltre_roi(crop, params)
            crop_ocr = crop

        detecteur = DetecteurMapOW2(dico, lang=lang, type_tags=profil.get("type_tags", "modes"))
        detecteur.params = params

        detections = moteur.lire_image(crop_ocr)
        match = detecteur.identifier_map(
            detections,
            prefiltre_logo_ok=(str(params.get("prefiltre_mode", "")) == "ow_logo_vs" and prefiltre_ok),
        )
        nom_formate = (
            detecteur.formater_nom_map(
                match["map_id"],
                format_affichage,
                nom_brut_fallback=match.get("nom_brut", ""),
            )
            if match else None
        )
        profils_testes.append({
            "profil": profil["nom"],
            "prefiltre_ok": bool(prefiltre_ok),
            "map": nom_formate,
            "score": match["score"] if match else 0.0,
        })

        candidat = {
            "image": chemin_image,
            "profil": profil["nom"],
            "resolution": f"{w_img}x{h_img}",
            "crop_pixels": {"x": x, "y": y, "w": w, "h": h},
            "prefiltre_ok": prefiltre_ok,
            "dark_ratio": round(dark_r, 3),
            "white_ratio": round(white_r, 4),
            "ocr_brut": detections,
            "match": match,
            "nom_formate": nom_formate,
            "date_vod": date_vod,
        }

        if match is not None:
            meilleur = candidat
            meilleur_crop = crop_ocr
            break
        if meilleur is None or (prefiltre_ok and not meilleur["prefiltre_ok"]):
            meilleur = candidat
            meilleur_crop = crop_ocr

    meilleur["profils_testes"] = profils_testes

    if dossier_debug and meilleur_crop is not None:
        os.makedirs(dossier_debug, exist_ok=True)
        base = os.path.splitext(os.path.basename(chemin_image))[0]
        _ecrire_image_unicode(os.path.join(dossier_debug, f"{base}_{meilleur['profil']}_crop.png"), meilleur_crop)

    return meilleur


# ==============================================================================
# 6. CLI AUTONOME POUR TESTS RAPIDES (VIDÉO LOCALE, IMAGE OU SYNC MAPS)
# ==============================================================================

def main_cli():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )

    parser = argparse.ArgumentParser(
        description="Automatic Overwatch 2 chapter detection (multi-ROI + CPU RapidOCR)."
    )
    groupe = parser.add_mutually_exclusive_group(required=True)
    groupe.add_argument("--video", help="Path to a local VOD (.mp4, .mkv)")
    groupe.add_argument("--image", help="Path to a screenshot (.jpg, .png) for ROI calibration")
    groupe.add_argument("--sync-maps", action="store_true",
                        help="Sync ow2_maps.json with OverFast API to add new OW2 maps")

    parser.add_argument("--lang", choices=["ko", "fr_en"], default="ko",
                        help="OCR model: 'ko' (Korean) or 'fr_en' (French/English)")
    parser.add_argument("--format", dest="format_affichage", choices=["ko_en", "en", "fr_en"], default=None,
                        help="Chapter format: 'ko_en' (네팔 (Nepal)) or 'en' (Nepal)")
    parser.add_argument("--profil", default="auto",
                        help="ROI profile: 'auto' (cascade), 'ban_top_right', 'vs_bottom_right', or 'tab_top_left'")
    parser.add_argument("--deep-scan", type=float, default=0.0,
                        help="Fixed sampling interval in seconds (e.g. 2.5 for legacy 720p VODs)")
    parser.add_argument("--roi", default=None,
                        help="Manual relative ROI override 'x1,y1,x2,y2'")
    parser.add_argument("--maps-json", default=FICHIER_MAPS_DEFAUT,
                        help="Path to ow2_maps.json")
    parser.add_argument("--debug-crops", default=None,
                        help="Directory to save detected ROI crop thumbnails for visual verification")

    args = parser.parse_args()

    if args.sync_maps:
        ajoutees = synchroniser_maps_overfast(args.maps_json)
        if ajoutees:
            print("New maps added (fill in the 'ko' field if needed):")
            for m in ajoutees:
                print(f" - {m['en']} (mode={m['mode']}, id={m['id']})")
        return

    fmt = args.format_affichage or ("ko_en" if args.lang == "ko" else "en")
    roi_ov = parser_roi_str(args.roi) if args.roi else None

    if args.image:
        profil_img = "ban_top_right" if args.profil == "auto" else args.profil
        res = analyser_image_unique(
            args.image,
            lang=args.lang,
            format_affichage=fmt,
            roi_override=roi_ov,
            chemin_maps=args.maps_json,
            dossier_debug=args.debug_crops,
            profil_roi=profil_img,
        )
        print(json.dumps(res, indent=2, ensure_ascii=False))
        return

    res = detecter_chapitres_video(
        args.video,
        lang=args.lang,
        format_affichage=fmt,
        roi_override=roi_ov,
        chemin_maps=args.maps_json,
        dossier_debug=args.debug_crops,
        profil_roi=args.profil,
        deep_scan_sec=args.deep_scan,
    )
    print("\n================ CHAPTER DETECTION RESULT ================")
    if res["bloc_texte"]:
        print(res["bloc_texte"])
    else:
        print("(No map detected)")
    print("==========================================================")
    print("Stats:", json.dumps(res["stats"], ensure_ascii=False))


if __name__ == "__main__":
    main_cli()
