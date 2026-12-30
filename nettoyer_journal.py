"""
Masque les URL de webhooks Discord déjà écrites dans logs/orchestrateur.log (et .log.1, .log.2...).

Arrêter l'orchestrateur, puis lancer depuis le dossier de l'application :
    python nettoyer_journal.py
Option : python nettoyer_journal.py <dossier_des_journaux>
Aucune URL n'est affichée et aucune copie de l'ancien journal n'est conservée.
"""

import glob
import os
import re
import sys

RE_WEBHOOK = re.compile(rb"(/api/(?:v\d+/)?webhooks/)(?!\*\*\*)[^\s\"'<>()]+", re.IGNORECASE)


def nettoyer_fichier(chemin):
    """Masque les webhooks d'un fichier (remplacement atomique) et retourne leur nombre."""
    with open(chemin, "rb") as f:
        contenu = f.read()
    propre, nb = RE_WEBHOOK.subn(rb"\1***", contenu)
    if nb:
        tmp = chemin + ".tmp"
        try:
            with open(tmp, "wb") as f:
                f.write(propre)
            os.replace(tmp, chemin)
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)
    return nb


def main(argv=None):
    args = sys.argv[1:] if argv is None else argv
    defaut = os.environ.get("ORCH_LOG_DIR") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")
    dossier = args[0] if args else defaut
    fichiers = sorted(glob.glob(os.path.join(glob.escape(dossier), "orchestrateur.log*")))
    if not fichiers:
        print(f"Aucun journal trouvé dans {dossier}")
        return 1
    code = 0
    for chemin in fichiers:
        try:
            print(f"{os.path.basename(chemin)} : {nettoyer_fichier(chemin)} URL masquée(s)")
        except OSError as e:
            print(f"{os.path.basename(chemin)} : échec ({type(e).__name__}). Arrêter l'orchestrateur, puis relancer.")
            code = 1
    return code


if __name__ == "__main__":
    sys.exit(main())
