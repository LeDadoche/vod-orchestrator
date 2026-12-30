"""
Sauvegarde manuelle et chiffrée des secrets (AES-256 via 7-Zip), à part de la sauvegarde quotidienne.

Usage : python sauvegarde_secrets.py E:\\Sauvegardes_VOD
        (ou double-clic sur sauvegarde_secrets.bat)

- 7-Zip demande lui-même le mot de passe : il n'est ni enregistré, ni affiché, ni journalisé.
- Aucune copie en clair n'est écrite. Les noms des fichiers sont chiffrés aussi.
- Restauration : ouvrir l'archive .7z avec 7-Zip et remettre les fichiers dans le dossier de l'appli.
"""

import os
import shutil
import subprocess
import sys
from datetime import datetime

from backup_critique import DIR_SCRIPT, collecter_fichiers_critiques


def trouver_7zip():
    candidats = [
        os.path.join(os.environ.get(var, ""), "7-Zip", "7z.exe")
        for var in ("ProgramFiles", "ProgramW6432", "ProgramFiles(x86)")
        if os.environ.get(var)
    ]
    for c in candidats:
        if os.path.isfile(c):
            return c
    return shutil.which("7z")


def lister_secrets(chemins=None):
    return [
        src for src, arc in collecter_fichiers_critiques(chemins=chemins, inclure_secrets=True)
        if arc.startswith("secrets/")
    ]


def est_dans_dossier(chemin, dossier):
    chemin, dossier = (os.path.normcase(os.path.realpath(p)) for p in (chemin, dossier))
    try:
        return os.path.commonpath([chemin, dossier]) == dossier
    except ValueError:  # lecteurs Windows différents
        return False


def main():
    exe = trouver_7zip()
    if not exe:
        print("7-Zip est introuvable. Installez-le depuis https://www.7-zip.org puis relancez.")
        return 1

    if len(sys.argv) > 1:
        dest = sys.argv[1]
    else:
        dest = input("Dossier de destination (clé USB ou disque externe, ex. E:\\Sauvegardes_VOD) : ")
    dest = dest.strip().strip('"')
    if not dest:
        print("Aucune destination indiquée, rien n'a été fait.")
        return 1
    dest = os.path.abspath(dest)
    if est_dans_dossier(dest, DIR_SCRIPT):
        print("Choisissez une destination hors du dossier de l'appli.")
        return 1

    fichiers = lister_secrets()
    if not fichiers:
        print("Aucun fichier de secrets trouvé.")
        return 1

    os.makedirs(dest, exist_ok=True)
    archive = os.path.join(dest, f"orchestrateur_secrets_{datetime.now():%Y%m%d_%H%M%S}.7z")
    print("Fichiers à chiffrer : " + ", ".join(os.path.basename(f) for f in fichiers))
    print("7-Zip va demander un mot de passe, puis le redemander pour vérifier l'archive.")
    print("Notez-le dans un gestionnaire de mots de passe : sans lui, l'archive est irrécupérable.\n")

    # `-p` sans valeur : saisie masquée par 7-Zip, le mot de passe ne passe pas en argument
    if subprocess.call([exe, "a", "-t7z", "-mhe=on", "-p", archive, *fichiers]) != 0:
        print("\nÉCHEC : l'archive n'a pas été créée correctement.")
        return 1
    if subprocess.call([exe, "t", archive]) != 0:
        print(f"\nÉCHEC de la vérification (mauvais mot de passe ?). Supprimez {archive} et recommencez.")
        return 1

    print(f"\nArchive chiffrée et vérifiée : {archive}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
