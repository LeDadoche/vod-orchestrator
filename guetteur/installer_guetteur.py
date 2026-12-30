"""Installe le guetteur Twitch sur un routeur GL.iNet / OpenWrt, depuis le PC.

    python installer_guetteur.py                 installe ou met a jour
    python installer_guetteur.py --statut        montre l'etat du guetteur
    python installer_guetteur.py --desinstaller  retire tout

Lit les identifiants Twitch dans secrets.json et les chaines Twitch dans
streamers.json. Les envoie au routeur par SSH, sans fichier temporaire.
ssh demande lui-meme le mot de passe du routeur : ce script ne le voit pas.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import urllib.request
from urllib.parse import urlparse

ICI = os.path.dirname(os.path.abspath(__file__))

DESINSTALLER = r"""
crontab -l 2>/dev/null | grep -vF '/etc/guetteur/guetteur.sh' | crontab -
/etc/init.d/cron restart
[ -f /etc/sysupgrade.conf ] && sed -i '\#^/etc/guetteur/$#d' /etc/sysupgrade.conf
[ -L /www/guetteur ] && rm /www/guetteur
rm -rf /etc/guetteur /tmp/guetteur
echo "Guetteur retire."
"""

STATUT = r"""
[ -x /etc/guetteur/guetteur.sh ] || { echo "Le guetteur n'est pas installe."; exit 1; }
crontab -l 2>/dev/null | grep -qF /etc/guetteur/guetteur.sh && echo "Tache programmee : oui" || echo "Tache programmee : NON"
if [ -f /tmp/guetteur/dernier_succes ]; then
    echo "Derniere reponse de Twitch : il y a $(( $(date +%s) - $(cat /tmp/guetteur/dernier_succes) )) secondes"
else
    echo "Derniere reponse de Twitch : aucune depuis le demarrage"
fi
echo "Lives notes (chaine, identifiant, debut, en direct) :"
cut -f 1,2,3,5 /tmp/guetteur/etat.tsv
"""

INSTALLER = r"""
for o in curl jsonfilter awk crontab; do
    command -v $o >/dev/null || { echo "ARRET : '$o' manque sur le routeur. Rien n'a ete installe."; exit 1; }
done
[ -d /www ] || { echo "ARRET : dossier /www introuvable. Rien n'a ete installe."; exit 1; }
if [ -e /www/guetteur ] && [ ! -L /www/guetteur ]; then
    echo "ARRET : /www/guetteur existe deja et ne vient pas du guetteur."; exit 1
fi
umask 077
NEUF=1; [ -d /etc/guetteur ] && NEUF=0
mkdir -p /etc/guetteur
cat > /etc/guetteur/guetteur.conf <<'FIN_CONF'
@CONF@
FIN_CONF
cat > /etc/guetteur/guetteur.sh <<'FIN_SCRIPT'
@SCRIPT@
FIN_SCRIPT
chmod 700 /etc/guetteur /etc/guetteur/guetteur.sh
chmod 600 /etc/guetteur/guetteur.conf
rm -f /tmp/guetteur/jeton /tmp/guetteur/liste_appli /etc/guetteur/chaines
# Ce PC, retrouve ensuite par son adresse materielle meme si son adresse IP change.
PC_IP=$(echo "${SSH_CONNECTION:-$SSH_CLIENT}" | awk '{ sub(/^::ffff:/, "", $1); if ($1 ~ /^[0-9.]+$/) print $1 }')
PC_MAC=$(awk -v ip="$PC_IP" '$1 == ip { print tolower($4) }' /proc/net/arp | head -n 1)
printf "PC_IP='%s'\nPC_MAC='%s'\n" "$PC_IP" "$PC_MAC" >> /etc/guetteur/guetteur.conf
if ! /etc/guetteur/guetteur.sh </dev/null; then
    echo "ARRET : le premier essai a echoue, la tache n'est pas programmee."
    [ $NEUF = 1 ] && rm -rf /etc/guetteur /tmp/guetteur /www/guetteur
    exit 1
fi
( crontab -l 2>/dev/null | grep -vF '/etc/guetteur/guetteur.sh'; echo '*/2 * * * * /etc/guetteur/guetteur.sh >/dev/null 2>&1' ) | crontab -
if ! crontab -l 2>/dev/null | grep -qF /etc/guetteur/guetteur.sh; then
    echo "ARRET : impossible d'ajouter la tache programmee."; exit 1
fi
/etc/init.d/cron enable
/etc/init.d/cron restart
touch /etc/sysupgrade.conf
for f in /etc/guetteur/ /etc/crontabs/root; do
    grep -qxF $f /etc/sysupgrade.conf || echo $f >> /etc/sysupgrade.conf
done
echo "Guetteur installe, un passage toutes les 2 minutes."
if [ -f /tmp/guetteur/liste_appli ]; then
    echo "Liste des chaines : le routeur la lit bien dans l'appli."
else
    echo "ATTENTION : le routeur n'arrive pas a lire la liste des chaines dans l'appli. Est-elle bien demarree ?"
fi
"""


def lire_json(chemin):
    with open(chemin, encoding="utf-8-sig") as f:
        return json.load(f)


def preparer(dossier):
    secrets = lire_json(os.path.join(dossier, "secrets.json"))
    cid = str(secrets.get("twitch_client_id") or "").strip()
    sec = str(secrets.get("twitch_client_secret") or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9]+", cid) or not re.fullmatch(r"[A-Za-z0-9]+", sec):
        sys.exit("Identifiants Twitch absents ou inattendus dans secrets.json.")
    chaines = []
    donnees = lire_json(os.path.join(dossier, "streamers.json"))
    for s in donnees.get("streamers", []) if isinstance(donnees, dict) else donnees:
        if str(s.get("plateforme", "")).lower() != "twitch":
            continue
        login = str(s.get("id_ou_url") or "").strip().lower()
        if not re.fullmatch(r"[a-z0-9_]{1,25}", login):
            print(f"Chaine ignoree, nom Twitch inattendu : {login}")
        elif login not in chaines:
            chaines.append(login)
    if not chaines:
        sys.exit("Aucune chaine Twitch dans streamers.json.")
    if len(chaines) > 100:
        sys.exit("Plus de 100 chaines Twitch : non pris en charge.")
    try:
        port = int(lire_json(os.path.join(dossier, "config.json")).get("web_ui_port") or 8080)
    except (OSError, ValueError, TypeError):
        port = 8080
    conf = f"CLIENT_ID='{cid}'\nCLIENT_SECRET='{sec}'\nCHAINES='{' '.join(chaines)}'\nPC_PORT='{port}'"
    with open(os.path.join(ICI, "guetteur.sh"), encoding="utf-8") as f:
        script = f.read().replace("\r\n", "\n").rstrip("\n")
    return INSTALLER.replace("@SCRIPT@", script).replace("@CONF@", conf), chaines


def routeur_connu(dossier):
    """Adresse du routeur, si l'appli a deja le guetteur parmi ses sources Twitch."""
    try:
        for s in lire_json(os.path.join(dossier, "config.json")).get("twitch_recovery_sources") or []:
            url = str(s.get("url") or "")
            if url.endswith("/guetteur/{login}.json"):
                return urlparse(url).hostname or ""
    except (OSError, ValueError, AttributeError):
        pass
    return ""


def par_ssh(routeur, texte):
    # Tout est dans une fonction : le shell lit le script entier avant de l'executer.
    corps = "principal() {\n" + texte.strip("\n") + "\n}\nprincipal\n"
    try:
        return subprocess.run(["ssh", f"root@{routeur}", "sh -s"], input=corps.encode("utf-8")).returncode
    except FileNotFoundError:
        sys.exit("La commande ssh est introuvable sur ce PC (Parametres > Fonctionnalites facultatives > Client OpenSSH).")


def verifier(routeur, chaine):
    url = f"http://{routeur}/guetteur/{chaine}.json"
    try:
        ouvreur = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with ouvreur.open(url, timeout=10) as r:
            return isinstance(json.loads(r.read().decode("utf-8")), list), url
    except Exception as e:
        print(f"Detail : {e}")
        return False, url


def main():
    p = argparse.ArgumentParser(description="Guetteur Twitch pour routeur GL.iNet / OpenWrt")
    p.add_argument("--routeur", help="adresse du routeur (par defaut : celle deja reglee dans l'appli)")
    p.add_argument("--dossier", default=os.path.dirname(ICI), help="dossier de l'appli, avec secrets.json")
    p.add_argument("--statut", action="store_true")
    p.add_argument("--desinstaller", action="store_true")
    a = p.parse_args()
    if not (a.statut or a.desinstaller):
        texte, chaines = preparer(a.dossier)
    routeur = a.routeur or routeur_connu(a.dossier) or input("Adresse du routeur (celle de sa page d'administration) : ").strip()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]*", routeur):
        sys.exit("Adresse de routeur invalide.")
    if a.statut or a.desinstaller:
        sys.exit(par_ssh(routeur, DESINSTALLER if a.desinstaller else STATUT))

    print("Chaines suivies : " + ", ".join(chaines))
    print("Mot de passe demande ci-dessous : celui de la page d'administration du routeur.")
    if par_ssh(routeur, texte) != 0:
        sys.exit("Installation non terminee. Regarde le message ci-dessus.")
    ok, url = verifier(routeur, chaines[0])
    if not ok:
        sys.exit(f"Le guetteur tourne, mais ce PC n'arrive pas a lire {url}. L'appli ne pourra pas s'en servir en l'etat.")
    print("\nTout fonctionne. A ajouter dans l'appli, comme source Twitch :")
    print("  Nom  : Guetteur Flint 2")
    print(f"  URL  : http://{routeur}/guetteur/{{login}}.json")
    print("  Type : auto_json")


if __name__ == "__main__":
    main()
