#!/bin/sh
# Guetteur Twitch : note l'identifiant et l'heure de chaque live, meme si la VOD est cachee.
# Lance toutes les 2 minutes par cron. Ne touche ni au reseau, ni au pare-feu, ni au Wi-Fi.
# Un live n'est publie dans la liste qu'une fois termine, pour que l'appli ne
# telecharge jamais une VOD encore en cours.

umask 077
PATH=/usr/sbin:/usr/bin:/sbin:/bin:$PATH
BASE="${GUETTEUR_BASE:-/etc/guetteur}"
RUN="${GUETTEUR_RUN:-/tmp/guetteur}"
. "$BASE/guetteur.conf" || exit 1      # CLIENT_ID, CLIENT_SECRET, CHAINES, PC_IP, PC_MAC, PC_PORT
# La liste recue de l'appli remplace celle de l'installation.
[ -s "$BASE/chaines" ] && CHAINES=$(cat "$BASE/chaines")
OAUTH="${GUETTEUR_OAUTH:-https://id.twitch.tv/oauth2/token}"
LIEN="${GUETTEUR_LIEN:-/www/guetteur}"
BAUX="${GUETTEUR_BAUX:-/tmp/dhcp.leases}"
API="${GUETTEUR_API:-https://api.twitch.tv/helix/streams}"
GARDE_JOURS=60

ETAT="$RUN/etat.tsv"            # en memoire vive, reecrit a chaque passage
SAUVE="$BASE/etat.tsv"          # sur le stockage, ecrit seulement si besoin
WEB="$RUN/www"
REP="$RUN/reponse.$$"
COUR="$RUN/courant.$$"
NOUV="$RUN/nouveau.$$"
LISTE="$RUN/liste.$$"
trap 'rm -f "$REP" "$COUR" "$NOUV" "$LISTE"' EXIT

mkdir -p "$RUN" "$WEB" || exit 1
chmod 755 "$RUN" "$WEB"
# Une mise a jour du routeur efface ce lien : on le remet.
[ -e "$LIEN" ] || [ -L "$LIEN" ] || ln -s "$WEB" "$LIEN"
if [ ! -f "$ETAT" ]; then
    if [ -f "$SAUVE" ]; then cp "$SAUVE" "$ETAT"; else : > "$ETAT"; fi
fi

dire() {
    logger -t guetteur "$1" 2>/dev/null
    echo "$1"
}

# Les secrets passent par l'entree standard de curl, jamais par la ligne de commande.
nouveau_jeton() {
    printf 'url = "%s"\ndata = "client_id=%s&client_secret=%s&grant_type=client_credentials"\n' \
        "$OAUTH" "$CLIENT_ID" "$CLIENT_SECRET" |
        curl -s -m 15 -K - -o "$REP" || return 1
    JETON=$(jsonfilter -q -i "$REP" -e '@.access_token')
    [ -n "$JETON" ] || return 1
    printf '%s' "$JETON" > "$RUN/jeton"
}

interroger() {
    {
        printf 'url = "%s?first=100' "$API"
        for c in $CHAINES; do printf '&user_login=%s' "$c"; done
        printf '"\nheader = "Client-Id: %s"\nheader = "Authorization: Bearer %s"\n' "$CLIENT_ID" "$JETON"
    } | curl -s -m 15 -K - -o "$REP" -w '%{http_code}'
}

# L'appli donne la liste de ses chaines Twitch. PC eteint ou reponse douteuse : on garde la liste actuelle.
mettre_a_jour_chaines() {
    [ -n "$PC_IP$PC_MAC" ] || return
    IP=$(awk -v m="$PC_MAC" 'm != "" && tolower($2) == m { ip = $3 } END { print ip }' "$BAUX" 2>/dev/null)
    CODE=$(curl -s --connect-timeout 2 -m 5 --max-filesize 20000 -o "$LISTE" -w '%{http_code}' \
        "http://${IP:-$PC_IP}:$PC_PORT/api/watcher/channels" </dev/null)
    [ "$CODE" = 200 ] || return
    RECUES=$(jsonfilter -q -i "$LISTE" -e '@.chaines[*]' |
        awk '/^[a-z0-9_]+$/ && length($0) <= 25 && n < 100 && !vu[$0]++ { printf "%s%s", (n++ ? " " : ""), $0 }')
    [ -n "$RECUES" ] || return
    date +%s > "$RUN/liste_appli"
    [ "$RECUES" = "$CHAINES" ] && return
    printf '%s\n' "$RECUES" > "$BASE/chaines.tmp" && mv "$BASE/chaines.tmp" "$BASE/chaines" || return
    CHAINES="$RECUES"
    dire "Chaines suivies : $CHAINES"
}

publier() {
    for f in "$WEB"/*.json; do
        f="${f##*/}"; f="${f%.json}"
        case " $CHAINES _statut " in *" $f "*) ;; *) rm -f "$WEB/$f.json" ;; esac
    done
    for c in $CHAINES; do
        awk -F '\t' -v c="$c" '
            function jours(a, m, j,   e, y, d) {
                if (m <= 2) a--
                e = int(a / 400); y = a - e * 400
                d = int((153 * (m > 2 ? m - 3 : m + 9) + 2) / 5) + j - 1
                return e * 146097 + y * 365 + int(y / 4) - int(y / 100) + d - 719468
            }
            function epoch(s) {
                return jours(substr(s,1,4)+0, substr(s,6,2)+0, substr(s,9,2)+0) * 86400 \
                    + substr(s,12,2) * 3600 + substr(s,15,2) * 60 + substr(s,18,2)
            }
            BEGIN { printf "[" }
            $1 == c && $5 == 0 {
                t = $6; gsub(/\\/, "\\\\", t); gsub(/"/, "\\\"", t)
                d = $4 - epoch($3); if (d < 1) d = 1
                printf "%s{\"stream_id\":\"%s\",\"started_at\":\"%s\",\"duration\":%d,\"title\":\"%s\"}", \
                    (n++ ? "," : ""), $2, $3, d, t
            }
            END { print "]" }' "$ETAT" > "$WEB/.$c.$$" &&
            chmod 644 "$WEB/.$c.$$" && mv "$WEB/.$c.$$" "$WEB/$c.json"
    done
    # Lu par l'appli pour verifier que tout va bien. Un nom Twitch ne commence jamais par "_".
    printf '{"dernier_succes":%s,"liste_appli":%s,"chaines":["%s"]}\n' \
        "$(cat "$RUN/dernier_succes" 2>/dev/null || echo 0)" "$(cat "$RUN/liste_appli" 2>/dev/null || echo 0)" \
        "$(echo $CHAINES | sed 's/ /","/g')" > "$WEB/.statut.$$" &&
        chmod 644 "$WEB/.statut.$$" && mv "$WEB/.statut.$$" "$WEB/_statut.json"
}

# Apres un redemarrage, la liste est resservie tout de suite, meme si Twitch ne repond pas.
publier

MAINT=$(date +%s)
[ "$MAINT" -gt 1798000000 ] || { dire "Horloge pas encore reglee, passage ignore."; exit 1; }

# Toutes les 10 minutes, ou tant que l'appli n'a pas repondu depuis le demarrage.
if [ ! -f "$RUN/liste_appli" ] || [ $((MAINT / 120 % 5)) -eq 0 ]; then mettre_a_jour_chaines; fi

JETON=$(cat "$RUN/jeton" 2>/dev/null)
[ -n "$JETON" ] || nouveau_jeton || { dire "Twitch refuse les identifiants ou ne repond pas."; exit 1; }
CODE=$(interroger)
if [ "$CODE" = 401 ]; then
    nouveau_jeton || { dire "Renouvellement du jeton Twitch impossible."; exit 1; }
    CODE=$(interroger)
fi
# En cas d'echec, on ne conclut surtout pas que les lives sont termines.
if [ "$CODE" != 200 ] || [ "$(jsonfilter -q -i "$REP" -t '@.data')" != array ]; then
    dire "Reponse Twitch inutilisable (HTTP $CODE)."
    exit 1
fi

: > "$COUR"
for c in $CHAINES; do
    F="@.data[@.user_login='$c' && @.type='live']"
    ID=$(jsonfilter -q -i "$REP" -e "$F.id" | head -n 1 | tr -cd '0-9')
    DEBUT=$(jsonfilter -q -i "$REP" -e "$F.started_at" | head -n 1 | tr -cd '0-9TZ:-')
    TITRE=$(jsonfilter -q -i "$REP" -e "$F.title" | tr '\000-\037' ' ' | sed 's/ *$//')
    [ -n "$ID" ] && [ "${#DEBUT}" -eq 20 ] &&
        printf '%s\t%s\t%s\t%s\n' "$c" "$ID" "$DEBUT" "$TITRE" >> "$COUR"
done

# Colonnes : chaine, identifiant, debut, derniere vue, en direct (1/0), titre
awk -F '\t' -v OFS='\t' -v m="$MAINT" -v g="$GARDE_JOURS" -v fc="$COUR" '
    BEGIN {
        while ((getline l < fc) > 0) { split(l, a, "\t"); k = a[1] FS a[2]; ordre[++n] = k; deb[k] = a[3]; tit[k] = a[4] }
    }
    {
        k = $1 FS $2
        if (k in deb) { print $1, $2, $3, m, 1, $6; vu[k] = 1 }
        else if (m - $4 < g * 86400) print $1, $2, $3, $4, 0, $6
    }
    END { for (i = 1; i <= n; i++) if (!(ordre[i] in vu)) { split(ordre[i], b, FS); print b[1], b[2], deb[ordre[i]], m, 1, tit[ordre[i]] } }
' "$ETAT" > "$NOUV" && mv "$NOUV" "$ETAT" || exit 1

cle() { cut -f 1,2,5 "$1" 2>/dev/null; }
if [ "$(cle "$ETAT")" != "$(cle "$SAUVE")" ] || [ -n "$(find "$SAUVE" -mmin +60 2>/dev/null)" ]; then
    cp "$ETAT" "$SAUVE.tmp" && mv "$SAUVE.tmp" "$SAUVE"
fi

echo "$MAINT" > "$RUN/dernier_succes"
publier
echo "OK : $(wc -l < "$COUR" | tr -d ' ') live(s) en cours, $(awk -F '\t' '$5 == 0' "$ETAT" | wc -l | tr -d ' ') termine(s) en memoire."
