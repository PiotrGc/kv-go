#!/usr/bin/env bash
# Démo du cluster : on écrit 300 clés, on tue le chef au milieu (kill -9), et on vérifie que tout ce qui a reçu
# « OK » est encore là. Lancé à la main ; il faut redis-cli (ou valkey-cli) et un binaire :
#   go build -o kv-go ./cmd/kv-go && bash scripts/demo-cluster.sh ./kv-go
# Tout se passe dans un dossier temporaire, effacé à la fin, sur les ports 16381 à 16383.
set -u
kvgo=$(realpath "${1:?chemin du binaire kv-go}")
dossier=$(mktemp -d) && cd "$dossier" || exit 1
ports=(16381 16382 16383)
noeuds=127.0.0.1:16381,127.0.0.1:16382,127.0.0.1:16383
declare -A pid
trap 'kill -9 "${pid[@]}" 2>/dev/null; rm -rf "$dossier"' EXIT

(umask 077; head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n' >mdp) # obligatoire en cluster
REDISCLI_AUTH=$(<mdp) && export REDISCLI_AUTH

# lancer NUMÉRO : démarre un nœud, ou le relance avec son fichier.
lancer() {
  "$kvgo" -port "${ports[$1 - 1]}" -password-file mdp -cluster-nodes "$noeuds" -cluster-id "$1" 2>>"$1.log" &
  pid[$1]=$!
  disown # sinon bash affiche « Killed » quand on le tue
}

# demander COMMANDE… : l'envoie au premier nœud qui sait répondre. -c suit la réponse MOVED vers le chef.
demander() {
  local p r
  for _ in $(seq 100); do
    for p in "${ports[@]}"; do
      r=$(redis-cli -c -p "$p" "$@" 2>/dev/null)
      case $r in '' | *CLUSTERDOWN* | *MOVED* | *TRYAGAIN* | *'no majority'* | *'refused'*) ;; *) echo "$r"; return ;; esac
    done
    sleep 0.1
  done
  return 1
}

# chef : le numéro du nœud qui répond lui-même aux lectures.
chef() {
  while :; do
    for i in 1 2 3; do
      [[ $(redis-cli -p "${ports[i - 1]}" DBSIZE 2>/dev/null) =~ ^[0-9]+$ ]] && echo "$i" && return
    done
    sleep 0.1
  done
}

for i in 1 2 3; do lancer "$i"; done
c=$(chef)
echo "Trois nœuds, le chef est le n° $c."
ok=()
for n in $(seq 300); do
  if [ "$n" = 150 ]; then
    kill -9 "${pid[$c]}"
    echo "Clé 150 : kill -9 sur le chef, le n° $c."
    debut=$(date +%s%3N)
  fi
  [ "$(demander SET "cle:$n" "valeur-$n")" = OK ] && ok+=("$n")
  [ "$n" = 150 ] && echo "Le n° $(chef) a pris sa place, première écriture $(($(date +%s%3N) - debut)) ms après."
done
perdues=0
for n in "${ok[@]}"; do [ "$(demander GET "cle:$n")" = "valeur-$n" ] || perdues=$((perdues + 1)); done
echo "${#ok[@]} écritures confirmées, $perdues perdue(s)."

lancer "$c"
echo "Le n° $c revient. Il rattrape les autres, puis on tue le chef actuel…"
sleep 2
kill -9 "${pid[$(chef)]}"
echo "… et il reste $(demander DBSIZE) clés."
[ "$perdues" = 0 ] && [ "${#ok[@]}" -gt 0 ]
