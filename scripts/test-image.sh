#!/usr/bin/env bash
# Tests de l'image Docker de kv-go : elle est petite et durcie, elle répond en RESP, elle s'arrête
# proprement sur `docker stop`, ses données survivent dans un volume, et la page /metrics (V1.2) répond
# sur son port, au format que Prometheus accepte (vérifié par promtool).
# Lancé par la CI après la construction de l'image, et à la main sous Linux avec Docker :
#   docker build -t kv-go:test . && bash scripts/test-image.sh kv-go:test
# Aucun redis-cli nécessaire : les commandes RESP sont envoyées par /dev/tcp, la socket intégrée à bash.
# Chaque test affiche OK ou ÉCHEC. Le code de sortie est le nombre d'échecs : 0 veut dire que tout passe.
set -u

image=${1:-kv-go:test}
port=${PORT:-16380} # pas 6380 : ne pas gêner un kv-go déjà lancé sur la machine
mport=${MPORT:-19121} # le port des métriques, publié pour le test seulement (jamais dans le homelab)
# promtool, l'outil de Prometheus qui vérifie une page de métriques. Épinglé par digest, comme dans le homelab.
prom=prom/prometheus:v3.16.0@sha256:e04987641b57704f408e31f6373ba4138ecf27cb4a165d24aabb6c38fddd0f06
nom=test-kv-go
volume=test-kv-go-data
echecs=0

# verifier NOM CODE : affiche le résultat d'un test (CODE = le $? du test, 0 = réussi) et compte les échecs.
# Attention : aucun $(…) dans les arguments, il remettrait $? à 0 avant qu'on le lise.
verifier() {
  if [ "$2" = "0" ]; then echo "OK     $1"; else echo "ÉCHEC  $1"; echecs=$((echecs + 1)); fi
}

# resp ARG… : envoie une commande RESP (« *2\r\n$3\r\nGET\r\n$1\r\na\r\n ») et affiche la réponse, sans
# son type ni CRLF : « +PONG » → PONG, « $1 / 1 » → 1. Une connexion par commande, fermée ensuite.
resp() {
  local cmd="*$#"$'\r\n' a ligne
  for a in "$@"; do cmd+="\$${#a}"$'\r\n'"$a"$'\r\n'; done
  exec 3<>"/dev/tcp/127.0.0.1/$port" || return 1
  printf '%s' "$cmd" >&3
  IFS= read -r -t 2 ligne <&3
  ligne=${ligne%$'\r'}
  # Une chaîne « bulk » ($taille) arrive sur deux lignes : on lit la seconde.
  if [[ $ligne == \$* && $ligne != '$-1' ]]; then
    IFS= read -r -t 2 ligne <&3
    ligne=${ligne%$'\r'}
  else
    ligne=${ligne#?}
  fi
  exec 3>&-
  printf '%s' "$ligne"
}

# lancer : le démarrage durci, celui que reprendra Compose (voir le Dockerfile de serveur-http pour le
# détail de chaque option). Le volume nommé garde le journal entre deux conteneurs. Les options après
# l'image remplacent le CMD : ce sont les mêmes, plus -metrics-addr.
lancer() {
  docker run -d --name "$nom" -p "127.0.0.1:$port:6380" -p "127.0.0.1:$mport:9121" --read-only --cap-drop ALL \
    --security-opt no-new-privileges --memory 300m -v "$volume:/data" "$image" \
    -bind 0.0.0.0 -appendfilename /data/appendonly.aof -metrics-addr :9121 >/dev/null
  for _ in $(seq 50); do # attendre au plus 5 s qu'il réponde
    [ "$(resp PING 2>/dev/null)" = "PONG" ] && return
    sleep 0.1
  done
}

# page : la page /metrics, telle que Prometheus la lit.
page() { curl -s --max-time 2 "http://127.0.0.1:$mport/metrics"; }

nettoyer() { docker rm -f "$nom" >/dev/null 2>&1; docker volume rm -f "$volume" >/dev/null 2>&1; rm -rf "${tmp:-}"; }
trap nettoyer EXIT
nettoyer
tmp=$(mktemp -d) # APRÈS le premier nettoyage, qui le supprimerait

# 1. Une image « scratch » avec un binaire Go : quelques Mo.
taille=$(docker image inspect --format '{{.Size}}' "$image")
[ "$taille" -lt 15000000 ]
verifier "image de moins de 15 Mo ($((taille / 1000000)) Mo)" $?

# 2. L'image tourne avec « nobody », jamais root.
utilisateur=$(docker image inspect --format '{{.Config.User}}' "$image")
[ "$utilisateur" = "65534:65534" ]
verifier "utilisateur de l'image : 65534:65534 (trouvé : $utilisateur)" $?

lancer

# 3. Le durcissement est bien appliqué, et le port n'écoute que sur 127.0.0.1.
[ "$(docker inspect --format '{{.HostConfig.ReadonlyRootfs}}' "$nom")" = "true" ]
verifier "système de fichiers en lecture seule" $?
docker inspect --format '{{.HostConfig.CapDrop}}' "$nom" | grep -qw ALL
verifier "toutes les capacités Linux retirées" $?
[ "$(docker port "$nom" 6380/tcp)" = "127.0.0.1:$port" ] && [ "$(docker port "$nom" 9121/tcp)" = "127.0.0.1:$mport" ]
verifier "ports publiés sur 127.0.0.1 seulement" $?

# 4. Il répond en RESP, et il écrit (donc /data est bien à nobody, malgré --read-only).
[ "$(resp PING)" = "PONG" ]
verifier "PING → PONG" $?
[ "$(resp SET compteur 41)" = "OK" ] && [ "$(resp INCR compteur)" = "42" ]
verifier "SET puis INCR → 42" $?

# 5. Les métriques (V1.2) : la page compte les commandes par nom, une commande inventée tombe dans
#    « unknown » sans son nom, et promtool accepte la page. Le port des métriques ne sert que /metrics.
resp NIMP_SECRET >/dev/null
page > "$tmp/metrics"
grep -q '^kv_go_commands_total{command="set"} 1$' "$tmp/metrics" \
  && grep -q '^kv_go_commands_total{command="incr"} 1$' "$tmp/metrics" \
  && grep -q '^kv_go_commands_total{command="unknown"} 1$' "$tmp/metrics" \
  && grep -q '^kv_go_keys 1$' "$tmp/metrics" && grep -q '^kv_go_aof_write_failed 0$' "$tmp/metrics" \
  && grep -q '^kv_go_aof_size_bytes [1-9]' "$tmp/metrics" && ! grep -qi 'nimp' "$tmp/metrics"
verifier "page /metrics : SET, INCR et commande inconnue comptés (sans son nom), 1 clé" $?
docker run --rm -i --network none --entrypoint promtool "$prom" check metrics < "$tmp/metrics" >/dev/null 2>&1
verifier "promtool check metrics : page valide" $?
code=$(curl -s -o /dev/null --max-time 2 -w '%{http_code}' "http://127.0.0.1:$mport/")
[ "$code" = "404" ]
verifier "port des métriques : rien d'autre que /metrics (reçu : $code)" $?

# 5 bis. La réécriture du journal (V1.5) marche dans le conteneur durci : le fichier temporaire se crée dans
#    /data et remplace le journal. Le test 7 vérifie que le journal réécrit se rejoue.
[ "$(resp BGREWRITEAOF)" = "Background append only file rewriting started" ]
code=$?
sleep 1
[ "$code" = "0" ] && docker logs "$nom" 2>&1 | grep -q "journal réécrit"
verifier "BGREWRITEAOF : journal réécrit dans le volume" $?

# 6. docker stop envoie SIGTERM : kv-go doit s'arrêter proprement, et vite (sans attendre les 10 s au bout
#    desquelles Docker tue le processus).
debut=$(date +%s%N)
docker stop "$nom" >/dev/null
duree_ms=$((($(date +%s%N) - debut) / 1000000))
[ "$duree_ms" -lt 5000 ] && docker logs "$nom" 2>&1 | grep -q "arrêt propre terminé"
verifier "docker stop : arrêt propre en ${duree_ms} ms" $?

# 7. Un conteneur NEUF sur le même volume rejoue le journal : la donnée est toujours là. Les commandes
#    rejouées ne sont pas comptées : seul le GET de ce test apparaît sur la page.
docker rm "$nom" >/dev/null
lancer
[ "$(resp GET compteur)" = "42" ]
verifier "nouveau conteneur, même volume : GET compteur → 42" $?
page > "$tmp/metrics"
grep -q '^kv_go_commands_total{command="get"} 1$' "$tmp/metrics" && ! grep -q 'command="incr"' "$tmp/metrics" \
  && grep -q '^kv_go_keys 1$' "$tmp/metrics"
verifier "rejeu du journal non compté dans les commandes" $?

# 8. Le mot de passe (V1.8), donné par un fichier monté en lecture seule : la donnée du volume n'est plus
#    lisible sans lui. Chaque appel de resp ouvre une connexion neuve, donc pas authentifiée.
docker rm -f "$nom" >/dev/null
head -c 18 /dev/urandom | base64 > "$tmp/mdp"
chmod 644 "$tmp/mdp" # lu par nobody dans le conteneur
docker run -d --name "$nom" -p "127.0.0.1:$port:6380" --read-only --cap-drop ALL --security-opt no-new-privileges \
  -v "$volume:/data" -v "$tmp/mdp:/run/secrets/mdp:ro" "$image" \
  -bind 0.0.0.0 -appendfilename /data/appendonly.aof -password-file /run/secrets/mdp >/dev/null
reponse=""
for _ in $(seq 50); do
  reponse=$(resp GET compteur 2>/dev/null)
  [ -n "$reponse" ] && break
  sleep 0.1
done
[ "$reponse" = "NOAUTH Authentication required." ]
verifier "avec -password-file : GET refusé sans AUTH" $?
[ "$(resp AUTH "$(cat "$tmp/mdp")")" = "OK" ] && [[ $(resp AUTH faux) == WRONGPASS* ]]
verifier "AUTH : le bon mot de passe est accepté, un faux est refusé" $?
! docker logs "$nom" 2>&1 | grep -qF "$(cat "$tmp/mdp")"
verifier "le mot de passe n'est pas dans les logs" $?

echo
echo "$echecs échec(s)."
exit "$echecs"
