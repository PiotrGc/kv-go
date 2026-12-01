#!/usr/bin/env bash
# Tests de l'image Docker de kv-go : elle est petite et durcie, elle répond en RESP, elle s'arrête
# proprement sur `docker stop`, et ses données survivent dans un volume.
# Lancé par la CI après la construction de l'image, et à la main sous Linux avec Docker :
#   docker build -t kv-go:test . && bash scripts/test-image.sh kv-go:test
# Aucun redis-cli nécessaire : les commandes RESP sont envoyées par /dev/tcp, la socket intégrée à bash.
# Chaque test affiche OK ou ÉCHEC. Le code de sortie est le nombre d'échecs : 0 veut dire que tout passe.
set -u

image=${1:-kv-go:test}
port=${PORT:-16380} # pas 6380 : ne pas gêner un kv-go déjà lancé sur la machine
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
# détail de chaque option). Le volume nommé garde le journal entre deux conteneurs.
lancer() {
  docker run -d --name "$nom" -p "127.0.0.1:$port:6380" --read-only --cap-drop ALL \
    --security-opt no-new-privileges --memory 300m -v "$volume:/data" "$image" >/dev/null
  for _ in $(seq 50); do # attendre au plus 5 s qu'il réponde
    [ "$(resp PING 2>/dev/null)" = "PONG" ] && return
    sleep 0.1
  done
}

nettoyer() { docker rm -f "$nom" >/dev/null 2>&1; docker volume rm -f "$volume" >/dev/null 2>&1; }
trap nettoyer EXIT
nettoyer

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
[ "$(docker port "$nom" 6380/tcp)" = "127.0.0.1:$port" ]
verifier "port publié sur 127.0.0.1 seulement" $?

# 4. Il répond en RESP, et il écrit (donc /data est bien à nobody, malgré --read-only).
[ "$(resp PING)" = "PONG" ]
verifier "PING → PONG" $?
[ "$(resp SET compteur 41)" = "OK" ] && [ "$(resp INCR compteur)" = "42" ]
verifier "SET puis INCR → 42" $?

# 5. docker stop envoie SIGTERM : kv-go doit s'arrêter proprement, et vite (sans attendre les 10 s au bout
#    desquelles Docker tue le processus).
debut=$(date +%s%N)
docker stop "$nom" >/dev/null
duree_ms=$((($(date +%s%N) - debut) / 1000000))
[ "$duree_ms" -lt 5000 ] && docker logs "$nom" 2>&1 | grep -q "arrêt propre terminé"
verifier "docker stop : arrêt propre en ${duree_ms} ms" $?

# 6. Un conteneur NEUF sur le même volume rejoue le journal : la donnée est toujours là.
docker rm "$nom" >/dev/null
lancer
[ "$(resp GET compteur)" = "42" ]
verifier "nouveau conteneur, même volume : GET compteur → 42" $?

echo
echo "$echecs échec(s)."
exit "$echecs"
