# Image Docker de kv-go, en deux étapes (multi-stage build) :
#   1. « build » : l'image officielle de Go compile un binaire statique ;
#   2. l'image finale part de « scratch » (vide) et ne contient que ce binaire et le dossier du journal.
# Construite, testée et publiée par la CI (.github/workflows/ci.yml) ; à la main : docker build -t kv-go .

# Version de Go épinglée, et l'image par son empreinte (digest) : le même Dockerfile donne la même image
# dans six mois, même si le tag est republié.
FROM golang:1.27.5-alpine3.24@sha256:73ccbb50bd7aee45389a12248d61e76f144a841429551fd6208201b535b09868 AS build
WORKDIR /src
# Aucune dépendance externe (pas de go.sum) : on copie tout le code d'un coup.
COPY . .
# CGO_ENABLED=0 : binaire statique, sans la libc, indispensable dans « scratch ». -trimpath retire les
# chemins de la machine de build ; -s -w, les infos de débogage.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/kv-go ./cmd/kv-go
# Un dossier vide pour le journal : « scratch » n'a pas de shell pour faire un mkdir.
RUN mkdir /out/data

FROM scratch
COPY --from=build /out/kv-go /kv-go
# Le dossier du journal appartient à nobody (65534). Un volume neuf monté sur /data prend le propriétaire
# du dossier de l'image : sans --chown, il appartiendrait à root et kv-go ne pourrait pas y écrire.
COPY --from=build --chown=65534:65534 /out/data /data
# 65534 = « nobody », sans aucun droit. En nombre : « scratch » n'a pas de /etc/passwd.
USER 65534:65534
# Le journal AOF vit dans un volume : il survit à la suppression du conteneur, et le reste du système de
# fichiers peut rester en lecture seule (--read-only).
VOLUME ["/data"]
# Documentation seulement : c'est « -p 127.0.0.1:6380:6380 » (ou Compose) qui publie vraiment le port.
EXPOSE 6380
ENTRYPOINT ["/kv-go"]
# -bind 0.0.0.0 : écouter sur les interfaces DU CONTENEUR (127.0.0.1 y désigne le conteneur lui-même).
# Sans mot de passe par défaut (voir -password-file), et jamais chiffré : ne publier ce port que sur
# 127.0.0.1, jamais sur le réseau.
CMD ["-bind", "0.0.0.0", "-appendfilename", "/data/appendonly.aof"]
