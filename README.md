# kv-go

Un serveur clé-valeur en mémoire écrit en Go, compatible avec le protocole de Redis (RESP). Il est écrit directement sur une socket TCP, sans aucune librairie Redis, pour comprendre ce qu'il y a dessous : le parsing du protocole, les clients concurrents, l'expiration des clés et la persistance sur disque.

Projet d'apprentissage. Il n'est pas affilié à Redis : « Redis » est une marque de Redis Ltd.

## État
- [x] **V0.0** : le parser RESP2 (lecture des commandes, écriture des 5 types de réponse), avec des limites de taille, des refus stricts et du fuzzing
- [ ] V0.1 : serveur TCP, PING et ECHO, pipelining, compatible `redis-cli`
- [ ] V0.2 : SET, GET, DEL, INCR… depuis plusieurs clients
- [ ] V0.3 : expiration des clés (paresseuse + ménage actif)
- [ ] V0.4 : limite de mémoire
- [ ] V0.5 : persistance AOF
- [ ] V1.0 : benchmark face à Redis et release

## Tests
```sh
go test -race ./...                                       # -race demande cgo (gcc) sur Windows
go test -fuzz=FuzzReadCommand -fuzztime=60s ./internal/resp/
```
