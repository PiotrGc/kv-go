# kv-go

Un serveur clé-valeur en mémoire écrit en Go, compatible avec le protocole de Redis (RESP). Il est écrit directement sur une socket TCP, sans aucune librairie Redis, pour comprendre ce qu'il y a dessous : le parsing du protocole, les clients concurrents, l'expiration des clés et la persistance sur disque.

Projet d'apprentissage. Il n'est pas affilié à Redis : « Redis » est une marque de Redis Ltd.

## État
- [x] **V0.0** : le parser RESP2 (lecture des commandes, écriture des 5 types de réponse), avec des limites de taille, des refus stricts et du fuzzing
- [x] **V0.1** : serveur TCP (une goroutine par client, limite de clients, délais, arrêt propre sur Ctrl+C), PING et ECHO, pipelining, erreurs au mot près de Redis. Testé avec le vrai `redis-cli` et `redis-benchmark` : 49 000 PING/s, 707 000 avec un pipeline de 16
- [x] **V0.2** : SET, GET, DEL, EXISTS, INCR, DECR, INCRBY et KEYS (motifs `*`, `?`, `[a-c]` comme Redis), dans un store protégé par un `sync.RWMutex`. 100 clients × 1000 INCR donnent exactement 100 000. `redis-benchmark` : ~42 000 SET ou GET/s, ~480 000 à 590 000 avec un pipeline de 16
- [x] **V0.3** : expiration des clés. SET avec EX, PX, NX et XX, puis EXPIRE, PEXPIRE, TTL, PTTL, PERSIST et DBSIZE. Une clé expirée n'existe plus pour aucune commande (expiration paresseuse), et le ménage actif reprend l'algorithme de Redis (20 clés tirées, 10 fois par seconde). 100 000 clés jamais relues sont effacées en moins de 2 s
- [x] **V0.4** : limite de mémoire (`-maxmemory`, 256 Mo par défaut, unités de Redis : `kb`, `mb`, `gb`). Au-delà, les écritures reçoivent `-OOM …` comme la politique `noeviction` de Redis, et les lectures et suppressions continuent. `INFO memory` affiche `used_memory`. Un client qui ne lit pas ses réponses ne bloque que lui-même
- [x] **V0.5** : persistance AOF. Chaque écriture est ajoutée à `appendonly.aof` (au format RESP), sous le verrou du store, donc dans l'ordre réel. Les échéances sont écrites en heure absolue (`PEXPIREAT`), et les clés expirées sous la forme d'un `DEL`. Le journal est rejoué au démarrage « temps arrêté », comme Redis, et une dernière commande coupée par un crash est retirée. `-appendfsync` : `always` (~900 SET/s), `everysec` (~32 000 SET/s, par défaut) ou `no`
- [ ] V1.0 : benchmark face à Redis et release

## Lancer
```sh
go run ./cmd/kv-go              # écoute sur 127.0.0.1:6380 (6380 pour ne pas gêner un vrai Redis)
go run ./cmd/kv-go -maxmemory 64mb
go run ./cmd/kv-go -appendfsync always   # ou -appendonly=false pour tout garder en mémoire seulement
redis-cli -p 6380 PING          # depuis un autre terminal
```

## Tests
```sh
go test -race ./...                                       # -race demande cgo (gcc) sur Windows
go test -fuzz=FuzzReadCommand -fuzztime=60s ./internal/resp/
```
