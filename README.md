# kv-go

[![CI](https://github.com/PiotrGc/kv-go/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/PiotrGc/kv-go/actions/workflows/ci.yml)

Un serveur clé-valeur en Go qui parle le protocole de Redis (RESP) : `redis-cli` et `redis-benchmark` s'y branchent comme sur un vrai Redis. Il gère l'expiration des clés, une limite de mémoire et un journal AOF, sans aucune dépendance. Depuis la v2.0, trois kv-go peuvent aussi former un [cluster](#en-cluster-expérimental) : si l'un tombe, rien de ce qui a été confirmé n'est perdu. Il est éteint par défaut.

![Démo : SET, TTL et INCR avec redis-cli, redémarrage avec rejeu du journal, puis redis-benchmark](docs/demo.gif)

Les chiffres de la démo viennent d'un conteneur Linux, pas de la machine du benchmark plus bas. L'avertissement de `redis-benchmark` est normal : kv-go n'a pas la commande `CONFIG`.

```mermaid
flowchart LR
    client["Client (redis-cli, une app)"] -- "RESP sur TCP" --> server["internal/server<br/>une goroutine par client"]
    server --> resp["internal/resp<br/>parser RESP"]
    server --> cmds["table des commandes"]
    cmds --> store["internal/store<br/>map + RWMutex<br/>expiration, maxmemory"]
    store -- "chaque écriture" --> aof[("internal/aof<br/>appendonly.aof")]
    aof -. "rejeu au démarrage" .-> store
    server -.-> metrics["internal/metrics<br/>/metrics pour Prometheus"]
```

## Ce que j'ai appris
- Implémenter un protocole qui existe déjà, au mot près, jusqu'aux messages d'erreur de Redis 7. Le parser est passé au fuzzing.
- Partager des données entre goroutines avec un `sync.RWMutex`. INCR lit, ajoute et écrit sous le même verrou : 100 clients qui font 1000 INCR chacun donnent exactement 100 000.
- Rendre des données persistantes : le journal est écrit dans l'ordre des écritures, rejoué au démarrage, et une fin coupée se répare.
- Comprendre un écart de performance. Face à Redis 8.0.5, c'est l'égalité sans pipelining, mais Redis va 5,5 fois plus vite avec le pipelining et le journal. kv-go fait un appel système `write` par commande, sous le verrou, alors que Redis les regroupe.

Un serveur clé-valeur en mémoire écrit en Go, **compatible avec le protocole de Redis (RESP)** : `redis-cli`, `redis-benchmark` et les bibliothèques clientes de Redis lui parlent comme au vrai Redis. Il est écrit directement sur une socket TCP, sans aucune librairie Redis, pour comprendre ce qu'il y a dessous : le parsing du protocole, les clients concurrents, l'expiration des clés, la limite de mémoire et la persistance sur disque.

Bibliothèque standard uniquement, sans aucune dépendance externe.

Projet d'apprentissage. Il n'est pas affilié à Redis : « Redis » est une marque de Redis Ltd.

## Lancer

Il faut Go 1.27 ou plus récent.

```sh
go build -o kv-go ./cmd/kv-go
./kv-go                              # écoute sur 127.0.0.1:6380
redis-cli -p 6380 SET salut monde EX 60
redis-cli -p 6380 GET salut
```

| Option | Défaut | Rôle |
|---|---|---|
| `-port` | `6380` | port d'écoute (6380 et non 6379, pour ne jamais gêner un vrai Redis) |
| `-bind` | `127.0.0.1` | adresse IP d'écoute. `0.0.0.0` seulement dans un conteneur : rien n'est chiffré |
| `-password-file` | vide (aucun) | fichier qui contient le mot de passe à donner avec `AUTH` (une ligne, 12 caractères au moins) |
| `-maxmemory` | `256mb` | limite des données (`kb`, `mb`, `gb` ; `0` = sans limite) |
| `-maxmemory-policy` | `noeviction` | mémoire pleine : `noeviction` refuse les écritures, `allkeys-lru` efface les clés les moins récemment utilisées (pour un cache seulement) |
| `-appendonly` | `true` | garder les données dans un journal, rejoué au démarrage |
| `-appendfilename` | `appendonly.aof` | fichier du journal |
| `-appendfsync` | `everysec` | écriture sur le disque : `always`, `everysec` ou `no` |
| `-max-clients` | `1000` | clients connectés en même temps |
| `-cluster-nodes`, `-cluster-id`, `-cluster-file` | vide (kv-go seul) | **expérimental** : voir [En cluster](#en-cluster-expérimental) |
| `-metrics-addr` | vide (désactivée) | adresse de la page `/metrics` pour Prometheus (ex. `:9121` dans un conteneur). Sans mot de passe : ce port ne se publie jamais |

Ctrl+C (ou SIGTERM, le signal de `docker stop`) arrête le serveur proprement : plus de nouveaux clients, les commandes en cours finissent, et le journal reçoit un dernier `fsync`.

### Avec Docker
L'image part de `scratch` : elle ne contient que le binaire et le dossier du journal (`/data`), et elle tourne avec l'utilisateur `nobody` (65534). La CI la publie sur GHCR à chaque tag `v*`.

```sh
docker run -d -p 127.0.0.1:6380:6380 --read-only --cap-drop ALL --security-opt no-new-privileges \
  -v kv-go-data:/data ghcr.io/piotrgc/kv-go:v2.0
```

Le journal vit dans le volume `kv-go-data` : il survit à la suppression du conteneur. **Publier le port sur `127.0.0.1` seulement** : par défaut, kv-go n'a pas de mot de passe, et rien n'est chiffré. Pour en mettre un, monter un fichier et ajouter `-password-file` : le compte 65534 doit pouvoir le lire. `scripts/test-image.sh` vérifie tout ça sur une image construite, y compris l'arrêt propre et le rejeu dans un conteneur neuf.

### En cluster (expérimental)

**Éteint par défaut.** Sans `-cluster-nodes`, la v2.0 se comporte comme la v1.8 : mêmes réponses, même journal, que chaque version relit dans les deux sens.

Trois kv-go gardent les mêmes données avec l'algorithme [Raft](https://raft.github.io/raft.pdf), écrit à la main dans `internal/raft`. Si un des trois tombe, les deux autres continuent, sans perdre une écriture confirmée.

```sh
(umask 077; openssl rand -hex 16 > mdp)               # un mot de passe, obligatoire en cluster
N=127.0.0.1:6381,127.0.0.1:6382,127.0.0.1:6383       # la même liste, dans le même ordre, pour les trois
./kv-go -port 6381 -password-file mdp -cluster-nodes $N -cluster-id 1 &
./kv-go -port 6382 -password-file mdp -cluster-nodes $N -cluster-id 2 &
./kv-go -port 6383 -password-file mdp -cluster-nodes $N -cluster-id 3 &
export REDISCLI_AUTH=$(cat mdp)
redis-cli -c -p 6381 SET salut monde                 # -c : suivre tout seul la réponse MOVED vers le chef
```

La démo « je tue le chef » : `bash scripts/demo-cluster.sh ./kv-go` écrit 300 clés, fait un `kill -9` sur le chef au milieu, puis relit tout.

```
Trois nœuds, le chef est le n° 2.
Clé 150 : kill -9 sur le chef, le n° 2.
Le n° 1 a pris sa place, première écriture 556 ms après.
300 écritures confirmées, 0 perdue(s).
Le n° 2 revient. Il rattrape les autres, puis on tue le chef actuel…
… et il reste 300 clés.
```

- **Une écriture** répond `OK` quand deux nœuds l'ont sur leur disque (`fsync` compris). **Une lecture** attend que la majorité confirme que le chef l'est toujours : jamais de vieille valeur.
- **Les réponses en plus :** `MOVED 0 hôte:port` (le chef est là-bas), `CLUSTERDOWN` ou `TRYAGAIN` (rien n'a été fait, réessayer), et `ERR no majority confirmed this write in time` (**on ne sait pas** : l'écriture peut encore passer, donc un `INCR` renvoyé peut compter deux fois).
- **Vitesse** mesurée sur un seul PC, avec un `fsync` à 3 ms : 144 `SET`/s avec un client, 2 114/s avec 50 (les écritures en attente partagent un `fsync`), et 33 000 `GET`/s avec 50.
- **Le journal se raccourcit.** Chaque nœud réécrit son fichier à partir de 64 Mio, comme l'AOF, et ne garde en mémoire que les 16 derniers Mio de commandes. Un nœud neuf, ou éteint trop longtemps, reçoit toutes les données d'un coup. Mesuré : 1,2 Gio écrits en 4 minutes sur 20 Mio de données, et chaque nœud reste sous 100 Mio de mémoire et 84 Mio de disque.
- **Limites :**
  - **Un seul mot de passe** pour les clients et les nœuds. Qui l'a peut se faire passer pour un nœud, fausser les données ou bloquer le cluster : à ne donner qu'à des programmes de confiance.
  - **Pas de TLS** : rien n'est chiffré entre les nœuds. Une seule machine, ou un réseau privé.
  - **Trois nœuds fixes** (ou cinq) : la liste ne change pas en marche.
  - Le fichier `raft-<n>.aof` contient les votes du nœud. L'effacer ou le copier peut faire perdre des écritures.
  - Les données d'un `appendonly.aof` existant ne sont pas reprises, et l'éviction `allkeys-lru` est refusée.
  - Un nœud qui reçoit toutes les données en a deux copies en mémoire pendant ce temps. Un nœud isolé qui revient force une élection : le cluster s'arrête environ une seconde.
  - Trois nœuds sur le même PC tombent avec lui.

## Commandes

| Groupe | Commandes |
|---|---|
| Connexion | `PING`, `ECHO`, `AUTH` |
| Chaînes | `SET` (avec `EX`, `PX`, `NX`, `XX`), `GET`, `DEL`, `EXISTS`, `INCR`, `DECR`, `INCRBY`, `KEYS` (motifs `*`, `?`, `[a-c]`, `[^e]`, `\x`) |
| Expiration | `EXPIRE`, `PEXPIRE`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST` |
| Serveur | `DBSIZE`, `INFO` (section mémoire), `BGREWRITEAOF` |

Les réponses et les messages d'erreur reprennent ceux de Redis 7 au mot près (`ERR wrong number of arguments for 'get' command`, `-OOM command not allowed when used memory > 'maxmemory'.`…).

## Métriques

Avec `-metrics-addr`, un second port sert `/metrics` au format texte de Prometheus. Tout est écrit à la main : les compteurs dans `internal/metrics/metrics.go` (pas de `client_golang`), et même le petit serveur HTTP qui sert la page (`internal/metrics/http.go`, sans `net/http`). Il ne sait répondre qu'à `GET` ou `HEAD /metrics`, une requête par connexion, avec un délai global de 5 s, 8 Kio au plus pour la ligne de requête et pour les en-têtes, et 16 connexions à la fois.

| Métrique | Type | Ce qu'elle mesure |
|---|---|---|
| `kv_go_commands_total{command}` | compteur | commandes reçues des clients, par nom en minuscules |
| `kv_go_clients_connected` | jauge | clients connectés |
| `kv_go_clients_rejected_total` | compteur | clients refusés parce que `-max-clients` était atteint |
| `kv_go_keys` | jauge | clés en mémoire (y compris les clés expirées pas encore supprimées) |
| `kv_go_memory_used_bytes`, `kv_go_memory_max_bytes` | jauges | les octets comptés pour `maxmemory` (le `used_memory` de `INFO`) et la limite |
| `kv_go_expired_keys_total` | compteur | clés supprimées parce qu'elles avaient expiré |
| `kv_go_aof_write_failed` | jauge | 1 si la dernière écriture du journal a raté (disque plein…) : les écritures des clients sont refusées |
| `kv_go_aof_size_bytes` | jauge | la taille du journal |
| `kv_go_oom_rejections_total` | compteur | écritures refusées avec l'erreur OOM |
| `kv_go_evicted_keys_total` | compteur | clés effacées pour faire de la place (`allkeys-lru`) |
| `kv_go_auth_failures_total` | compteur | mots de passe refusés |
| `process_start_time_seconds`, `go_goroutines`, `go_memstats_heap_alloc_bytes` | jauges | le processus |

Aucune donnée du client n'entre dans une étiquette : ni clé, ni valeur, ni IP. Une commande inconnue compte dans `command="unknown"`, sans son nom : sinon, un client pourrait créer autant de séries qu'il le veut et faire tomber Prometheus. Les commandes rejouées depuis le journal au démarrage ne sont pas comptées : ce ne sont pas des commandes de clients.

```sh
docker run … ghcr.io/piotrgc/kv-go:v2.0 -bind 0.0.0.0 -appendfilename /data/appendonly.aof -metrics-addr :9121
```

## Architecture

```
  client (redis-cli, redis-benchmark, une app)
     │  octets TCP
     ▼
┌──────────────────────────────────────────────────────────────────────┐
│ internal/server   boucle Accept → une goroutine par client           │
│                   (limite de clients, recover, arrêt propre)         │
│   handleConn :    attendre sans délai (connexion longue)             │
│                   → lire une commande (délai de 10 s une fois        │
│                     commencée) → l'exécuter → répondre               │
│                   réponses groupées tant que d'autres commandes      │
│                   attendent (pipelining)                             │
└───────┬──────────────────────────────────────────────┬───────────────┘
        ▼                                              ▼
┌───────────────────────────┐      ┌──────────────────────────────────┐
│ internal/resp             │      │ commandes (internal/server)      │
│ ReadCommand : *n $len …   │      │ table nom → arité + fonction     │
│ limites 1024 args, 8 Mio  │      │ SET, GET, INCR, EXPIRE, INFO…    │
│ Write… : + - : $ *        │      └───────────────┬──────────────────┘
└───────────────────────────┘                      ▼
┌──────────────────────────────────────────────────────────────────────┐
│ internal/store   map clé → valeur, sous un sync.RWMutex              │
│   • expiration paresseuse (une clé échue n'existe plus)              │
│   • ménage actif : 20 clés tirées, 10 fois par seconde               │
│   • compteur d'octets et refus OOM au-delà de maxmemory              │
│   • OnWrite : chaque écriture, sous le verrou, vers le journal       │
└───────────────────────────────┬──────────────────────────────────────┘
                                ▼
┌──────────────────────────────────────────────────────────────────────┐
│ internal/aof   appendonly.aof : SET, PEXPIREAT, INCRBY, DEL… en RESP │
│                fsync always / everysec / no ; rejeu au démarrage     │
└──────────────────────────────────────────────────────────────────────┘
```

| Paquet | Rôle |
|---|---|
| `cmd/kv-go` | les options, le rejeu du journal, la socket, les métriques, l'arrêt sur Ctrl+C |
| `internal/resp` | le protocole : lire une commande, écrire les 5 types de réponse |
| `internal/server` | les connexions, et la table des commandes |
| `internal/store` | les données : valeurs, échéances, compteur de mémoire |
| `internal/aof` | le journal : écrire, relire, réparer une fin coupée |
| `internal/raft` | le cluster : élection, copie du journal, état sur disque. Sans réseau ni horloge, donc rejouable en test |
| `internal/metrics` | les compteurs au format de Prometheus, et le mini serveur HTTP de `/metrics` |

## Choix techniques

- **Une goroutine par client, et un verrou partagé.** Redis n'a qu'un seul fil d'exécution et ne bloque jamais. Ici, chaque client a sa goroutine, et les données sont protégées par un `sync.RWMutex` : les GET passent en parallèle, les écritures une par une. INCR lit, ajoute et écrit **sous le même verrou** : 100 clients × 1000 INCR donnent exactement 100 000.
- **Pas de délai d'inactivité.** Un client Redis (souvent un pool de connexions) garde sa connexion pendant des heures. Le délai de lecture ne démarre qu'au premier octet d'une commande, contre une commande commencée et jamais finie.
- **Pipelining.** Tant que d'autres commandes attendent dans le tampon de lecture, les réponses s'accumulent, puis elles partent ensemble. Le débit passe ainsi de ~49 000 à ~707 000 PING/s avec 16 commandes par envoi.
- **Les valeurs ne sont jamais modifiées sur place**, seulement remplacées. Un GET peut donc envoyer sa valeur après avoir rendu le verrou.
- **Expiration à la Redis** : paresseuse (exacte, mais ne voit que ce qu'on touche) et active, par échantillons de 20 clés. On recommence aussitôt si plus d'un quart avaient expiré.
- **Limite de mémoire de type `noeviction`** par défaut. Une écriture qui ferait dépasser `maxmemory` est refusée. Les lectures et les suppressions continuent. Le compte est une estimation : la taille de la clé et de la valeur, plus 128 octets par clé (192 avec l'éviction). Un test la compare à la mémoire vraiment gardée.
- **Éviction LRU approchée** (`allkeys-lru`), comme Redis : chaque clé garde son heure de dernière utilisation, et on efface la plus ancienne parmi 10 prises au hasard. Un LRU exact modifierait une liste à chaque GET, donc sous le verrou exclusif, et les lectures ne passeraient plus en parallèle. Chaque clé effacée laisse un `DEL` dans le journal, par lots de 1000 au plus : une grosse écriture peut en effacer des dizaines de milliers, et un `fsync` par clé bloquerait tout le monde. Une valeur plus grande que toute la limite est refusée sans rien effacer.
- **Journal AOF écrit sous le verrou du store**, donc dans l'ordre exact des écritures. Il contient l'*effet* de chaque commande sous une forme rejouable à tout moment : les échéances en heure absolue (`PEXPIREAT`), et les expirations sous la forme d'un `DEL`. Le rejeu se fait « temps arrêté », comme Redis pendant le chargement.
- **Le journal d'abord, la mémoire ensuite.** Si le journal ne s'écrit plus (disque plein), la commande est refusée avec `-MISCONF Errors writing to the AOF file: …` et rien ne change en mémoire ; les lectures continuent. Un `OK` veut donc dire « c'est dans le journal ».
  - Le morceau de commande laissé par l'écriture ratée est retiré aussitôt : sinon, la commande suivante s'écrirait derrière et le journal deviendrait illisible.
  - Chaque écriture réessaie : tout repart seul quand le disque remarche. La panne et le retour sont affichés une fois chacun.
  - Un `fsync` raté est définitif jusqu'au redémarrage : Linux a pu oublier les octets en attente, et le `fsync` suivant dirait « OK » à tort.
- **Réécriture du journal** (`BGREWRITEAOF`) : 1000 `INCR` deviennent un seul `SET`. Elle part aussi toute seule quand le journal atteint 64 Mio et a doublé depuis la dernière.
  - Une photo des données est écrite dans un fichier temporaire. Pendant ce temps, les écritures vont dans l'ancien journal, et sa fin est recopiée dans le nouveau au dernier moment.
  - `fsync` du fichier, renommage atomique, `fsync` du dossier : une coupure laisse soit l'ancien journal entier, soit le nouveau entier.
  - Une réécriture ratée (disque plein) garde l'ancien et l'affiche. Un fichier temporaire abandonné est supprimé au démarrage.
- **En cluster, le journal contient la commande et l'heure du chef**, pas son effet. Chaque nœud l'exécute une fois validée, dans une seule goroutine, et ne regarde jamais sa propre horloge : sinon une clé expirerait sur un nœud et pas sur un autre. Attendre la majorité dans `OnWrite` aurait bloqué toutes les lectures, car il est appelé sous le verrou.
- **Le parser compte des octets, pas des caractères**, et ne réserve jamais d'un coup la taille annoncée par le client : le tampon commence à 4 Kio au plus et double avec ce qui arrive. Il finit à la taille exacte de la valeur, sans place perdue.

## Benchmark

Mesures du 30/11/2026, sur un Windows 11 à 12 cœurs, avec `redis-benchmark` (50 clients).

**kv-go seul**, lancé sous Windows, `redis-benchmark` dans WSL 1 :

| Test | kv-go |
|---|---|
| `PING` | 49 400/s |
| `PING`, pipeline de 16 | 707 000/s |
| `SET` / `GET` | ~41 500 / ~43 500/s |
| `SET` / `GET`, pipeline de 16 | 483 000 / 589 000/s |
| `SET`, `appendfsync always` | 936/s |
| `SET`, `appendfsync everysec` | 32 000/s |

**Face au vrai Redis.** Les deux serveurs tournent sous Linux dans WSL 1, l'un après l'autre, avec le même `redis-benchmark`. Le tableau donne le meilleur de 2 passages : d'un passage à l'autre, les chiffres varient jusqu'à 30 %.

| Test | kv-go | Redis 8.0.5 | Redis / kv-go |
|---|---|---|---|
| `PING` | 40 700/s | 41 400/s | ≈ 1 |
| `SET` / `GET` | 36 900 / 35 800/s | 39 100 / 40 300/s | ≈ 1,1 |
| `SET` / `GET`, pipeline de 16 | 205 000 / 337 000/s | 518 000 / 477 000/s | 2,5 / 1,4 |
| `SET`, `appendfsync everysec` | 41 200/s | 40 500/s | ≈ 1 |
| `SET`, `everysec`, pipeline de 16 | 74 500/s | 411 500/s | 5,5 |

Ce que ça montre :
- **Sans pipelining, égalité.** Chaque client attend sa réponse avant d'envoyer la commande suivante : on mesure surtout l'aller-retour réseau, pas le serveur.
- **Avec pipelining, Redis gagne.** Le serveur devient le goulot d'étranglement. Pour `SET`, les 50 goroutines de kv-go se disputent le verrou exclusif du store, alors que Redis exécute tout sur un seul fil d'exécution, sans verrou. Pour `GET`, l'écart est plus faible (×1,4), car les lectures partagent le verrou (`RLock`).
- **Avec le journal, l'écart monte à ×5,5.** kv-go fait un appel système `write` par commande, sous le verrou du store. Redis accumule les écritures dans un tampon et l'écrit une seule fois par tour de sa boucle d'événements. Sous WSL 1, chaque appel système coûte cher. La piste d'amélioration : écrire le journal par lots.

## Sécurité et limites

- **Écoute sur `127.0.0.1` par défaut, sans mot de passe.** Avec `-password-file`, chaque connexion doit donner le mot de passe avant toute autre commande (`AUTH`, réponses `NOAUTH` et `WRONGPASS` de Redis). Il est comparé en temps constant et n'apparaît ni dans les logs, ni dans le journal, ni dans `/metrics`. Un fichier absent, vide ou mal protégé, une option vide ou un mot en trop sur la ligne de commande : kv-go refuse de démarrer.
- **Même avec un mot de passe, ne pas l'ouvrir au réseau** : rien n'est chiffré, il passerait en clair. Rien ne ralentit non plus les essais, d'où les 12 caractères au moins. `-bind 0.0.0.0` est fait pour l'intérieur d'un conteneur, dont le port n'est publié que sur `127.0.0.1`.
- **La page `/metrics` n'a pas de mot de passe non plus** : son port n'est jamais publié, seul Prometheus le lit, sur un réseau Docker interne.
- **La mémoire des commandes en cours de lecture n'est pas comptée** dans `maxmemory` : au pire 1000 clients × 16 Mio. Un client qui n'a pas donné le mot de passe est limité à 10 arguments de 2 Kio (Redis permet 16 Kio : 1000 inconnus occupaient alors 240 Mio). C'est à régler avant toute ouverture au réseau.
- **La mémoire du processus dépasse `maxmemory`** : le ramasse-miettes de Go garde de la marge. Avec `-maxmemory 128mb` et `GOMEMLIMIT=320MiB`, le pic mesuré est de 321 Mio, réécriture du journal comprise. Prévoir trois fois `maxmemory` pour le conteneur, et `GOMEMLIMIT` un peu en dessous.
- **Avec `allkeys-lru`, les heures d'utilisation ne sont pas dans le journal** : après un redémarrage, toutes les clés rejouées ont le même âge, et les premières effacées sont prises au hasard.
- **Pendant une réécriture du journal**, la mémoire peut monter : les tables sont copiées, et les anciennes valeurs restent jusqu'à la fin. Ce n'est pas compté dans `maxmemory`. Il faut aussi la place pour les deux journaux sur le disque.
- **La réécriture n'est testée que sous Linux** : Windows peut refuser de remplacer un fichier ouvert (l'ancien journal reste alors en service).
- **Pas de** listes, hashes, ensembles, pub/sub, transactions, Lua ni RESP3.

## Tests

```sh
go test -race ./...                                           # -race demande cgo (gcc) sur Windows
go test -fuzz=FuzzReadCommand -fuzztime=60s ./internal/resp/
```

Plus de 215 tests, qui couvrent :
- des tests en table pour le parser, et des tests d'intégration sur une vraie socket, avec les réponses vérifiées octet par octet ;
- une fausse horloge pour l'expiration ;
- des redémarrages simulés pour le journal, y compris 50 clients en parallèle ;
- la réécriture du journal, coupée à chaque étape et pendant que 20 clients écrivent ;
- une vraie panne d'écriture du journal, provoquée par une limite de taille de fichier du noyau (Linux) ;
- 5000 scénarios de cluster au hasard et rejouables (messages perdus, retardés, doublés, nœuds coupés ou redémarrés, écritures coupées), avec les règles de sûreté de Raft vérifiées après chaque action ;
- trois vrais kv-go tués, gelés ou isolés pendant que des clients écrivent, et tués à chaque étape de l'envoi et de la réécriture des données (Linux) ;
- trois cibles de fuzzing.

Chaque règle importante a été vérifiée **par mutation** (on casse le code exprès, et un test doit échouer) : plus de 180 mutations, toutes détectées. Chaque version a aussi été testée à la main avec le vrai `redis-cli`.

## Historique
- **V0.0** : le parser RESP2, avec limites, refus stricts et fuzzing
- **V0.1** : serveur TCP, PING et ECHO, pipelining, erreurs de Redis au mot près
- **V0.2** : SET, GET, DEL, EXISTS, INCR, DECR, INCRBY et KEYS, avec un store sous `sync.RWMutex`
- **V0.3** : expiration paresseuse et active, SET EX/PX/NX/XX, EXPIRE, TTL, PERSIST
- **V0.4** : limite de mémoire (`-maxmemory`, erreur OOM, `INFO memory`)
- **V0.5** : persistance AOF (journal, rejeu, réparation d'une fin coupée, `appendfsync`)
- **V1.0** : README, benchmark face à Redis
- **V1.1** : `-bind`, arrêt propre sur SIGTERM, l'image Docker `scratch` et la CI (tests sous Linux, image testée, publication sur GHCR)
- **V1.2** : métriques Prometheus (`-metrics-addr`), avec un mini serveur HTTP écrit à la main
- **V1.3** : une erreur d'écriture du journal est affichée et les écritures sont refusées (`MISCONF`) jusqu'au retour du disque
- **V1.4** : cette panne se voit dans `/metrics` (`kv_go_aof_write_failed`), avec la taille du journal
- **V1.5** : réécriture du journal (`BGREWRITEAOF`, ou automatique à partir de 64 Mio), pour qu'il arrête de grossir sans fin
- **V1.6** : une petite valeur n'occupe plus 1 Kio, et `maxmemory` compte à peu près la mémoire réelle
- **V1.7** : éviction LRU au choix (`-maxmemory-policy allkeys-lru`), pour servir de cache
- **V1.8** : mot de passe au choix (`-password-file`, commande `AUTH`), et petites limites pour un client inconnu
- **V2.0** : cluster de trois nœuds avec Raft (`-cluster-nodes`, expérimental, éteint par défaut) : élection, copie du journal, état sur disque, lectures sûres, journal qui se raccourcit
