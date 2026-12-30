// Point d'entrée du programme : lit les options, ouvre la socket, lance le serveur et l'arrête
// proprement sur Ctrl+C.
// Toute la logique est dans internal/ : ce fichier ne fait que brancher les morceaux.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/PiotrGc/kv-go/internal/aof"
	"github.com/PiotrGc/kv-go/internal/metrics"
	"github.com/PiotrGc/kv-go/internal/raft"
	"github.com/PiotrGc/kv-go/internal/server"
	"github.com/PiotrGc/kv-go/internal/store"
)

// shutdownTimeout : le temps laissé aux commandes en cours pour finir après Ctrl+C.
const shutdownTimeout = 5 * time.Second

// main lit les options, rejoue le journal, ouvre la socket et attend Ctrl+C.
func main() {
	// 6380 et non 6379 (le port de Redis) : on ne se bat jamais avec un vrai Redis lancé à côté.
	port := flag.Int("port", 6380, "port d'écoute (1 à 65535)")
	bind := flag.String("bind", "127.0.0.1", "adresse IP d'écoute (0.0.0.0 = toutes les interfaces, seulement dans un conteneur : rien n'est chiffré)")
	maxClients := flag.Int("max-clients", server.DefaultMaxClients, "nombre maximum de clients connectés")
	maxMemory := flag.String("maxmemory", "256mb", "limite de mémoire des données (ex. 512kb, 256mb, 1gb ; 0 = sans limite)")
	maxMemoryPolicy := flag.String("maxmemory-policy", "noeviction", "quand la mémoire est pleine : noeviction (refuser les écritures) ou allkeys-lru (effacer les clés les moins récemment utilisées, pour un cache)")
	appendOnly := flag.Bool("appendonly", true, "garder les données dans un journal, rejoué au démarrage")
	appendFile := flag.String("appendfilename", "appendonly.aof", "fichier du journal")
	appendFsync := flag.String("appendfsync", "everysec", "écriture sur le disque : always, everysec ou no")
	passwordFile := flag.String("password-file", "", "lire dans ce fichier (une ligne, 12 caractères au moins) le mot de passe que les clients donnent avec AUTH ; vide = aucun")
	metricsAddr := flag.String("metrics-addr", "", "adresse de la page /metrics pour Prometheus (ex. :9121 dans un conteneur) ; vide = désactivée. Sans mot de passe : ce port ne doit jamais être publié")
	clusterNodes := flag.String("cluster-nodes", "", "EXPÉRIMENTAL : les adresses de tous les nœuds du cluster, dans le même ordre partout (ex. 127.0.0.1:6381,127.0.0.1:6382,127.0.0.1:6383) ; vide = un kv-go seul")
	clusterID := flag.Int("cluster-id", 0, "la place de ce nœud dans -cluster-nodes, à partir de 1")
	clusterFile := flag.String("cluster-file", "", "fichier où ce nœud garde son vote et le journal du cluster : un par nœud, à ne jamais effacer ni copier (vide = raft-<cluster-id>.aof)")
	flag.Parse()
	// Go arrête de lire les options au premier mot isolé : avec « -appendonly false -password-file f », le mot
	// de passe serait ignoré sans un mot. Le message ne cite pas l'argument : c'est peut-être un secret.
	if flag.NArg() > 0 {
		log.Fatal("argument en trop : les options écrites après lui seraient ignorées (une option oui/non s'écrit avec un signe égal, ex. -appendonly=false)")
	}
	limit, err := parseSize(*maxMemory)
	if err != nil {
		log.Fatalf("maxmemory invalide : %v", err)
	}
	if *maxMemoryPolicy != "noeviction" && *maxMemoryPolicy != "allkeys-lru" {
		log.Fatalf("maxmemory-policy invalide %q : noeviction ou allkeys-lru", *maxMemoryPolicy)
	}
	policy, err := aof.ParsePolicy(*appendFsync)
	if err != nil {
		log.Fatal(err)
	}
	if *port < 1 || *port > 65535 {
		log.Fatalf("port invalide : %d", *port)
	}
	if *maxClients < 1 {
		log.Fatalf("max-clients invalide : %d", *maxClients)
	}
	addr, err := listenAddr(*bind, *port)
	if err != nil {
		log.Fatal(err)
	}

	// Visit ne passe que sur les options écrites : « -password-file= » (une variable vide dans un script) est
	// une erreur. Jamais de démarrage sans protection quand elle est demandée.
	password := ""
	flag.Visit(func(f *flag.Flag) {
		if f.Name != "password-file" {
			return
		}
		if password, err = readPassword(*passwordFile); err != nil {
			log.Fatalf("mot de passe : %v", err)
		}
	})

	nodes, err := clusterConfig(*clusterNodes, *clusterID)
	if err != nil {
		log.Fatal(err)
	}
	if nodes != nil {
		// Les nœuds se parlent sur le port des clients. Sans mot de passe, n'importe quel programme qui le joint
		// pourrait se faire passer pour un nœud, et rendre les données différentes sans que rien ne le montre.
		if password == "" {
			log.Fatal("-cluster-nodes demande -password-file, avec le même mot de passe sur tous les nœuds")
		}
		if *maxMemoryPolicy == "allkeys-lru" {
			log.Fatal("-maxmemory-policy allkeys-lru est impossible en cluster : chaque nœud effacerait des clés différentes")
		}
		// Le journal de Raft remplace l'AOF. Une option qui ne servirait à rien est refusée, pas ignorée.
		flag.Visit(func(f *flag.Flag) {
			if strings.HasPrefix(f.Name, "append") {
				log.Fatalf("-%s ne sert à rien en cluster : tout est dans -cluster-file, avec un fsync avant chaque réponse", f.Name)
			}
		})
		*appendOnly = false
		if *clusterFile == "" { // jamais le même nom pour deux nœuds lancés dans le même dossier
			*clusterFile = fmt.Sprintf("raft-%d.aof", *clusterID)
		}
	}

	db := store.New()
	db.MaxMemory = limit
	db.EvictLRU = *maxMemoryPolicy == "allkeys-lru" // avant le rejeu : les clés rejouées ont aussi leur heure

	// Le journal est rejoué AVANT d'ouvrir la socket : un client ne voit jamais des données à moitié
	// rechargées. Puis on le rouvre en ajout, et le store y écrit chaque écriture (Attach).
	var journal *aof.AOF // nil avec -appendonly=false
	if *appendOnly {
		n, truncated, err := server.Replay(db, *appendFile)
		if err != nil {
			log.Fatalf("impossible de relire le journal : %v", err)
		}
		if truncated {
			log.Printf("attention : la dernière commande de %s était coupée (crash ?), elle a été retirée", *appendFile)
		}
		log.Printf("%d commandes rejouées depuis %s (%d clés)", n, *appendFile, db.Len())
		journal, err = aof.Open(*appendFile, policy)
		if err != nil {
			log.Fatalf("impossible d'ouvrir le journal : %v", err)
		}
		// defer : fermé à la sortie de main, après l'arrêt du serveur (dernier fsync compris).
		defer func() {
			if err := journal.Close(); err != nil {
				log.Printf("journal : %v", err)
			}
		}()
		server.Attach(db, journal)
	}

	// Par défaut 127.0.0.1 : joignable depuis ce PC, jamais depuis le réseau. Sans mot de passe,
	// n'importe quel appareil du Wi-Fi pourrait sinon lire et écrire les données, et avec, il passerait en
	// clair. Dans un conteneur,
	// -bind 0.0.0.0 est nécessaire (127.0.0.1 y désigne le conteneur lui-même), et c'est la publication
	// du port (-p 127.0.0.1:6380:6380) qui garde l'accès sur la machine.
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("impossible d'écouter sur %s : %v", addr, err)
	}
	// Le cluster, après l'ouverture de la socket : le port est à nous, donc le fichier n'est pas déjà utilisé par
	// un autre kv-go lancé avec les mêmes options.
	var cluster *server.Cluster
	if nodes != nil {
		var peers []int
		for i := range nodes {
			if i+1 != *clusterID {
				peers = append(peers, i+1)
			}
		}
		node, raftLog, err := raft.Open(*clusterFile, *clusterID, peers, server.ElectionTimeout)
		if err != nil {
			log.Fatal(err)
		}
		cluster = server.NewCluster(db, node, *clusterID, nodes, password)
		defer func() {
			cluster.Close() // avant son fichier
			if err := raftLog.Close(); err != nil {
				log.Printf("journal du cluster : %v", err)
			}
		}()
		log.Printf("cluster EXPÉRIMENTAL : nœud %d parmi %v, journal %s", *clusterID, nodes, *clusterFile)
	}
	log.Printf("kv-go écoute sur %s (maxmemory %s %s, appendonly %v, appendfsync %s, mot de passe %v) — Ctrl+C pour arrêter",
		addr, *maxMemory, *maxMemoryPolicy, *appendOnly, *appendFsync, password != "")

	srv := &server.Server{DB: db, MaxClients: *maxClients, Password: password, Cluster: cluster}

	// Les métriques, seulement avec -metrics-addr, et APRÈS le rejeu du journal : les commandes rejouées
	// ne sont pas des commandes de clients, et le rejeu peut changer db.MaxMemory. Sans l'option,
	// srv.Metrics reste nil : rien n'est mesuré ni ouvert.
	var msrv *metrics.Server // le serveur de la page /metrics, nil sans -metrics-addr
	if *metricsAddr != "" {
		reg := metrics.NewRegistry()
		reg.RegisterRuntime()
		srv.Metrics = server.NewMetrics(reg, db)
		if journal != nil {
			server.JournalMetrics(reg, journal)
		}
		mln, err := net.Listen("tcp", *metricsAddr)
		if err != nil {
			log.Fatalf("impossible d'écouter sur %s pour les métriques : %v", *metricsAddr, err)
		}
		// Un mini serveur HTTP écrit à la main (internal/metrics/http.go) : il ne sert que GET /metrics.
		msrv = &metrics.Server{Registry: reg}
		go func() {
			if err := msrv.Serve(mln); err != nil {
				log.Printf("serveur des métriques : %v", err)
			}
		}()
		log.Printf("métriques pour Prometheus : http://%s/metrics (sans mot de passe : port à ne jamais publier)", mln.Addr())
	}

	// signal.NotifyContext rend un contexte annulé quand le programme reçoit Ctrl+C (os.Interrupt) ou
	// SIGTERM, le signal de `docker stop` et de systemd. Dans un conteneur, kv-go est le processus n°1 :
	// le noyau ignore pour lui les signaux qu'il n'écoute pas. Sans SIGTERM ici, `docker stop` attendrait
	// 10 s puis le tuerait net, sans arrêt propre ni dernier fsync du journal.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Serve tourne dans une goroutine. Le channel errc rapporte sa fin.
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()

	var clusterDone <-chan struct{} // nil sans cluster : un channel nil n'est jamais prêt
	if cluster != nil {
		clusterDone = cluster.Done()
	}
	select {
	case <-clusterDone:
		log.Fatalf("cluster : ce nœud s'arrête, il repartira de son fichier : %v", cluster.Err())
	case err := <-errc:
		if err != nil {
			log.Fatal(err)
		}
	case <-ctx.Done():
		log.Printf("arrêt demandé : on laisse %v aux commandes en cours", shutdownTimeout)
		sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if msrv != nil {
			msrv.Shutdown(sctx) // une page de mesures en cours d'envoi n'a rien d'important : pas de message
		}
		if err := srv.Shutdown(sctx); err != nil {
			log.Printf("arrêt forcé : %v", err)
			return
		}
		log.Print("arrêt propre terminé")
	}
}

// listenAddr rend l'adresse d'écoute « IP:port ». bind doit être une adresse IP : un nom comme
// « localhost » est refusé, car selon la machine il peut désigner une autre adresse que celle qu'on croit.
func listenAddr(bind string, port int) (string, error) {
	if net.ParseIP(bind) == nil {
		return "", fmt.Errorf("-bind invalide %q : il faut une adresse IP (ex. 127.0.0.1 ou 0.0.0.0)", bind)
	}
	// JoinHostPort met une adresse IPv6 entre crochets : « [::1]:6380 ».
	return net.JoinHostPort(bind, strconv.Itoa(port)), nil
}

// clusterConfig lit -cluster-nodes et vérifie -cluster-id. Rend nil sans cluster.
func clusterConfig(list string, id int) ([]string, error) {
	if list == "" {
		if id != 0 {
			return nil, errors.New("-cluster-id sans -cluster-nodes")
		}
		return nil, nil
	}
	nodes := strings.Split(list, ",")
	seen := map[string]bool{}
	for _, n := range nodes {
		host, port, err := net.SplitHostPort(n)
		if err != nil || host == "" || port == "" || seen[n] {
			return nil, fmt.Errorf("-cluster-nodes : adresse invalide ou en double %q (attendu : hôte:port)", n)
		}
		seen[n] = true
	}
	// Avec 2 nœuds, la majorité est 2 : une seule panne arrête tout, donc c'est pire qu'un kv-go seul.
	if len(nodes) < 3 || len(nodes)%2 == 0 {
		return nil, fmt.Errorf("-cluster-nodes : %d nœuds, il en faut 3 (ou 5)", len(nodes))
	}
	if id < 1 || id > len(nodes) {
		return nil, fmt.Errorf("-cluster-id doit être entre 1 et %d", len(nodes))
	}
	return nodes, nil
}

// units : les suffixes de taille de Redis (fonction memtoull). Attention : « k » vaut 1000 et
// « kb » vaut 1024, comme dans le fichier de configuration de Redis.
var units = []struct {
	suffix string
	mult   int64
}{
	{"kb", 1 << 10}, {"mb", 1 << 20}, {"gb", 1 << 30},
	{"k", 1_000}, {"m", 1_000_000}, {"g", 1_000_000_000},
}

// parseSize lit une taille comme « 256mb » ou « 1000 » (en octets). 0 = pas de limite.
func parseSize(s string) (int64, error) {
	s = strings.ToLower(s)
	mult := int64(1)
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			s, mult = strings.TrimSuffix(s, u.suffix), u.mult
			break
		}
	}
	// ParseUint refuse le signe, les espaces, les décimales et une chaîne vide.
	n, err := strconv.ParseUint(s, 10, 63)
	if err != nil {
		return 0, fmt.Errorf("taille invalide %q", s)
	}
	if int64(n) > math.MaxInt64/mult {
		return 0, fmt.Errorf("taille trop grande")
	}
	return int64(n) * mult, nil
}
