// Point d'entrée du programme : lit les options, ouvre la socket, lance le serveur et l'arrête
// proprement sur Ctrl+C.
// Toute la logique est dans internal/ : ce fichier ne fait que brancher les morceaux.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/PiotrGc/kv-go/internal/aof"
	"github.com/PiotrGc/kv-go/internal/server"
	"github.com/PiotrGc/kv-go/internal/store"
)

// shutdownTimeout : le temps laissé aux commandes en cours pour finir après Ctrl+C.
const shutdownTimeout = 5 * time.Second

// main lit les options, rejoue le journal, ouvre la socket et attend Ctrl+C.
func main() {
	// 6380 et non 6379 (le port de Redis) : on ne se bat jamais avec un vrai Redis lancé à côté.
	port := flag.Int("port", 6380, "port d'écoute (1 à 65535)")
	maxClients := flag.Int("max-clients", server.DefaultMaxClients, "nombre maximum de clients connectés")
	maxMemory := flag.String("maxmemory", "256mb", "limite de mémoire des données (ex. 512kb, 256mb, 1gb ; 0 = sans limite)")
	appendOnly := flag.Bool("appendonly", true, "garder les données dans un journal, rejoué au démarrage")
	appendFile := flag.String("appendfilename", "appendonly.aof", "fichier du journal")
	appendFsync := flag.String("appendfsync", "everysec", "écriture sur le disque : always, everysec ou no")
	flag.Parse()
	limit, err := parseSize(*maxMemory)
	if err != nil {
		log.Fatalf("maxmemory invalide : %v", err)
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

	db := store.New()
	db.MaxMemory = limit

	// Le journal est rejoué AVANT d'ouvrir la socket : un client ne voit jamais des données à moitié
	// rechargées. Puis on le rouvre en ajout, et le store y écrit chaque écriture (OnWrite).
	if *appendOnly {
		n, truncated, err := server.Replay(db, *appendFile)
		if err != nil {
			log.Fatalf("impossible de relire le journal : %v", err)
		}
		if truncated {
			log.Printf("attention : la dernière commande de %s était coupée (crash ?), elle a été retirée", *appendFile)
		}
		log.Printf("%d commandes rejouées depuis %s (%d clés)", n, *appendFile, db.Len())
		journal, err := aof.Open(*appendFile, policy)
		if err != nil {
			log.Fatalf("impossible d'ouvrir le journal : %v", err)
		}
		// defer : fermé à la sortie de main, après l'arrêt du serveur (dernier fsync compris).
		defer func() {
			if err := journal.Close(); err != nil {
				log.Printf("journal : %v", err)
			}
		}()
		db.OnWrite = journal.Append
	}

	// 127.0.0.1 seulement : joignable depuis ce PC, jamais depuis le réseau. Sans mot de passe,
	// n'importe quel appareil du Wi-Fi pourrait sinon lire et écrire les données.
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(*port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("impossible d'écouter sur %s : %v", addr, err)
	}
	log.Printf("kv-go écoute sur %s (maxmemory %s, appendonly %v, appendfsync %s) — Ctrl+C pour arrêter",
		addr, *maxMemory, *appendOnly, *appendFsync)

	srv := &server.Server{DB: db, MaxClients: *maxClients}

	// signal.NotifyContext rend un contexte annulé quand le programme reçoit Ctrl+C (os.Interrupt).
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// Serve tourne dans une goroutine. Le channel errc rapporte sa fin.
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()

	select {
	case err := <-errc:
		if err != nil {
			log.Fatal(err)
		}
	case <-ctx.Done():
		log.Printf("arrêt demandé : on laisse %v aux commandes en cours", shutdownTimeout)
		sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(sctx); err != nil {
			log.Printf("arrêt forcé : %v", err)
			return
		}
		log.Print("arrêt propre terminé")
	}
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
