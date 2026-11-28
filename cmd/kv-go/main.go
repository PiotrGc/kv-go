// Point d'entrée du programme : lit les options, ouvre la socket, lance le serveur et l'arrête
// proprement sur Ctrl+C.
// Toute la logique est dans internal/ : ce fichier ne fait que brancher les morceaux.
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"time"

	"github.com/PiotrGc/kv-go/internal/server"
)

// shutdownTimeout : le temps laissé aux commandes en cours pour finir après Ctrl+C.
const shutdownTimeout = 5 * time.Second

func main() {
	// 6380 et non 6379 (le port de Redis) : on ne se bat jamais avec un vrai Redis lancé à côté.
	port := flag.Int("port", 6380, "port d'écoute (1 à 65535)")
	maxClients := flag.Int("max-clients", server.DefaultMaxClients, "nombre maximum de clients connectés")
	flag.Parse()
	if *port < 1 || *port > 65535 {
		log.Fatalf("port invalide : %d", *port)
	}
	if *maxClients < 1 {
		log.Fatalf("max-clients invalide : %d", *maxClients)
	}

	// 127.0.0.1 seulement : joignable depuis ce PC, jamais depuis le réseau. Sans mot de passe,
	// n'importe quel appareil du Wi-Fi pourrait sinon lire et écrire les données.
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(*port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("impossible d'écouter sur %s : %v", addr, err)
	}
	log.Printf("kv-go écoute sur %s — Ctrl+C pour arrêter", addr)

	srv := &server.Server{MaxClients: *maxClients}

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
