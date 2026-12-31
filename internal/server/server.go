// Le serveur TCP : il accepte les clients, lit leurs commandes l'une après l'autre, les exécute et
// renvoie les réponses.
// Utilisé par : cmd/kv-go (le programme) et les tests d'intégration.
// Le format des octets (RESP) est dans internal/resp, les commandes dans commands.go.
//
// Repris du Serveur HTTP : une goroutine par client, une limite de clients, recover, un arrêt
// propre. Différence importante : un client Redis garde sa connexion ouverte pendant des heures
// sans rien dire, donc il n'y a pas de délai d'inactivité. Le délai ne court que pendant la
// lecture d'une commande commencée.
package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/PiotrGc/kv-go/internal/resp"
	"github.com/PiotrGc/kv-go/internal/store"
)

// Valeurs par défaut quand le champ correspondant de Server vaut 0.
const (
	DefaultMaxClients   = 1000
	DefaultReadTimeout  = 10 * time.Second // pour finir une commande commencée
	DefaultWriteTimeout = 30 * time.Second // sans que le client accepte un seul octet
)

// Server relie une socket d'écoute aux commandes. Les champs se règlent avant Serve.
// Un Server ne sert qu'une fois : après Shutdown, on en crée un autre.
type Server struct {
	// DB : les données, partagées par tous les clients. nil = un store vide, créé par Serve.
	DB *store.Store
	// MaxClients : nombre maximum de clients connectés en même temps. Au-delà, le nouveau client
	// reçoit « -ERR max number of clients reached » et il est fermé, comme avec Redis.
	MaxClients int
	// Password : le mot de passe que chaque client doit donner avec AUTH avant toute autre commande (V1.8,
	// voir auth.go). Vide = aucun.
	Password string
	// ReadTimeout : temps maximum pour recevoir une commande, à partir de son premier octet.
	// Un client qui commence une commande sans la finir est coupé (attaque slowloris).
	ReadTimeout time.Duration
	// WriteTimeout : temps maximum pendant lequel le client peut ne rien accepter. Il est relancé
	// à chaque envoi (voir deadlineConn).
	WriteTimeout time.Duration
	// Logf écrit une ligne de journal. nil = log.Printf.
	Logf func(format string, args ...any)
	// Cluster : le nœud Raft de ce serveur (V2.3, voir cluster.go). nil = un kv-go seul, comme avant.
	Cluster *Cluster
	// Metrics : les compteurs de commandes et de clients (voir metrics.go). nil = aucune mesure.
	Metrics *Metrics

	// État interne, protégé par mu (un verrou qu'une seule goroutine peut tenir à la fois).
	mu      sync.Mutex
	ln      net.Listener
	conns   map[net.Conn]struct{} // les clients connectés (une map utilisée comme ensemble)
	closing bool                  // Shutdown a commencé
	stopExp chan struct{}         // fermé par Shutdown pour arrêter le ménage actif des clés expirées
	wg      sync.WaitGroup        // compte les clients en cours, pour que Shutdown sache quand c'est fini
}

// Serve accepte les clients de ln et traite chacun dans sa propre goroutine, jusqu'à ce que ln soit
// fermé (par Shutdown). Rend nil dans ce cas.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	s.ln = ln
	if s.conns == nil {
		s.conns = map[net.Conn]struct{}{}
	}
	if s.DB == nil {
		s.DB = store.New()
	}
	// Le ménage actif tourne dans sa propre goroutine tant que le serveur tourne (V0.3).
	// En cluster, c'est le chef qui le décide pour tous (Cluster.tick).
	s.stopExp = make(chan struct{})
	if s.Cluster == nil {
		go s.DB.RunExpirer(s.stopExp)
	}
	s.mu.Unlock()

	// Sémaphore : un channel de capacité MaxClients. Prendre une place = y envoyer une valeur.
	sem := make(chan struct{}, valeur(s.MaxClients, DefaultMaxClients))
	var backoff time.Duration
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil // arrêt normal
			}
			// Erreur souvent passagère (plus de descripteurs de fichiers libres…) : on attend de plus
			// en plus longtemps (5 ms → 1 s), puis on réessaie, au lieu d'arrêter le serveur.
			backoff = min(max(2*backoff, 5*time.Millisecond), time.Second)
			s.logf("Accept : %v ; nouvel essai dans %v", err, backoff)
			time.Sleep(backoff)
			continue
		}
		backoff = 0

		// select avec default : prendre une place SANS attendre. Si tout est plein, on refuse tout de
		// suite. L'écriture ne peut pas bloquer : la socket est neuve, son tampon d'envoi est vide.
		select {
		case sem <- struct{}{}:
		default:
			conn.SetWriteDeadline(time.Now().Add(time.Second))
			io.WriteString(conn, "-ERR max number of clients reached\r\n")
			conn.Close()
			s.Metrics.refus()
			continue
		}
		if !s.track(conn) {
			conn.Close() // Shutdown a commencé entre Accept et ici
			<-sem
			return nil
		}
		// go : handleConn tourne en parallèle, et la boucle retourne tout de suite à Accept.
		go func() {
			s.Metrics.connexion(+1)
			defer func() {
				s.Metrics.connexion(-1)
				s.untrack(conn)
				<-sem // rend la place
			}()
			s.handleConn(conn)
		}()
	}
}

// handleConn lit les commandes d'un client l'une après l'autre, jusqu'à ce qu'il parte.
func (s *Server) handleConn(conn net.Conn) {
	// defer : s'exécute à la sortie de la fonction, quel que soit le chemin pris.
	defer conn.Close()
	// Un panic dans une commande ne doit tuer que cette connexion. Dans une goroutine, un panic non
	// rattrapé arrêterait tout le programme.
	defer func() {
		if r := recover(); r != nil {
			s.logf("panic pendant le traitement de %s : %v", conn.RemoteAddr(), r)
		}
	}()

	br := resp.NewReader(conn)
	// Les réponses s'accumulent dans bw et partent ensemble (voir plus bas). deadlineConn relance le
	// délai d'écriture à chaque envoi, y compris quand bw se vide tout seul parce qu'il est plein.
	bw := bufio.NewWriterSize(&deadlineConn{conn, valeur(s.WriteTimeout, DefaultWriteTimeout)}, 16<<10)

	authenticated := s.Password == ""
	for {
		// Attente de la commande suivante, sans limite de temps. Ordre important : on retire le délai
		// PUIS on regarde closing. Si Shutdown passe juste avant, on voit closing ; s'il passe juste
		// après, son délai « maintenant » remplace notre « pas de délai », et Peek s'arrête.
		conn.SetReadDeadline(time.Time{})
		if s.isClosing() {
			return
		}
		// Peek(1) attend le premier octet sans le consommer : le parser le lira ensuite.
		if _, err := br.Peek(1); err != nil {
			return // client parti, ou arrêt du serveur
		}

		// Le premier octet est là : la commande entière doit arriver avant ReadTimeout.
		conn.SetReadDeadline(time.Now().Add(valeur(s.ReadTimeout, DefaultReadTimeout)))
		read := resp.ReadCommand
		if !authenticated {
			read = resp.ReadUnauthenticated // de toutes petites limites tant que le client est un inconnu
		}
		args, err := read(br)
		if err != nil {
			// errors.As : l'erreur est-elle une *resp.ProtocolError ? Si oui, pe pointe dessus.
			var pe *resp.ProtocolError
			if errors.As(err, &pe) {
				resp.WriteError(bw, "ERR "+pe.Error())
				bw.Flush()
				lingeringClose(conn)
			}
			return // sinon : client parti en pleine commande, ou délai dépassé
		}
		s.Metrics.commande(args[0])
		switch {
		case s.Password != "" && strings.EqualFold(string(args[0]), "AUTH"):
			// Comme Redis, un AUTH raté ne retire pas l'accès déjà obtenu.
			authenticated = s.auth(bw, args) || authenticated
		case !authenticated:
			resp.WriteError(bw, errNoAuth)
		case s.Cluster != nil:
			if m := s.Cluster.execute(bw, args); m != nil {
				if err := s.receivePhoto(conn, br, bw, m); err != nil {
					resp.WriteError(bw, "ERR "+err.Error())
				}
				bw.Flush()
				return
			}
		default:
			execute(s.DB, bw, args)
		}

		// Pipelining : si d'autres commandes sont déjà arrivées (Buffered > 0), on les traite avant
		// d'envoyer. 1000 PING reçus d'un coup partent ainsi en quelques envois au lieu de 1000.
		if br.Buffered() == 0 {
			if err := bw.Flush(); err != nil {
				return // le client ne lit plus
			}
		}
	}
}

// deadlineConn relance le délai d'écriture avant chaque envoi. Un délai fixé une seule fois
// expirerait au milieu d'une longue session, alors que le client lit normalement.
type deadlineConn struct {
	net.Conn
	timeout time.Duration
}

// Write relance le délai d'écriture, puis envoie p.
func (d *deadlineConn) Write(p []byte) (int, error) {
	d.SetWriteDeadline(time.Now().Add(d.timeout))
	return d.Conn.Write(p)
}

// track ajoute conn aux clients suivis. Rend false si Shutdown a déjà commencé.
// wg.Add se fait sous le même verrou que le test de closing : Shutdown ne peut pas commencer à
// attendre (wg.Wait) pendant qu'un nouveau client s'ajoute.
func (s *Server) track(conn net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.conns[conn] = struct{}{}
	s.wg.Add(1)
	return true
}

// untrack retire conn des clients suivis.
func (s *Server) untrack(conn net.Conn) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
	s.wg.Done()
}

// isClosing dit si Shutdown a commencé (lecture protégée par le verrou).
func (s *Server) isClosing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

// Shutdown arrête le serveur : plus de nouveaux clients, et les clients connectés sont fermés dès
// qu'ils ont fini leur commande en cours. Si ctx expire avant, les connexions sont coupées net.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.closing = true
	ln := s.ln
	if s.stopExp != nil {
		close(s.stopExp) // arrête le ménage actif
		s.stopExp = nil
	}
	// Un délai « maintenant » réveille les goroutines qui attendent une commande (Peek).
	for c := range s.conns {
		c.SetReadDeadline(time.Now())
	}
	s.mu.Unlock()
	if ln != nil {
		ln.Close() // débloque Accept, et Serve se termine
	}

	// wg.Wait bloque : on l'attend dans une goroutine, pour pouvoir abandonner si ctx expire.
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		for c := range s.conns {
			c.Close()
		}
		s.mu.Unlock()
		return ctx.Err()
	}
}

// lingeringClose ferme en douceur après une erreur de protocole. Si on fermait alors que des
// octets reçus n'ont pas été lus, le système enverrait un « reset » au client, qui pourrait perdre
// notre message d'erreur. On ferme notre sens d'écriture, puis on lit et jette ce qui arrive
// encore, 1 s ou 256 Kio au maximum. Même méthode que le Serveur HTTP.
func lingeringClose(conn net.Conn) {
	// Assertion de type : CloseWrite n'existe que sur les connexions TCP.
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.CloseWrite()
	}
	conn.SetReadDeadline(time.Now().Add(time.Second))
	io.Copy(io.Discard, io.LimitReader(conn, 256<<10))
}

// logf écrit une ligne de journal avec s.Logf, ou log.Printf si aucun n'est fourni.
func (s *Server) logf(format string, args ...any) {
	if s.Logf != nil {
		s.Logf(format, args...)
		return
	}
	log.Printf(format, args...)
}

// valeur rend v, ou def si v vaut zéro.
func valeur[T time.Duration | int](v, def T) T {
	if v == 0 {
		return def
	}
	return v
}
