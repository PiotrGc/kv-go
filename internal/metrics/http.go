// Le mini serveur HTTP de la page /metrics, écrit à la main (sans net/http).
// Utilisé par : cmd/kv-go, avec l'option -metrics-addr. Prometheus vient y lire la page toutes les 15 s.
// Il ne sait faire qu'une chose : répondre à GET (ou HEAD) /metrics, une seule requête par connexion,
// puis fermer. Tout le reste reçoit une erreur. C'est serveur-http en tout petit : un délai global,
// des limites de taille, une limite de connexions, un arrêt propre et une fermeture en douceur.
package metrics

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"
)

// Valeurs par défaut quand le champ correspondant de Server vaut 0.
const (
	DefaultHTTPTimeout  = 5 * time.Second // pour recevoir la requête ET envoyer la réponse
	DefaultHTTPMaxConns = 16              // seul Prometheus vient ici : 16 places suffisent largement
	maxLigne            = 8 << 10         // longueur maximale de la ligne de requête (8 Kio)
	maxEnTetes          = 8 << 10         // taille maximale de tous les en-têtes ensemble (8 Kio)
)

// errTropLong : une ligne dépasse la limite. Le serveur répond alors 414 ou 431, sans tout lire.
var errTropLong = errors.New("ligne trop longue")

// statusText : le texte des seuls codes que ce serveur envoie.
var statusText = map[int]string{
	200: "OK",
	400: "Bad Request",
	404: "Not Found",
	405: "Method Not Allowed",
	414: "URI Too Long",
	431: "Request Header Fields Too Large",
	500: "Internal Server Error",
}

// Server sert la page de Registry. Les champs se règlent avant Serve ; un Server ne sert qu'une fois.
type Server struct {
	Registry *Registry
	// Timeout : délai global d'une connexion, de son ouverture à la fin de la réponse. Un délai global
	// (et pas « entre deux octets ») coupe aussi le client qui envoie un octet de temps en temps.
	Timeout time.Duration
	// MaxConns : connexions traitées en même temps. Au-delà, une nouvelle connexion est fermée tout de suite.
	MaxConns int

	mu      sync.Mutex
	ln      net.Listener
	conns   map[net.Conn]struct{}
	closing bool
	wg      sync.WaitGroup // compte les connexions en cours, pour que Shutdown sache quand tout est fini
}

// Serve accepte les connexions de ln, chacune dans sa goroutine, jusqu'à Shutdown. Rend nil dans ce cas.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	s.ln = ln
	s.conns = map[net.Conn]struct{}{}
	s.mu.Unlock()

	maxConns := s.MaxConns
	if maxConns == 0 {
		maxConns = DefaultHTTPMaxConns
	}
	sem := make(chan struct{}, maxConns) // sémaphore : une place par connexion traitée
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil // Shutdown a fermé ln
			}
			time.Sleep(50 * time.Millisecond) // erreur passagère (plus de descripteurs…) : on réessaie
			continue
		}
		select {
		case sem <- struct{}{}:
		default:
			conn.Close() // plein : on ferme sans répondre, ça ne coûte rien
			continue
		}
		if !s.suivre(conn) {
			conn.Close()
			<-sem
			return nil
		}
		go func() {
			defer func() {
				s.oublier(conn)
				<-sem
			}()
			s.gerer(conn)
		}()
	}
}

// suivre ajoute conn aux connexions en cours. false si Shutdown a commencé. wg.Add se fait sous le même
// verrou que le test de closing : Shutdown ne peut pas commencer à attendre pendant un ajout.
func (s *Server) suivre(conn net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.conns[conn] = struct{}{}
	s.wg.Add(1)
	return true
}

func (s *Server) oublier(conn net.Conn) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
	s.wg.Done()
}

// Shutdown ferme l'écoute, réveille les connexions en cours (délai « maintenant ») et les attend.
// Si ctx expire avant, elles sont fermées de force.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.closing = true
	if s.ln != nil {
		s.ln.Close()
	}
	for c := range s.conns {
		c.SetDeadline(time.Now())
	}
	s.mu.Unlock()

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

// gerer lit UNE requête, répond, et ferme.
func (s *Server) gerer(conn net.Conn) {
	defer conn.Close()
	timeout := s.Timeout
	if timeout == 0 {
		timeout = DefaultHTTPTimeout
	}
	conn.SetDeadline(time.Now().Add(timeout))
	br := bufio.NewReader(conn)

	// 1. La ligne de requête : « GET /metrics HTTP/1.1 ».
	ligne, err := lireLigne(br, maxLigne)
	if errors.Is(err, errTropLong) {
		s.repondreErreur(conn, 414, "")
		return
	}
	if err != nil {
		return // client parti, ou muet jusqu'au délai : rien à répondre
	}
	parties := strings.Split(ligne, " ")
	if len(parties) != 3 || (parties[2] != "HTTP/1.1" && parties[2] != "HTTP/1.0") {
		s.repondreErreur(conn, 400, "")
		return
	}
	methode, cible := parties[0], parties[1]

	// 2. Les en-têtes : on les lit jusqu'à la ligne vide, pour les consommer (on n'en utilise aucun).
	// Un budget total de 8 Kio : un client ne peut pas nous faire lire des en-têtes sans fin.
	reste := maxEnTetes
	for {
		l, err := lireLigne(br, reste)
		if errors.Is(err, errTropLong) {
			s.repondreErreur(conn, 431, "")
			return
		}
		if err != nil {
			return
		}
		if l == "" {
			break // la ligne vide : fin des en-têtes
		}
		reste -= len(l) + 2
		if reste <= 0 {
			s.repondreErreur(conn, 431, "")
			return
		}
	}

	// 3. La réponse. La cible peut porter une requête (« /metrics?x=1 ») : seul le chemin compte.
	chemin, _, _ := strings.Cut(cible, "?")
	switch {
	case chemin != "/metrics":
		s.repondreErreur(conn, 404, "")
	case methode != "GET" && methode != "HEAD":
		s.repondreErreur(conn, 405, "Allow: GET, HEAD\r\n")
	default:
		var page bytes.Buffer
		if err := s.Registry.WriteText(&page); err != nil {
			s.repondreErreur(conn, 500, "")
			return
		}
		// Cache-Control : une page de mesures n'est jamais réutilisable, chaque lecture doit être fraîche.
		ecrire(conn, 200, ContentType, "Cache-Control: no-store\r\n", page.Bytes(), methode == "HEAD")
		fermerEnDouceur(conn)
	}
}

// repondreErreur envoie une erreur en texte brut (« 404 Not Found »), puis ferme en douceur.
func (s *Server) repondreErreur(conn net.Conn, code int, enTetes string) {
	corps := fmt.Sprintf("%d %s\n", code, statusText[code])
	ecrire(conn, code, "text/plain; charset=utf-8", enTetes, []byte(corps), false)
	fermerEnDouceur(conn)
}

// ecrire envoie la ligne de statut, les en-têtes et le corps (sauf pour HEAD : mêmes en-têtes, sans corps).
// Content-Length dit où finit le corps, et « Connection: close » qu'il n'y aura pas d'autre réponse.
func ecrire(w io.Writer, code int, typ, enTetes string, corps []byte, sansCorps bool) {
	var b bytes.Buffer
	fmt.Fprintf(&b, "HTTP/1.1 %d %s\r\nContent-Type: %s\r\nContent-Length: %d\r\n%sConnection: close\r\n\r\n",
		code, statusText[code], typ, len(corps), enTetes)
	if !sansCorps {
		b.Write(corps)
	}
	w.Write(b.Bytes()) // une seule écriture : en-têtes et corps partent ensemble
}

// lireLigne lit jusqu'au \n (le \r qui le précède est retiré), au plus max octets. Au-delà, errTropLong :
// on arrête de lire sans garder en mémoire une ligne qu'un client pourrait rendre infinie.
func lireLigne(br *bufio.Reader, max int) (string, error) {
	var sb strings.Builder
	for {
		b, err := br.ReadByte()
		if err != nil {
			return "", err
		}
		if b == '\n' {
			return strings.TrimSuffix(sb.String(), "\r"), nil
		}
		if sb.Len() >= max {
			return "", errTropLong
		}
		sb.WriteByte(b)
	}
}

// fermerEnDouceur : fermer une socket dont des octets reçus n'ont pas été lus fait envoyer un reset (RST),
// qui peut effacer chez le client la réponse qu'il n'a pas encore lue. On ferme donc d'abord notre sens
// d'écriture (le client voit la fin de la réponse), puis on lit et jette ce qui arrive encore, pendant
// 1 s ou 64 Kio au plus. La même méthode que serveur-http et kv-go.
func fermerEnDouceur(conn net.Conn) {
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.CloseWrite()
	}
	conn.SetReadDeadline(time.Now().Add(time.Second))
	io.Copy(io.Discard, io.LimitReader(conn, 64<<10))
}
