// Tests du mini serveur HTTP de la page /metrics : les réponses à l'octet près, les refus (400, 404, 405,
// 414, 431), les clients muets ou trop nombreux, l'arrêt propre, et un vrai client net/http.
package metrics

import (
	"context"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

// demarrerHTTP lance un Server sur 127.0.0.1 et un port libre, avec une page qui contient « demo_total 7 ».
func demarrerHTTP(t *testing.T, s *Server) string {
	t.Helper()
	r := NewRegistry()
	r.Counter("demo_total", "Un compteur de démonstration.").Add(7)
	s.Registry = r
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fini := make(chan error, 1)
	go func() { fini <- s.Serve(ln) }()
	t.Cleanup(func() {
		s.Shutdown(context.Background())
		if err := <-fini; err != nil {
			t.Errorf("Serve : %v", err)
		}
	})
	return ln.Addr().String()
}

// echanger envoie des octets bruts et rend tout ce que le serveur répond jusqu'à la fermeture.
func echanger(t *testing.T, addr, brut string) string {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second)) // garde-fou : le test échoue au lieu de bloquer
	io.WriteString(conn, brut)
	rep, _ := io.ReadAll(conn)
	return string(rep)
}

const pageDemo = "# HELP demo_total Un compteur de démonstration.\n# TYPE demo_total counter\ndemo_total 7\n"

func TestPageMetrics(t *testing.T) {
	addr := demarrerHTTP(t, &Server{})
	attendu := "HTTP/1.1 200 OK\r\n" +
		"Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n" +
		"Content-Length: " + strconv.Itoa(len(pageDemo)) + "\r\n" +
		"Cache-Control: no-store\r\n" +
		"Connection: close\r\n\r\n" + pageDemo
	if rep := echanger(t, addr, "GET /metrics HTTP/1.1\r\nHost: kv-go:9121\r\nAccept: */*\r\n\r\n"); rep != attendu {
		t.Errorf("réponse :\n%q\nattendu :\n%q", rep, attendu)
	}
	// HTTP/1.0, une requête dans l'URL, et des fins de ligne \n seules : acceptés aussi.
	if rep := echanger(t, addr, "GET /metrics?x=1 HTTP/1.0\n\n"); !strings.HasSuffix(rep, pageDemo) {
		t.Errorf("HTTP/1.0 : %q", rep)
	}
}

func TestHeadSansCorps(t *testing.T) {
	addr := demarrerHTTP(t, &Server{})
	rep := echanger(t, addr, "HEAD /metrics HTTP/1.1\r\nHost: a\r\n\r\n")
	if !strings.HasPrefix(rep, "HTTP/1.1 200 OK\r\n") || !strings.Contains(rep, "Content-Length: "+strconv.Itoa(len(pageDemo))+"\r\n") ||
		!strings.HasSuffix(rep, "\r\n\r\n") {
		t.Errorf("HEAD : %q", rep)
	}
}

func TestRefus(t *testing.T) {
	addr := demarrerHTTP(t, &Server{})
	cas := []struct{ nom, requete, debut string }{
		{"autre chemin", "GET / HTTP/1.1\r\n\r\n", "HTTP/1.1 404 Not Found\r\n"},
		{"chemin voisin", "GET /metricsx HTTP/1.1\r\n\r\n", "HTTP/1.1 404 Not Found\r\n"},
		{"autre méthode", "POST /metrics HTTP/1.1\r\nContent-Length: 0\r\n\r\n", "HTTP/1.1 405 Method Not Allowed\r\n"},
		{"illisible", "n'importe quoi\r\n\r\n", "HTTP/1.1 400 Bad Request\r\n"},
		{"version inconnue", "GET /metrics SPDY/3\r\n\r\n", "HTTP/1.1 400 Bad Request\r\n"},
		{"ligne trop longue", "GET /" + strings.Repeat("a", 9<<10) + " HTTP/1.1\r\n\r\n", "HTTP/1.1 414 URI Too Long\r\n"},
		{"en-têtes trop gros", "GET /metrics HTTP/1.1\r\nX: " + strings.Repeat("a", 9<<10) + "\r\n\r\n", "HTTP/1.1 431 Request Header Fields Too Large\r\n"},
		// Chaque ligne est courte, mais le total dépasse 8 Kio : le budget compte TOUS les en-têtes ensemble.
		{"trop d'en-têtes", "GET /metrics HTTP/1.1\r\n" + strings.Repeat("X: "+strings.Repeat("a", 60)+"\r\n", 200) + "\r\n", "HTTP/1.1 431 Request Header Fields Too Large\r\n"},
	}
	for _, c := range cas {
		t.Run(c.nom, func(t *testing.T) {
			rep := echanger(t, addr, c.requete)
			if !strings.HasPrefix(rep, c.debut) {
				t.Fatalf("réponse %q, attendu %q", rep, c.debut)
			}
			if strings.Contains(rep, "demo_total") {
				t.Error("une requête refusée ne doit pas recevoir la page")
			}
		})
	}
	if rep := echanger(t, addr, "POST /metrics HTTP/1.1\r\n\r\n"); !strings.Contains(rep, "\r\nAllow: GET, HEAD\r\n") {
		t.Errorf("405 sans Allow : %q", rep)
	}
}

// Un client qui se connecte sans rien envoyer est coupé après Timeout (la parade à slowloris).
func TestClientMuet(t *testing.T) {
	addr := demarrerHTTP(t, &Server{Timeout: 200 * time.Millisecond})
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	debut := time.Now()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	io.ReadAll(conn) // rend quand le serveur ferme
	if d := time.Since(debut); d > 2*time.Second {
		t.Errorf("client muet coupé après %v, attendu ~200 ms", d)
	}
}

// Au-delà de MaxConns, une connexion est fermée tout de suite, sans réponse : seul Prometheus vient ici.
func TestTropDeConnexions(t *testing.T) {
	addr := demarrerHTTP(t, &Server{MaxConns: 1, Timeout: 3 * time.Second})
	occupe, err := net.Dial("tcp", addr) // prend la seule place, sans rien envoyer
	if err != nil {
		t.Fatal(err)
	}
	defer occupe.Close()
	time.Sleep(100 * time.Millisecond) // laisser au serveur le temps d'accepter la première
	debut := time.Now()
	rep := echanger(t, addr, "GET /metrics HTTP/1.1\r\n\r\n")
	if rep != "" || time.Since(debut) > time.Second {
		t.Errorf("la connexion en trop a reçu %q après %v ; attendu : fermée tout de suite", rep, time.Since(debut))
	}
}

// Un vrai client HTTP (celui de la bibliothèque standard, comme Prometheus) lit la page.
func TestClientNetHTTP(t *testing.T) {
	addr := demarrerHTTP(t, &Server{})
	rep, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer rep.Body.Close()
	corps, _ := io.ReadAll(rep.Body)
	if rep.StatusCode != 200 || string(corps) != pageDemo || rep.Header.Get("Content-Type") != ContentType {
		t.Errorf("statut %d, Content-Type %q, corps %q", rep.StatusCode, rep.Header.Get("Content-Type"), corps)
	}
}

// Shutdown ferme l'écoute et attend les connexions en cours : Serve rend nil.
func TestShutdown(t *testing.T) {
	s := &Server{Registry: NewRegistry()}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fini := make(chan error, 1)
	go func() { fini <- s.Serve(ln) }()
	time.Sleep(50 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-fini; err != nil {
		t.Errorf("Serve après Shutdown : %v", err)
	}
	if _, err := net.Dial("tcp", ln.Addr().String()); err == nil {
		t.Error("le port écoute encore après Shutdown")
	}
}
