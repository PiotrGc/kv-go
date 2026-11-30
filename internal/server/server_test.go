// Tests d'intégration du serveur : une vraie socket TCP, des octets envoyés à la main, et les
// réponses vérifiées octet par octet.
package server

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/PiotrGc/kv-go/internal/store"
)

// lancer démarre srv sur un port libre de 127.0.0.1 et l'arrête à la fin du test.
func lancer(t *testing.T, srv *Server) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if srv.Logf == nil {
		srv.Logf = t.Logf
	}
	go srv.Serve(ln)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
	})
	return ln.Addr().String()
}

// connecter ouvre une connexion avec un délai global de 5 s (un test bloqué échoue au lieu de pendre).
func connecter(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	c.SetDeadline(time.Now().Add(5 * time.Second))
	t.Cleanup(func() { c.Close() })
	return c
}

// cmd encode une commande en RESP, comme le ferait redis-cli.
func cmd(args ...string) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&sb, "$%d\r\n%s\r\n", len(a), a)
	}
	return sb.String()
}

// echanger envoie req et lit exactement len(attendu) octets de réponse.
func echanger(t *testing.T, c net.Conn, req, attendu string) {
	t.Helper()
	if _, err := io.WriteString(c, req); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(attendu))
	if _, err := io.ReadFull(c, got); err != nil {
		t.Fatalf("lecture de la réponse à %q : %v (reçu %q)", req, err, got)
	}
	if string(got) != attendu {
		t.Fatalf("réponse à %q : %q, attendu %q", req, got, attendu)
	}
}

func TestCommandes(t *testing.T) {
	c := connecter(t, lancer(t, &Server{}))
	cas := []struct{ nom, req, attendu string }{
		{"PING", cmd("PING"), "+PONG\r\n"},
		{"PING avec message", cmd("PING", "salut"), "$5\r\nsalut\r\n"},
		{"minuscules", cmd("ping"), "+PONG\r\n"},
		{"ECHO", cmd("ECHO", "a\r\nb"), "$4\r\na\r\nb\r\n"},
		{"ECHO sans argument", cmd("ECHO"), "-ERR wrong number of arguments for 'echo' command\r\n"},
		{"ECHO avec trop d'arguments", cmd("ECHO", "a", "b"), "-ERR wrong number of arguments for 'echo' command\r\n"},
		{"PING avec trop d'arguments", cmd("PING", "a", "b"), "-ERR wrong number of arguments for 'ping' command\r\n"},
		{"commande inconnue", cmd("NIMP", "a", "b"), "-ERR unknown command 'NIMP', with args beginning with: 'a' 'b' \r\n"},
		{"commande inconnue sans argument", cmd("nimp"), "-ERR unknown command 'nimp', with args beginning with: \r\n"},
	}
	// Tous sur la même connexion : une erreur de commande ne la ferme pas.
	for _, cs := range cas {
		t.Run(cs.nom, func(t *testing.T) { echanger(t, c, cs.req, cs.attendu) })
	}
}

// TestInconnueNettoyee : le nom d'une commande inconnue est renvoyé dans l'erreur. S'il contient
// \r\n, il ne doit pas pouvoir fabriquer une fausse réponse.
func TestInconnueNettoyee(t *testing.T) {
	c := connecter(t, lancer(t, &Server{}))
	echanger(t, c, cmd("X\r\n+OK"), "-ERR unknown command 'X  +OK', with args beginning with: \r\n")
}

// TestInconnueTronquee : comme Redis, les arguments cités dans l'erreur s'arrêtent vers 128 caractères.
func TestInconnueTronquee(t *testing.T) {
	c := connecter(t, lancer(t, &Server{}))
	long := strings.Repeat("a", 300)
	echanger(t, c, cmd("NIMP", long, "b"),
		"-ERR unknown command 'NIMP', with args beginning with: '"+strings.Repeat("a", 128)+"' \r\n")
}

// TestPipelining : 1000 commandes envoyées d'un coup reçoivent 1000 réponses, dans l'ordre.
func TestPipelining(t *testing.T) {
	c := connecter(t, lancer(t, &Server{}))
	var req, attendu strings.Builder
	for i := range 1000 {
		n := fmt.Sprint(i)
		req.WriteString(cmd("PING", n))
		fmt.Fprintf(&attendu, "$%d\r\n%s\r\n", len(n), n)
	}
	echanger(t, c, req.String(), attendu.String())
}

// TestErreurDeProtocole : des octets qui ne sont pas du RESP reçoivent une erreur, puis la
// connexion est fermée (on ne sait plus où commence la commande suivante).
func TestErreurDeProtocole(t *testing.T) {
	c := connecter(t, lancer(t, &Server{}))
	echanger(t, c, "*1\r\n$x\r\n", "-ERR Protocol error: invalid bulk length\r\n")
	if n, err := c.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("après l'erreur de protocole : %d octet(s), %v, attendu io.EOF (connexion fermée)", n, err)
	}
}

// TestErreurDeProtocoleAvecSuite : la même erreur, mais le client a déjà envoyé 200 Kio derrière.
// Si le serveur fermait sans lire ces octets, le système enverrait un reset, et le client pourrait
// perdre le message d'erreur (c'est le cas sous Windows). La fermeture en douceur l'évite.
func TestErreurDeProtocoleAvecSuite(t *testing.T) {
	c := connecter(t, lancer(t, &Server{}))
	echanger(t, c, "*1\r\n$x\r\n"+strings.Repeat("a", 200<<10), "-ERR Protocol error: invalid bulk length\r\n")
}

// TestClientQuiNeLitPas : un client envoie des commandes sans jamais lire les réponses. Le serveur
// est bloqué en écriture : il doit couper ce client après WriteTimeout au lieu d'attendre toujours.
func TestClientQuiNeLitPas(t *testing.T) {
	srv := &Server{WriteTimeout: 200 * time.Millisecond}
	c := connecter(t, lancer(t, srv))
	// 128 ECHO de 1 Mio : 128 Mio de réponses, bien plus que les tampons réseau. L'envoi se fait dans
	// une goroutine : quand le serveur ne lit plus, notre écriture bloque elle aussi.
	go func() {
		un := cmd("ECHO", strings.Repeat("a", 1<<20))
		for range 128 {
			if _, err := io.WriteString(c, un); err != nil {
				return
			}
		}
	}()
	// D'abord attendre que le serveur ait enregistré la connexion : sans ça, on voyait parfois
	// « 0 connexion » avant même l'Accept, et le test passait pour une mauvaise raison (trouvé par
	// une mutation qui survivait une fois sur six).
	if !attendreConns(srv, 1, 2*time.Second) {
		t.Fatal("le serveur n'a jamais enregistré la connexion")
	}
	if !attendreConns(srv, 0, 4*time.Second) {
		t.Fatal("le client qui ne lit pas ses réponses est toujours connecté après 4 s")
	}
}

// attendreConns attend que le serveur ait exactement n connexions suivies, au plus d.
func attendreConns(srv *Server, n int, d time.Duration) bool {
	for debut := time.Now(); time.Since(debut) < d; time.Sleep(20 * time.Millisecond) {
		srv.mu.Lock()
		got := len(srv.conns)
		srv.mu.Unlock()
		if got == n {
			return true
		}
	}
	return false
}

// TestCommandeCommencee : un client qui commence une commande sans la finir est coupé au bout de
// ReadTimeout.
func TestCommandeCommencee(t *testing.T) {
	c := connecter(t, lancer(t, &Server{ReadTimeout: 200 * time.Millisecond}))
	io.WriteString(c, "*1\r\n$4\r\nPI")
	debut := time.Now()
	if _, err := c.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("commande jamais finie : %v, attendu io.EOF", err)
	}
	if d := time.Since(debut); d > 2*time.Second {
		t.Fatalf("coupé après %v, attendu vers 200 ms", d)
	}
}

// TestInactifGarde : un client qui ne dit rien entre deux commandes n'est PAS coupé. Les clients
// Redis (et les pools de connexions) gardent leur connexion ouverte pendant des heures.
func TestInactifGarde(t *testing.T) {
	c := connecter(t, lancer(t, &Server{ReadTimeout: 100 * time.Millisecond}))
	echanger(t, c, cmd("PING"), "+PONG\r\n")
	time.Sleep(400 * time.Millisecond) // 4 fois ReadTimeout, sans rien envoyer
	echanger(t, c, cmd("PING"), "+PONG\r\n")
}

// TestMaxClients : au-delà de MaxClients, le client suivant reçoit l'erreur de Redis puis est fermé,
// et une place libérée resert.
func TestMaxClients(t *testing.T) {
	addr := lancer(t, &Server{MaxClients: 2})
	a, b := connecter(t, addr), connecter(t, addr)
	echanger(t, a, cmd("PING"), "+PONG\r\n")
	echanger(t, b, cmd("PING"), "+PONG\r\n")

	c := connecter(t, addr)
	echanger(t, c, "", "-ERR max number of clients reached\r\n")
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("le client refusé n'a pas été fermé")
	}

	a.Close()
	time.Sleep(100 * time.Millisecond) // le serveur voit la fermeture et rend la place
	echanger(t, connecter(t, addr), cmd("PING"), "+PONG\r\n")
}

// TestPanicRattrapee : une commande qui panique ferme sa connexion, mais le serveur continue.
func TestPanicRattrapee(t *testing.T) {
	commands["PANIQUE"] = command{arity: 1, run: func(*store.Store, *bufio.Writer, [][]byte) { panic("test") }}
	t.Cleanup(func() { delete(commands, "PANIQUE") })
	addr := lancer(t, &Server{Logf: func(string, ...any) {}})

	c := connecter(t, addr)
	io.WriteString(c, cmd("PANIQUE"))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("la connexion de la commande qui panique est restée ouverte")
	}
	echanger(t, connecter(t, addr), cmd("PING"), "+PONG\r\n")
}

// TestArretPropre : Shutdown ferme les connexions inactives, et Serve se termine.
func TestArretPropre(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &Server{}
	fini := make(chan error, 1)
	go func() { fini <- srv.Serve(ln) }()

	c := connecter(t, ln.Addr().String())
	echanger(t, c, cmd("PING"), "+PONG\r\n")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown : %v (une connexion inactive l'a bloqué)", err)
	}
	if err := <-fini; err != nil {
		t.Fatalf("Serve a rendu %v, attendu nil", err)
	}
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("la connexion inactive est restée ouverte après l'arrêt")
	}
}
