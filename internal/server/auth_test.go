// Tests du mot de passe (V1.8) : rien ne passe avant AUTH, et l'accès appartient à une seule connexion.
package server

import (
	"io"
	"strings"
	"testing"

	"github.com/PiotrGc/kv-go/internal/store"
)

const (
	noauth    = "-NOAUTH Authentication required.\r\n"
	wrongpass = "-WRONGPASS invalid username-password pair or user is disabled.\r\n"
)

// TestAuth : le parcours complet, sur la même connexion puis sur une autre.
func TestAuth(t *testing.T) {
	db := store.New()
	db.Set("secret", []byte("valeur"))
	addr, r := avecMetriques(t, &Server{DB: db, Password: "motdepasse-de-test"})
	c := connecter(t, addr)
	// Toutes les commandes de la table, plus une inconnue : aucune ne passe, aucune n'en dit plus.
	for nom := range commands {
		if nom != "AUTH" {
			echanger(t, c, cmd(nom, "secret", "x"), noauth)
		}
	}
	echanger(t, c, cmd("NIMP"), noauth)
	for _, essai := range [][]string{
		{"AUTH", ""}, {"AUTH", "motdepasse-de-tesT"}, {"AUTH", "motdepasse-de-test "}, {"AUTH", "motdepasse"},
		{"AUTH", "root", "motdepasse-de-test"}, {"AUTH", "default", "faux"},
	} {
		echanger(t, c, cmd(essai...), wrongpass)
	}
	echanger(t, c, cmd("AUTH"), "-ERR wrong number of arguments for 'auth' command\r\n")
	echanger(t, c, cmd("AUTH", "a", "b", "motdepasse-de-test"), "-ERR wrong number of arguments for 'auth' command\r\n")
	echanger(t, c, cmd("GET", "secret"), noauth)
	if v, _ := db.Get("secret"); string(v) != "valeur" || db.Len() != 1 {
		t.Fatal("une commande refusée a changé les données")
	}

	echanger(t, c, cmd("auth", "motdepasse-de-test"), "+OK\r\n")
	echanger(t, c, cmd("GET", "secret"), "$6\r\nvaleur\r\n")
	echanger(t, c, cmd("AUTH", "faux"), wrongpass) // comme Redis : l'accès déjà obtenu reste
	echanger(t, c, cmd("PING"), "+PONG\r\n")

	autre := connecter(t, addr)
	echanger(t, autre, cmd("PING"), noauth)
	// Pipelining : AUTH et la suite partent ensemble, comme le font les bibliothèques clientes.
	echanger(t, autre, cmd("AUTH", "default", "motdepasse-de-test")+cmd("GET", "secret"), "+OK\r\n$6\r\nvaleur\r\n")

	if n := mesure(t, r, "kv_go_auth_failures_total"); n != 7 {
		t.Errorf("%v mots de passe refusés comptés, attendu 7", n)
	}
	if p := page(t, r); strings.Contains(p, "motdepasse") || mesure(t, r, `kv_go_commands_total{command="auth"}`) != 11 {
		t.Errorf("la page doit compter 11 AUTH, sans aucun mot de passe :\n%s", p)
	}
}

// TestAuthSansMotDePasse : sans mot de passe réglé, tout passe comme avant, et AUTH est une erreur.
func TestAuthSansMotDePasse(t *testing.T) {
	c := connecter(t, lancer(t, &Server{}))
	echanger(t, c, cmd("PING"), "+PONG\r\n")
	echanger(t, c, cmd("AUTH", "x"), "-ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?\r\n")
}

// TestInconnuLimite : avant AUTH, une grosse commande est refusée à l'annonce et la connexion est fermée.
// Après AUTH, les limites normales reviennent.
func TestInconnuLimite(t *testing.T) {
	addr := lancer(t, &Server{Password: "motdepasse-de-test"})
	for _, c := range []struct{ req, attendu string }{
		{"*11\r\n", "-ERR Protocol error: unauthenticated multibulk length\r\n"},
		{"*2\r\n$4\r\nAUTH\r\n$2049\r\n", "-ERR Protocol error: unauthenticated bulk length\r\n"},
		{"*" + strings.Repeat("0", 200), "-ERR Protocol error: line too long\r\n"},
	} {
		conn := connecter(t, addr)
		echanger(t, conn, c.req, c.attendu)
		if n, err := conn.Read(make([]byte, 1)); err != io.EOF {
			t.Errorf("%q : connexion pas fermée (%d, %v)", c.req, n, err)
		}
	}
	conn := connecter(t, addr)
	gros := strings.Repeat("a", 100<<10)
	echanger(t, conn, cmd("AUTH", "motdepasse-de-test")+cmd("SET", "a", gros), "+OK\r\n+OK\r\n")
}
