// Tests d'intégration des commandes de la V0.2 (SET, GET, DEL, EXISTS, INCR, DECR, INCRBY, KEYS) :
// les réponses exactes, octet par octet, et les erreurs au mot près de Redis.
package server

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
)

func TestCommandesDonnees(t *testing.T) {
	c := connecter(t, lancer(t, &Server{}))
	const nonEntier = "-ERR value is not an integer or out of range\r\n"
	cas := []struct{ nom, req, attendu string }{
		{"GET absente", cmd("GET", "a"), "$-1\r\n"},
		{"SET", cmd("SET", "a", "bonjour"), "+OK\r\n"},
		{"GET", cmd("GET", "a"), "$7\r\nbonjour\r\n"},
		{"SET binaire", cmd("SET", "b", "x\r\ny"), "+OK\r\n"},
		{"GET binaire", cmd("GET", "b"), "$4\r\nx\r\ny\r\n"},
		{"SET avec option inconnue", cmd("SET", "a", "1", "NIMP"), "-ERR syntax error\r\n"},
		{"SET sans valeur", cmd("SET", "a"), "-ERR wrong number of arguments for 'set' command\r\n"},
		{"EXISTS avec doublon", cmd("EXISTS", "a", "a", "z"), ":2\r\n"},
		{"DEL", cmd("DEL", "a", "z"), ":1\r\n"},
		{"DEL sans clé", cmd("DEL"), "-ERR wrong number of arguments for 'del' command\r\n"},
		{"INCR absente", cmd("INCR", "n"), ":1\r\n"},
		{"INCRBY", cmd("INCRBY", "n", "41"), ":42\r\n"},
		{"DECR", cmd("DECR", "n"), ":41\r\n"},
		{"INCRBY négatif", cmd("INCRBY", "n", "-50"), ":-9\r\n"},
		{"GET d'un compteur", cmd("GET", "n"), "$2\r\n-9\r\n"},
		{"INCR sur du texte", cmd("INCR", "b"), nonEntier},
		{"INCRBY pas entier", cmd("INCRBY", "n", "1.5"), nonEntier},
		{"INCRBY avec +", cmd("INCRBY", "n", "+1"), nonEntier},
		{"SET du maximum", cmd("SET", "m", "9223372036854775807"), "+OK\r\n"},
		{"INCR qui déborde", cmd("INCR", "m"), "-ERR increment or decrement would overflow\r\n"},
		{"KEYS sans résultat", cmd("KEYS", "zzz*"), "*0\r\n"},
		{"KEYS", cmd("KEYS", "m"), "*1\r\n$1\r\nm\r\n"},
		{"minuscules", cmd("get", "m"), "$19\r\n9223372036854775807\r\n"},
	}
	for _, cs := range cas {
		t.Run(cs.nom, func(t *testing.T) { echanger(t, c, cs.req, cs.attendu) })
	}
}

// TestDonneesPartagees : ce qu'un client écrit, un autre client le lit (le store est commun).
func TestDonneesPartagees(t *testing.T) {
	addr := lancer(t, &Server{})
	echanger(t, connecter(t, addr), cmd("SET", "k", "v"), "+OK\r\n")
	echanger(t, connecter(t, addr), cmd("GET", "k"), "$1\r\nv\r\n")
}

// TestIncrCentClients : le test de passage de la V0.2. 100 clients envoient chacun 1000 INCR sur la
// même clé (en pipeline, pour aller vite) : le total doit valoir exactement 100 000.
func TestIncrCentClients(t *testing.T) {
	addr := lancer(t, &Server{})
	var lot strings.Builder
	for range 1000 {
		lot.WriteString(cmd("INCR", "compteur"))
	}
	var wg sync.WaitGroup
	for range 100 {
		c := connecter(t, addr) // connecter appelle t.Fatal : on l'appelle hors des goroutines
		wg.Add(1)
		go func() {
			defer wg.Done()
			io.WriteString(c, lot.String())
			// Les 1000 réponses sont des entiers « :n\r\n » : on les lit jusqu'au dernier \r\n.
			buf := make([]byte, 64<<10)
			for lus, fins := 0, 0; fins < 1000; {
				n, err := c.Read(buf)
				if err != nil {
					t.Errorf("lecture des réponses : %v après %d octets", err, lus)
					return
				}
				lus += n
				fins += strings.Count(string(buf[:n]), "\n")
			}
		}()
	}
	wg.Wait()
	echanger(t, connecter(t, addr), cmd("GET", "compteur"), fmt.Sprintf("$6\r\n%d\r\n", 100000))
}
