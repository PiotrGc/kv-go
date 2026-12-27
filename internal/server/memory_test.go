// Tests d'intégration de la V0.4 : l'erreur OOM au mot près de Redis, INFO, et un client qui ne lit
// pas ses réponses ne gêne pas les autres.
package server

import (
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PiotrGc/kv-go/internal/store"
)

func TestMemoirePleine(t *testing.T) {
	db := store.New()
	db.MaxMemory = 1 << 20
	c := connecter(t, lancer(t, &Server{DB: db}))
	gros := strings.Repeat("a", 600<<10)
	const oom = "-OOM command not allowed when used memory > 'maxmemory'.\r\n"

	echanger(t, c, cmd("SET", "x", gros), "+OK\r\n")
	echanger(t, c, cmd("SET", "y", gros), oom)
	echanger(t, c, cmd("INCR", "compteur"), ":1\r\n") // petit : il tient encore
	echanger(t, c, cmd("SET", "x", gros+gros), oom)   // remplacer par plus gros : refusé
	echanger(t, c, cmd("GET", "y"), "$-1\r\n")
	echanger(t, c, cmd("EXPIRE", "x", "100"), ":1\r\n") // EXPIRE, DEL, PERSIST n'ajoutent pas de données
	echanger(t, c, cmd("DEL", "x"), ":1\r\n")
	echanger(t, c, cmd("SET", "y", gros), "+OK\r\n")
}

// TestIncrMemoirePleine : un INCR qui crée une clé alors que la mémoire est pleine reçoit aussi
// l'erreur OOM (et pas « ERR »).
func TestIncrMemoirePleine(t *testing.T) {
	db := store.New()
	db.MaxMemory = 200 // « a = b » compte 130 octets, une seconde clé ne tient pas
	c := connecter(t, lancer(t, &Server{DB: db}))
	echanger(t, c, cmd("SET", "a", "b"), "+OK\r\n")
	echanger(t, c, cmd("INCR", "nouveau"), "-OOM command not allowed when used memory > 'maxmemory'.\r\n")
}

// TestInfoMemoire : INFO donne la mémoire utilisée et la limite, au format de Redis (« clé:valeur »).
func TestInfoMemoire(t *testing.T) {
	db := store.New()
	db.MaxMemory = 1000
	c := connecter(t, lancer(t, &Server{DB: db}))
	echanger(t, c, cmd("SET", "a", "b"), "+OK\r\n")
	info := "# Memory\r\nused_memory:130\r\nmaxmemory:1000\r\n"
	echanger(t, c, cmd("INFO"), "$"+strconv.Itoa(len(info))+"\r\n"+info+"\r\n")
	echanger(t, c, cmd("INFO", "memory"), "$"+strconv.Itoa(len(info))+"\r\n"+info+"\r\n")
}

// TestUnClientLentNeBloquePasLesAutres : pendant qu'un client envoie sans jamais lire ses réponses
// (et bloque donc sa propre goroutine en écriture), un autre client est servi tout de suite.
// Chez nous, la réponse d'un client ne s'accumule jamais en mémoire : elle part par un tampon fixe
// de 16 Kio, et l'écriture attend que le client lise (délai d'écriture : 30 s, voir V0.1).
func TestUnClientLentNeBloquePasLesAutres(t *testing.T) {
	addr := lancer(t, &Server{})
	lent := connecter(t, addr)
	go func() {
		un := cmd("ECHO", strings.Repeat("a", 1<<20))
		for range 64 {
			if _, err := io.WriteString(lent, un); err != nil {
				return
			}
		}
	}()
	time.Sleep(300 * time.Millisecond) // le client lent a bien rempli les tampons

	debut := time.Now()
	echanger(t, connecter(t, addr), cmd("PING"), "+PONG\r\n")
	if d := time.Since(debut); d > time.Second {
		t.Fatalf("PING servi en %v pendant qu'un autre client ne lit pas, attendu immédiat", d)
	}
}
