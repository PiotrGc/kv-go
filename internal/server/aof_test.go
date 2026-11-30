// Tests de la persistance (V0.5) de bout en bout : des commandes envoyées à un serveur qui écrit son
// journal, puis un « redémarrage » (un store neuf qui rejoue le journal), avec une fausse horloge.
package server

import (
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PiotrGc/kv-go/internal/aof"
	"github.com/PiotrGc/kv-go/internal/store"
)

// session lance un serveur sur db, avec le journal path branché (politique p), et rend son
// adresse et une fonction qui ferme le journal.
func session(t *testing.T, db *store.Store, path string, p aof.Policy) (addr string, fermer func()) {
	t.Helper()
	a, err := aof.Open(path, p)
	if err != nil {
		t.Fatal(err)
	}
	db.OnWrite = a.Append
	return lancer(t, &Server{DB: db}), func() { a.Close() }
}

// redemarrer rend un store neuf qui a rejoué le journal, sur l'horloge h.
func redemarrer(t *testing.T, path string, h *fausseHeure) *store.Store {
	t.Helper()
	db := store.New()
	db.Now = h.Now
	if _, truncated, err := Replay(db, path); err != nil || truncated {
		t.Fatalf("Replay : %v (coupé : %v)", err, truncated)
	}
	return db
}

func val(db *store.Store, k string) string {
	v, ok := db.Get(k)
	if !ok {
		return "(absente)"
	}
	return string(v)
}

// TestRedemarrage : le test de passage. SET, INCR, DEL, EXPIRE, PERSIST… puis un redémarrage :
// les valeurs et les échéances sont identiques.
func TestRedemarrage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	h := &fausseHeure{t: time.Unix(1_000_000, 0)}
	db := store.New()
	db.Now = h.Now
	addr, fermer := session(t, db, path, aof.Always)
	c := connecter(t, addr)
	for _, e := range []struct{ req, attendu string }{
		{cmd("SET", "a", "1"), "+OK\r\n"},
		{cmd("INCR", "n"), ":1\r\n"},
		{cmd("INCRBY", "n", "41"), ":42\r\n"},
		{cmd("SET", "supprimee", "x"), "+OK\r\n"},
		{cmd("DEL", "supprimee"), ":1\r\n"},
		{cmd("SET", "t", "v", "EX", "100"), "+OK\r\n"},
		{cmd("SET", "p", "v", "EX", "100"), "+OK\r\n"},
		{cmd("PERSIST", "p"), ":1\r\n"},
		{cmd("SET", "court", "v", "EX", "1"), "+OK\r\n"},
		{cmd("EXPIRE", "a", "50"), ":1\r\n"},
	} {
		echanger(t, c, e.req, e.attendu)
	}
	fermer()

	h.avancer(2 * time.Second) // le redémarrage a lieu 2 s plus tard
	db2 := redemarrer(t, path, h)
	for k, want := range map[string]string{"a": "1", "n": "42", "supprimee": "(absente)", "t": "v", "p": "v", "court": "(absente)"} {
		if got := val(db2, k); got != want {
			t.Errorf("après redémarrage, %s = %s, attendu %s", k, got, want)
		}
	}
	// Les échéances sont absolues : 100 s posées, 2 s écoulées → 98 s, pas 100.
	for k, want := range map[string]int64{"t": 98_000, "a": 48_000, "p": store.TTLNone} {
		if got := db2.TTL(k); got != want {
			t.Errorf("après redémarrage, TTL de %s = %d, attendu %d", k, got, want)
		}
	}
}

// TestRejeuExpirationPuisIncr : une clé expire, puis un INCR la recrée (sans échéance). Au
// redémarrage, elle doit valoir 1, sans échéance. Pour ça, l'expiration doit être écrite dans le
// journal (un DEL), comme le fait Redis : sinon le rejeu ferait 1 + 1 = 2, avec l'ancienne échéance,
// et la clé disparaîtrait au redémarrage.
func TestRejeuExpirationPuisIncr(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	h := &fausseHeure{t: time.Unix(1_000_000, 0)}
	db := store.New()
	db.Now = h.Now
	addr, fermer := session(t, db, path, aof.Always)
	c := connecter(t, addr)
	echanger(t, c, cmd("SET", "k", "1", "PX", "1000"), "+OK\r\n")
	h.avancer(2 * time.Second)
	echanger(t, c, cmd("INCR", "k"), ":1\r\n")
	fermer()

	h.avancer(time.Hour)
	db2 := redemarrer(t, path, h)
	if got, ttl := val(db2, "k"), db2.TTL("k"); got != "1" || ttl != store.TTLNone {
		t.Fatalf("après redémarrage : k = %s (TTL %d), attendu 1 sans échéance", got, ttl)
	}
}

// TestRejeuIncrAvantExpiration : l'inverse. Un INCR AVANT l'échéance garde l'échéance. Au
// redémarrage, bien après l'échéance, la clé ne doit plus exister. Le rejeu se fait donc « temps
// arrêté » : sinon l'échéance déjà passée supprimerait la clé dès son rejeu, et l'INCR suivant la
// recréerait sans échéance.
func TestRejeuIncrAvantExpiration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	h := &fausseHeure{t: time.Unix(1_000_000, 0)}
	db := store.New()
	db.Now = h.Now
	addr, fermer := session(t, db, path, aof.Always)
	c := connecter(t, addr)
	echanger(t, c, cmd("SET", "k", "1", "EX", "10"), "+OK\r\n")
	echanger(t, c, cmd("INCR", "k"), ":2\r\n")
	fermer()

	h.avancer(time.Hour)
	db2 := redemarrer(t, path, h)
	if got := val(db2, "k"); got != "(absente)" {
		t.Fatalf("après redémarrage, k = %s, attendu absente (son échéance est passée)", got)
	}
}

// TestRejeuOrdreConcurrent : 50 clients écrivent la même clé en même temps. Après redémarrage, la
// valeur doit être celle que le serveur avait à la fin. Ça prouve que le journal est écrit dans
// l'ordre exact où les écritures ont été appliquées (sous le verrou du store).
func TestRejeuOrdreConcurrent(t *testing.T) {
	// everysec : avec « always », 10 000 fsync dépassent les 5 s de délai des connexions de test
	// (plus de 0,5 ms par fsync sous Windows). Ce test vérifie l'ordre, pas le fsync.
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	db := store.New()
	addr, fermer := session(t, db, path, aof.EverySec)
	var conns []net.Conn
	for range 50 {
		conns = append(conns, connecter(t, addr))
	}
	var wg sync.WaitGroup
	for i, c := range conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var lot strings.Builder
			for j := range 100 {
				lot.WriteString(cmd("SET", "k", fmt.Sprintf("%d-%d", i, j)))
				lot.WriteString(cmd("INCR", "compteur"))
			}
			io.WriteString(c, lot.String())
			// 200 réponses : 100 « +OK » et 100 entiers, une ligne chacune.
			buf := make([]byte, 4096)
			for lignes := 0; lignes < 200; {
				n, err := c.Read(buf)
				if err != nil {
					t.Errorf("lecture : %v", err)
					return
				}
				lignes += strings.Count(string(buf[:n]), "\n")
			}
		}()
	}
	wg.Wait()
	avant, compteur := val(db, "k"), val(db, "compteur")
	fermer()

	db2 := store.New()
	if _, _, err := Replay(db2, path); err != nil {
		t.Fatal(err)
	}
	if got := val(db2, "k"); got != avant {
		t.Fatalf("après redémarrage, k = %s, attendu %s (le journal n'est pas dans l'ordre réel)", got, avant)
	}
	if got := val(db2, "compteur"); got != "5000" || compteur != "5000" {
		t.Fatalf("compteur = %s avant, %s après, attendu 5000", compteur, got)
	}
}

// TestRienNEstEcritSiRienNeChange : SET NX refusé, DEL d'une clé absente, PERSIST sans échéance,
// écriture refusée faute de mémoire : le journal ne grossit pas.
func TestRienNEstEcritSiRienNeChange(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	db := store.New()
	db.MaxMemory = 100
	addr, fermer := session(t, db, path, aof.Always)
	c := connecter(t, addr)
	echanger(t, c, cmd("SET", "a", "b"), "+OK\r\n") // la seule commande écrite
	echanger(t, c, cmd("SET", "a", "c", "NX"), "$-1\r\n")
	echanger(t, c, cmd("DEL", "absente"), ":0\r\n")
	echanger(t, c, cmd("PERSIST", "a"), ":0\r\n")
	echanger(t, c, cmd("EXPIRE", "absente", "10"), ":0\r\n")
	echanger(t, c, cmd("SET", "gros", strings.Repeat("x", 200)), "-OOM command not allowed when used memory > 'maxmemory'.\r\n")
	echanger(t, c, cmd("GET", "a"), "$1\r\nb\r\n")
	fermer()

	n := 0
	aof.Load(path, func([][]byte) { n++ })
	if n != 1 {
		t.Fatalf("%d commandes dans le journal, attendu 1 (seul le premier SET a changé quelque chose)", n)
	}
}

// TestPEXPIREAT : la commande que le journal utilise pour les échéances (heure absolue en ms).
func TestPEXPIREAT(t *testing.T) {
	h := &fausseHeure{t: time.UnixMilli(5_000)}
	db := store.New()
	db.Now = h.Now
	c := connecter(t, lancer(t, &Server{DB: db}))
	echanger(t, c, cmd("SET", "a", "1"), "+OK\r\n")
	echanger(t, c, cmd("PEXPIREAT", "a", "8000"), ":1\r\n")
	echanger(t, c, cmd("PTTL", "a"), ":3000\r\n")
	echanger(t, c, cmd("PEXPIREAT", "absente", "8000"), ":0\r\n")
	echanger(t, c, cmd("PEXPIREAT", "a", "huit"), "-ERR value is not an integer or out of range\r\n")
	echanger(t, c, cmd("PEXPIREAT", "a", "1000"), ":1\r\n") // dans le passé : supprimée
	echanger(t, c, cmd("GET", "a"), "$-1\r\n")
}

// TestRejeuMemoireBaissee : la limite de mémoire a baissé depuis le dernier lancement. Le rejeu charge
// quand même tout (les données ont déjà été acceptées une fois), et la limite revient ensuite.
func TestRejeuMemoireBaissee(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	db := store.New()
	addr, fermer := session(t, db, path, aof.Always)
	echanger(t, connecter(t, addr), cmd("SET", "gros", strings.Repeat("x", 10_000)), "+OK\r\n")
	fermer()

	db2 := store.New()
	db2.MaxMemory = 1000
	if _, _, err := Replay(db2, path); err != nil {
		t.Fatal(err)
	}
	if got := val(db2, "gros"); len(got) != 10_000 {
		t.Fatalf("après rejeu avec une limite plus basse : gros fait %d octets, attendu 10000", len(got))
	}
	if db2.MaxMemory != 1000 {
		t.Fatalf("MaxMemory = %d après le rejeu, attendu 1000 (la limite doit revenir)", db2.MaxMemory)
	}
}
