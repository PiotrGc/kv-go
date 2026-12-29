// Tests de la réécriture du journal (V1.5) de bout en bout : BGREWRITEAOF envoyé par un client, pendant
// que d'autres écrivent, puis un redémarrage qui doit retrouver exactement les mêmes données.
// Linux seulement : la panne de disque est une vraie limite du noyau (voir panne_linux_test.go).
package server

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PiotrGc/kv-go/internal/aof"
	"github.com/PiotrGc/kv-go/internal/store"
)

const rewriteOK = "+Background append only file rewriting started\r\n"

// attendreLog attend que mot apparaisse n fois dans les logs (la réécriture tourne en arrière-plan).
func attendreLog(t *testing.T, s *sortie, mot string, n int) {
	t.Helper()
	for fin := time.Now().Add(5 * time.Second); time.Now().Before(fin); time.Sleep(time.Millisecond) {
		if s.compter(mot) >= n {
			return
		}
	}
	t.Fatalf("« %s » vu %d fois dans les logs, attendu %d", mot, s.compter(mot), n)
}

// contenu rend toutes les clés de db avec leur valeur et leur échéance absolue, sous forme comparable.
func contenu(db *store.Store) map[string]string {
	m := map[string]string{}
	for cmd := range db.Snapshot(func() {}) {
		m[string(cmd[1])] += fmt.Sprintf("%q", cmd)
	}
	return m
}

// comparer échoue si deux stores n'ont pas exactement les mêmes données.
func comparer(t *testing.T, avant, apres map[string]string) {
	t.Helper()
	if len(avant) != len(apres) {
		t.Errorf("%d clés avant, %d après", len(avant), len(apres))
	}
	for k, v := range avant {
		if apres[k] != v {
			t.Errorf("clé %s : %s avant, %s après", k, v, apres[k])
		}
	}
}

// TestReecriture : le test de passage. 1000 INCR ramenés à une ligne, les échéances gardées en heure
// absolue, et la suite s'écrit dans le nouveau journal.
func TestReecriture(t *testing.T) {
	logs := ecouterLog(t)
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	h := &fausseHeure{t: time.Unix(1_000_000, 0)}
	db := store.New()
	db.Now = h.Now
	addr, fermer := session(t, db, path, aof.EverySec)
	c := connecter(t, addr)
	for i := range 1000 {
		echanger(t, c, cmd("INCR", "n"), fmt.Sprintf(":%d\r\n", i+1))
	}
	echanger(t, c, cmd("SET", "t", "a\r\nb", "EX", "100"), "+OK\r\n")
	echanger(t, c, cmd("SET", "supprimee", "x"), "+OK\r\n")
	echanger(t, c, cmd("DEL", "supprimee"), ":1\r\n")

	echanger(t, c, cmd("BGREWRITEAOF"), rewriteOK)
	attendreLog(t, logs, "journal réécrit", 1)
	lignes := 0
	if _, _, err := aof.Load(path, func([][]byte) { lignes++ }); err != nil || lignes != 3 {
		t.Fatalf("journal réécrit : %d commandes (%v), attendu 3 (SET n, SET t, PEXPIREAT t)", lignes, err)
	}
	echanger(t, c, cmd("INCR", "n"), ":1001\r\n")
	fermer()

	h.avancer(40 * time.Second)
	db2 := redemarrer(t, path, h)
	if n, ttl := val(db2, "n"), db2.TTL("t"); n != "1001" || ttl != 60_000 || val(db2, "t") != "a\r\nb" {
		t.Fatalf("après redémarrage : n = %s, t = %q, TTL de t = %d ; attendu 1001, a\\r\\nb et 60000", n, val(db2, "t"), ttl)
	}
}

// TestReecriturePendantLesEcritures : 20 clients écrivent, suppriment et posent des échéances pendant
// que les réécritures s'enchaînent. Après redémarrage, tout est identique, sans rien perdre ni doubler.
func TestReecriturePendantLesEcritures(t *testing.T) {
	logs := ecouterLog(t)
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	db := store.New()
	addr, fermer := session(t, db, path, aof.EverySec)
	var wg sync.WaitGroup
	fini := make(chan struct{})
	for i := range 20 {
		c := connecter(t, addr)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 300 {
				k := fmt.Sprintf("k%d-%d", i, j%40)
				var lot strings.Builder
				lot.WriteString(cmd("INCR", "compteur") + cmd("SET", k, strings.Repeat("v", j)) + cmd("PEXPIREAT", k, "99999999999999"))
				if j%3 == 0 {
					lot.WriteString(cmd("DEL", k))
				}
				c.Write([]byte(lot.String()))
				buf := make([]byte, 256)
				for lus := 0; lus < 3+boolLigne(j%3 == 0); {
					n, err := c.Read(buf)
					if err != nil {
						t.Errorf("lecture : %v", err)
						return
					}
					lus += strings.Count(string(buf[:n]), "\n")
				}
			}
		}()
	}
	go func() { wg.Wait(); close(fini) }()
	for encours := true; encours; {
		select {
		case <-fini:
			encours = false
		default:
			db.OnRewrite() // « déjà en cours » est une réponse normale ici
			time.Sleep(time.Millisecond)
		}
	}
	if n := logs.compter("journal réécrit"); n < 3 {
		t.Fatalf("%d réécritures pendant les écritures, attendu au moins 3", n)
	}
	avant := contenu(db)
	fermer()
	db2 := store.New()
	if _, truncated, err := Replay(db2, path); err != nil || truncated {
		t.Fatalf("Replay : %v (coupé : %v)", err, truncated)
	}
	if n := val(db2, "compteur"); n != "6000" {
		t.Errorf("compteur = %s, attendu 6000", n)
	}
	comparer(t, avant, contenu(db2))
}

// boolLigne : 1 réponse de plus à lire si la commande DEL a été envoyée.
func boolLigne(b bool) int { return int(boolInt(b)) }

// TestReecritureSansPlace : le nouveau fichier ne tient pas sur le disque. L'ancien journal reste, le
// fichier temporaire est supprimé, l'échec est affiché, et une réécriture plus tard réussit.
func TestReecritureSansPlace(t *testing.T) {
	if isoler(t) {
		return
	}
	logs := ecouterLog(t)
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	db := store.New()
	addr, fermer := session(t, db, path, aof.Always)
	c := connecter(t, addr)
	echanger(t, c, cmd("SET", "gros", strings.Repeat("x", 5000)), "+OK\r\n")
	avant, _ := os.ReadFile(path)

	liberer := remplirDisque(t, path, -1000) // 1000 octets de moins que ce qu'il faut
	echanger(t, c, cmd("BGREWRITEAOF"), rewriteOK)
	attendreLog(t, logs, "réécriture du journal ratée", 1)
	if apres, _ := os.ReadFile(path); string(apres) != string(avant) {
		t.Error("l'ancien journal a changé pendant une réécriture ratée")
	}
	if _, err := os.Stat(path + ".rewrite"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("fichier temporaire encore là après l'échec (%v)", err)
	}
	echanger(t, c, cmd("SET", "b", "1"), misconf) // le disque est toujours plein

	// Le disque se libère : la réécriture passe, et l'état « en panne » de /metrics s'efface.
	liberer()
	echanger(t, c, cmd("BGREWRITEAOF"), rewriteOK)
	attendreLog(t, logs, "journal réécrit", 1)
	echanger(t, c, cmd("SET", "b", "2"), "+OK\r\n")
	if n := logs.compter("remarche"); n != 1 {
		t.Errorf("fin de la panne annoncée %d fois, attendu 1 (par la réécriture, pas par le SET)", n)
	}
	fermer()
	if db2 := redemarrer(t, path, &fausseHeure{t: time.Now()}); val(db2, "b") != "2" || len(val(db2, "gros")) != 5000 {
		t.Error("données perdues après une réécriture ratée puis une réussie")
	}
}

// TestReecritureReponses : les réponses de Redis, sans journal et avec un mauvais nombre d'arguments.
func TestReecritureReponses(t *testing.T) {
	c := connecter(t, lancer(t, &Server{DB: store.New()}))
	echanger(t, c, cmd("BGREWRITEAOF"), "-ERR append only file is disabled (-appendonly=false)\r\n")
	echanger(t, c, cmd("BGREWRITEAOF", "x"), "-ERR wrong number of arguments for 'bgrewriteaof' command\r\n")

	db := store.New()
	db.OnRewrite = func() error { return aof.ErrRewriting }
	c = connecter(t, lancer(t, &Server{DB: db}))
	echanger(t, c, cmd("BGREWRITEAOF"), "-ERR Background append only file rewriting already in progress\r\n")
}

// TestCompatibiliteV14 : un journal tel que la V1.4 l'écrit est relu, puis réécrit. Le nouveau ne contient
// que des SET et des PEXPIREAT à deux arguments, que toutes les versions depuis la V0.5 savent relire :
// on peut donc revenir à l'ancienne version. (Essayé aussi avec le vrai binaire de la V1.4, à la main.)
func TestCompatibiliteV14(t *testing.T) {
	logs := ecouterLog(t)
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	v14 := cmd("SET", "a", "x\r\ny") + cmd("INCRBY", "n", "1") + cmd("INCRBY", "n", "-3") +
		cmd("SET", "t", "") + cmd("PEXPIREAT", "t", "99999999999999") +
		cmd("SET", "p", "1") + cmd("PEXPIREAT", "p", "99999999999999") + cmd("PERSIST", "p") +
		cmd("SET", "b", "1") + cmd("SET", "c", "1") + cmd("DEL", "b", "c")
	if err := os.WriteFile(path, []byte(v14), 0o600); err != nil {
		t.Fatal(err)
	}
	h := &fausseHeure{t: time.Now()}
	db := redemarrer(t, path, h)
	attendu := map[string]string{
		"a": `["SET" "a" "x\r\ny"]`, "n": `["SET" "n" "-2"]`, "p": `["SET" "p" "1"]`,
		"t": `["SET" "t" ""]["PEXPIREAT" "t" "99999999999999"]`,
	}
	comparer(t, attendu, contenu(db))

	_, fermer := session(t, db, path, aof.EverySec)
	if err := db.OnRewrite(); err != nil {
		t.Fatal(err)
	}
	attendreLog(t, logs, "journal réécrit", 1)
	fermer()
	aof.Load(path, func(args [][]byte) {
		if nom := string(args[0]); len(args) != 3 || (nom != "SET" && nom != "PEXPIREAT") {
			t.Errorf("commande %q dans le journal réécrit : la V1.4 pourrait mal la relire", args)
		}
	})
	comparer(t, attendu, contenu(redemarrer(t, path, h)))
}

// TestEvictionEtReecriture : un cache plein efface des clés pendant que 10 clients écrivent et que le
// journal se réécrit en boucle. Après redémarrage, aucune clé effacée ne revient.
func TestEvictionEtReecriture(t *testing.T) {
	logs := ecouterLog(t)
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	db := store.New()
	db.EvictLRU, db.MaxMemory = true, 40_000
	addr, fermer := session(t, db, path, aof.EverySec)
	var wg sync.WaitGroup
	for i := range 10 {
		c := connecter(t, addr)
		wg.Go(func() {
			for j := range 400 {
				k := fmt.Sprintf("k%d-%d", i, j)
				echanger(t, c, cmd("SET", k, strings.Repeat("v", j*i%3000), "PX", "99999999"), "+OK\r\n")
			}
		})
	}
	fini := make(chan struct{})
	go func() { wg.Wait(); close(fini) }()
	for encours := true; encours; time.Sleep(time.Millisecond) {
		select {
		case <-fini:
			encours = false
		default:
			db.OnRewrite()
		}
	}
	if logs.compter("journal réécrit") < 3 || db.Used() > db.MaxMemory {
		t.Fatalf("%d réécritures, Used = %d", logs.compter("journal réécrit"), db.Used())
	}
	avant := contenu(db)
	fermer()
	comparer(t, avant, contenu(redemarrer(t, path, &fausseHeure{t: time.Now()})))
}
