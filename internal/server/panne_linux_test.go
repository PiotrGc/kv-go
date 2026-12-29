// Tests d'un journal AOF qui ne s'écrit plus (V1.3), avec une VRAIE panne : le noyau refuse que le
// fichier dépasse une taille (RLIMIT_FSIZE) et coupe l'écriture en plein milieu, comme un disque plein.
// Linux seulement (suffixe _linux_test.go) : cette limite n'existe pas sous Windows.
package server

import (
	"bytes"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/PiotrGc/kv-go/internal/aof"
	"github.com/PiotrGc/kv-go/internal/metrics"
	"github.com/PiotrGc/kv-go/internal/store"
)

const misconf = "-MISCONF Errors writing to the AOF file: file too large\r\n"

// isoler relance le test en cours dans un processus à lui, et rend true quand c'est fait. La limite de
// remplirDisque vaut pour tout le processus : go test écrit aussi son propre journal, et il échouait au
// hasard quand il tombait pendant la « panne ».
func isoler(t *testing.T) bool {
	t.Helper()
	if os.Getenv("KVGO_ISOLE") != "" {
		return false // on est déjà dans le processus à part : faire le test
	}
	// Le programme lancé est ce test lui-même, jamais une entrée extérieure.
	// nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command
	c := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v")
	c.Env = append(os.Environ(), "KVGO_ISOLE=1")
	out, err := c.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "--- PASS: "+t.Name()) {
		t.Errorf("%v\n%s", err, out)
	}
	return true
}

// remplirDisque laisse encore reste octets au fichier path. La fonction rendue « libère » le disque.
func remplirDisque(t *testing.T, path string, reste int64) (liberer func()) {
	t.Helper()
	if os.Getenv("KVGO_ISOLE") == "" {
		t.Fatal("remplirDisque sans isoler")
	}
	// Le noyau envoie aussi SIGXFSZ, qui arrêterait le programme. Ignoré, il reste l'erreur de write.
	signal.Ignore(syscall.SIGXFSZ)
	var avant syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &avant); err != nil {
		t.Fatal(err)
	}
	plein := avant
	plein.Cur = uint64(taille(t, path) + reste)
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &plein); err != nil {
		t.Fatal(err)
	}
	liberer = func() {
		syscall.Setrlimit(syscall.RLIMIT_FSIZE, &avant)
		signal.Reset(syscall.SIGXFSZ)
	}
	t.Cleanup(liberer) // la limite vaut pour tout le processus : jamais laissée aux autres tests
	return liberer
}

// taille rend la taille du fichier path.
func taille(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

// sortie garde ce qu'écrit log.Printf pendant un test. Le verrou : plusieurs goroutines y écrivent.
type sortie struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *sortie) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *sortie) compter(mot string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Count(s.b.String(), mot)
}

// ecouterLog détourne log.Printf vers une sortie le temps du test.
func ecouterLog(t *testing.T) *sortie {
	s := &sortie{}
	log.SetOutput(s)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return s
}

// TestPanneDuJournal : le test de passage de la V1.3. Disque plein : les écritures sont refusées et
// rien ne change en mémoire, les lectures continuent. Disque libéré : tout repart, et le redémarrage
// retrouve exactement ce qui a reçu « OK ».
func TestPanneDuJournal(t *testing.T) {
	if isoler(t) {
		return
	}
	journal := ecouterLog(t)
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	addr, fermer := session(t, store.New(), path, aof.Always)
	c := connecter(t, addr)
	echanger(t, c, cmd("SET", "a", "1"), "+OK\r\n")
	echanger(t, c, cmd("SET", "t", "v", "EX", "100"), "+OK\r\n")

	liberer := remplirDisque(t, path, 10) // 10 octets : la commande suivante est coupée au milieu
	for _, req := range []string{
		cmd("SET", "b", "2"), cmd("INCR", "a"), cmd("DECR", "a"), cmd("INCRBY", "a", "5"), cmd("DEL", "a", "t"),
		cmd("EXPIRE", "a", "50"), cmd("PEXPIRE", "a", "50"), cmd("PEXPIREAT", "a", "1"), cmd("PERSIST", "t"),
	} {
		echanger(t, c, req, misconf)
	}
	echanger(t, c, cmd("GET", "a"), "$1\r\n1\r\n")
	echanger(t, c, cmd("GET", "b"), "$-1\r\n")
	echanger(t, c, cmd("TTL", "a"), ":-1\r\n")
	echanger(t, c, cmd("TTL", "t"), ":100\r\n")
	echanger(t, c, cmd("PING"), "+PONG\r\n")
	if n := journal.compter("MISCONF"); n != 1 {
		t.Errorf("panne journalisée %d fois, attendu 1 (ni silence, ni une ligne par commande)", n)
	}

	liberer()
	echanger(t, c, cmd("SET", "c", "3"), "+OK\r\n")
	if n := journal.compter("remarche"); n != 1 {
		t.Errorf("retour à la normale journalisé %d fois, attendu 1", n)
	}
	fermer()

	db := redemarrer(t, path, &fausseHeure{t: time.Now()})
	for k, want := range map[string]string{"a": "1", "b": "(absente)", "c": "3", "t": "v"} {
		if got := val(db, k); got != want {
			t.Errorf("après redémarrage, %s = %s, attendu %s", k, got, want)
		}
	}
}

// TestPanneEntreSetEtEcheance : « SET … EX » s'écrit en deux commandes (SET puis PEXPIREAT). Si la
// panne tombe entre les deux, il ne doit rien rester du SET : au redémarrage, une écriture refusée
// reviendrait, et sans échéance.
func TestPanneEntreSetEtEcheance(t *testing.T) {
	if isoler(t) {
		return
	}
	ecouterLog(t)
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	addr, fermer := session(t, store.New(), path, aof.Always)
	c := connecter(t, addr)
	echanger(t, c, cmd("SET", "a", "1"), "+OK\r\n")
	avant := taille(t, path)

	remplirDisque(t, path, int64(len(cmd("SET", "t", "v"))+5))
	echanger(t, c, cmd("SET", "t", "v", "EX", "100"), misconf)
	if n := taille(t, path); n != avant {
		t.Errorf("journal : %d octets après le refus, attendu %d comme avant", n, avant)
	}
	fermer()
}

// TestMetriquesDuJournal : la page passe à 1 quand le journal ne s'écrit plus, revient à 0 quand il
// remarche, et donne la taille exacte du fichier.
func TestMetriquesDuJournal(t *testing.T) {
	if isoler(t) {
		return
	}
	ecouterLog(t)
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	journal, err := aof.Open(path, aof.Always)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	r := metrics.NewRegistry()
	JournalMetrics(r, journal)
	verifier := func(quand string, panne float64) {
		t.Helper()
		if v := mesure(t, r, "kv_go_aof_write_failed"); v != panne {
			t.Errorf("%s : kv_go_aof_write_failed = %v, attendu %v", quand, v, panne)
		}
		if v := mesure(t, r, "kv_go_aof_size_bytes"); v != float64(taille(t, path)) {
			t.Errorf("%s : kv_go_aof_size_bytes = %v, le fichier fait %d octets", quand, v, taille(t, path))
		}
	}
	ecrire := func() error { return journal.Append([][]byte{[]byte("SET"), []byte("a"), []byte("1")}) }

	if err := ecrire(); err != nil {
		t.Fatal(err)
	}
	verifier("au départ", 0)
	liberer := remplirDisque(t, path, 10)
	if ecrire() == nil {
		t.Fatal("disque plein : l'écriture a réussi")
	}
	verifier("disque plein", 1)
	liberer()
	if err := ecrire(); err != nil {
		t.Fatal(err)
	}
	verifier("après le retour du disque", 0)
}
