// Tests de la réécriture du journal (V1.5), étape par étape : à chaque étape, on regarde ce qu'un
// redémarrage relirait si le courant était coupé juste là.
package aof

import (
	"bytes"
	"errors"
	"io/fs"
	"iter"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// photo fabrique un Snapshot qui rend toujours les commandes cmds.
func photo(cmds ...[][]byte) func(func()) iter.Seq[[][]byte] {
	return func(begin func()) iter.Seq[[][]byte] {
		begin()
		return slices.Values(cmds)
	}
}

// ouvrir ouvre un journal neuf qui contient déjà n INCR, avec leur photo : une seule ligne SET n.
func ouvrir(t *testing.T, n int) (*AOF, string) {
	t.Helper()
	log.SetOutput(&bytes.Buffer{})
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	a, err := Open(path, No)
	if err != nil {
		t.Fatal(err)
	}
	for range n {
		if err := a.Append(args("INCR", "n")); err != nil {
			t.Fatal(err)
		}
	}
	a.Snapshot = photo(args("SET", "n", "3"))
	return a, path
}

// TestCoupureAChaqueEtape : jusqu'au renommage, un arrêt brutal retrouve l'ancien journal entier, avec
// les écritures arrivées entre-temps. Après, le nouveau, avec les mêmes écritures.
func TestCoupureAChaqueEtape(t *testing.T) {
	a, path := ouvrir(t, 3)
	attendre := func(etape, attendu string) {
		t.Helper()
		// Une copie du journal, comme si la machine redémarrait maintenant.
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		copie := filepath.Join(t.TempDir(), "copie.aof")
		os.WriteFile(copie, b, 0o600)
		lues, truncated := relire(t, copie)
		if got := strings.Join(lues, " "); got != attendu || truncated {
			t.Errorf("coupure après « %s » : relu %q (coupé : %v), attendu %q", etape, got, truncated, attendu)
		}
	}
	ecrire := func(k string) {
		t.Helper()
		if err := a.Append(args("DEL", k)); err != nil {
			t.Fatal(err)
		}
	}
	vieux := "INCR|n INCR|n INCR|n"
	r, err := a.begin()
	if err != nil {
		t.Fatal(err)
	}
	attendre("fichier temporaire créé", vieux)
	ecrire("a")
	if err := r.dump(a.stop); err != nil {
		t.Fatal(err)
	}
	attendre("photo écrite", vieux+" DEL|a")
	if err := a.follow(r); err != nil {
		t.Fatal(err)
	}
	ecrire("b")
	attendre("première queue recopiée", vieux+" DEL|a DEL|b")
	if err := a.swap(r); err != nil {
		t.Fatal(err)
	}
	attendre("renommage", "SET|n|3 DEL|a DEL|b")
	ecrire("c")
	attendre("écriture suivante", "SET|n|3 DEL|a DEL|b DEL|c")
	if _, size := a.State(); size != tailleDe(t, path) {
		t.Errorf("taille suivie : %d, taille du fichier : %d", size, tailleDe(t, path))
	}
	a.Close()
}

func tailleDe(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

// TestMorceauCoupePasRecopie : un disque plein a laissé un morceau de commande après la dernière bonne
// écriture. La réécriture ne doit pas le recopier dans le nouveau journal.
func TestMorceauCoupePasRecopie(t *testing.T) {
	a, path := ouvrir(t, 1)
	r, err := a.begin()
	if err != nil {
		t.Fatal(err)
	}
	a.Append(args("DEL", "a"))
	a.f.WriteString("*2\r\n$3\r\nDE") // ce que laisse une écriture coupée quand la coupe rate aussi
	a.torn = true
	if err := errors.Join(r.dump(a.stop), a.swap(r)); err != nil {
		t.Fatal(err)
	}
	a.Append(args("DEL", "b"))
	a.Close()
	if lues, truncated := relire(t, path); strings.Join(lues, " ") != "SET|n|3 DEL|a DEL|b" || truncated {
		t.Fatalf("relu %q (coupé : %v)", lues, truncated)
	}
}

// TestTemporaireAbandonne : un arrêt brutal a laissé un fichier temporaire. Le démarrage le supprime, et
// ne le prend jamais pour le journal.
func TestTemporaireAbandonne(t *testing.T) {
	a, path := ouvrir(t, 2)
	a.Close()
	os.WriteFile(path+tmpSuffix, []byte("*3\r\n$3\r\nSET\r\n$1\r\nn"), 0o600)
	a, err := Open(path, No)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := os.Stat(path + tmpSuffix); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("fichier temporaire abandonné encore là (%v)", err)
	}
	if lues, _ := relire(t, path); len(lues) != 2 {
		t.Errorf("relu %q, attendu 2 INCR", lues)
	}
}

// bloquer remplace la photo par une photo qui attend : la réécriture reste en cours jusqu'à debloquer.
// prise est fermé quand elle y est arrivée (le fichier temporaire existe alors).
func bloquer(a *AOF) (prise chan struct{}, debloquer func()) {
	prise = make(chan struct{})
	attente := make(chan struct{})
	a.Snapshot = func(begin func()) iter.Seq[[][]byte] {
		begin()
		close(prise)
		<-attente
		return slices.Values([][][]byte{args("SET", "n", "3")})
	}
	return prise, func() { close(attente) }
}

// TestDeuxReecritures : la seconde demande est refusée tant que la première tourne, puis acceptée.
func TestDeuxReecritures(t *testing.T) {
	a, _ := ouvrir(t, 3)
	defer a.Close()
	_, debloquer := bloquer(a)
	if err := a.Rewrite(); err != nil {
		t.Fatal(err)
	}
	if err := a.Rewrite(); !errors.Is(err, ErrRewriting) {
		t.Fatalf("seconde demande : %v, attendu %v", err, ErrRewriting)
	}
	debloquer()
	a.rewrites.Wait()
	a.Snapshot = photo()
	if err := a.Rewrite(); err != nil {
		t.Fatalf("après la première : %v", err)
	}
}

// TestArretPendantLaReecriture : Close abandonne la réécriture, attend qu'elle ait rangé, et garde
// l'ancien journal. Ensuite, plus aucune réécriture ne démarre.
func TestArretPendantLaReecriture(t *testing.T) {
	a, path := ouvrir(t, 3)
	prise, debloquer := bloquer(a)
	if err := a.Rewrite(); err != nil {
		t.Fatal(err)
	}
	<-prise
	time.AfterFunc(50*time.Millisecond, debloquer) // pendant que Close attend
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if lues, _ := relire(t, path); len(lues) != 3 {
		t.Errorf("relu %q, attendu l'ancien journal (3 INCR)", lues)
	}
	if _, err := os.Stat(path + tmpSuffix); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("fichier temporaire encore là après l'arrêt (%v)", err)
	}
	if err := a.Rewrite(); err == nil {
		t.Error("réécriture acceptée après Close")
	}
}

// TestReecritureApresFsyncRate : après un fsync raté, on ne sait plus ce que le disque contient : pas de
// réécriture, et celle qui était en cours est abandonnée.
func TestReecritureApresFsyncRate(t *testing.T) {
	a, path := ouvrir(t, 3)
	r, err := a.begin()
	if err != nil {
		t.Fatal(err)
	}
	a.err = errors.New("fsync raté")
	if err := a.swap(r); err == nil {
		t.Error("réécriture terminée malgré un fsync raté")
	}
	r.discard()
	if err := a.Rewrite(); !errors.Is(err, a.err) {
		t.Errorf("Rewrite rend %v, attendu l'erreur du fsync", err)
	}
	if lues, _ := relire(t, path); len(lues) != 3 {
		t.Errorf("relu %q, attendu l'ancien journal", lues)
	}
}

// TestReecritureAutomatique : elle part toute seule quand le journal dépasse le minimum ET a doublé
// depuis la dernière réécriture. Une réécriture ratée n'est pas retentée à chaque commande.
func TestReecritureAutomatique(t *testing.T) {
	a, _ := ouvrir(t, 0)
	defer a.Close()
	photos := 0
	normale := photo(args("SET", "n", strings.Repeat("9", 100)))
	a.Snapshot = func(begin func()) iter.Seq[[][]byte] { photos++; return normale(begin) }
	a.autoMin = 200
	ecrire := func(n int) {
		for range n { // un INCR fait 21 octets
			a.Append(args("INCR", "n"))
			a.rewrites.Wait()
		}
	}
	ecrire(9)
	if photos != 0 {
		t.Fatalf("%d réécriture sous le minimum (189 octets sur 200)", photos)
	}
	ecrire(1)
	if photos != 1 {
		t.Fatalf("%d réécriture à 210 octets, attendu 1", photos)
	}
	_, base := a.State()
	for _, size := a.State(); size+21 < 2*base; _, size = a.State() {
		ecrire(1)
	}
	if photos != 1 {
		t.Fatalf("%d réécritures avant d'avoir doublé, attendu 1", photos)
	}
	// Le dossier refuse le fichier temporaire (un dossier porte déjà son nom) : la réécriture rate.
	os.MkdirAll(filepath.Join(a.path+tmpSuffix, "x"), 0o700)
	ecrire(5)
	if photos != 1 || a.base < 2*base {
		t.Fatalf("après un échec : %d photos, prochaine à 2 × %d ; attendu 1 et au moins %d", photos, a.base, 2*base)
	}
}
