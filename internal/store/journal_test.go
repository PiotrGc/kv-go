// Tests du store quand son journal refuse une écriture (V1.3) : rien ne doit changer en mémoire.
package store

import (
	"errors"
	"testing"
	"time"

	"github.com/PiotrGc/kv-go/internal/metrics"
)

// TestJournalEnPanneCleExpiree : une clé expire pendant que le journal est en panne. Personne ne la
// voit plus, mais elle reste en mémoire tant que son DEL ne peut pas être écrit : sinon, un INCR qui la
// recrée plus tard serait rejoué par-dessus l'ancienne valeur. Le ménage actif réessaie tout seul.
func TestJournalEnPanneCleExpiree(t *testing.T) {
	s, h := nouveau()
	panne := errors.New("disque plein")
	var err error // l'état du journal : nil = il marche
	s.Expired = &metrics.Counter{}
	s.OnWrite = func(...[][]byte) error { return err }
	s.SetOpt("k", []byte("5"), SetOptions{ExpireAt: dans(h, time.Second)})
	h.avancer(2 * time.Second)

	err = panne
	s.expireCycle()
	if s.Len() != 1 || s.Expired.Value() != 0 {
		t.Fatal("clé expirée supprimée sans que son DEL soit dans le journal")
	}
	if _, ok := s.Get("k"); ok {
		t.Fatal("clé expirée visible pendant la panne")
	}
	if _, e := s.IncrBy("k", 1); !errors.Is(e, panne) {
		t.Fatalf("INCR d'une clé expirée pendant la panne : erreur %v, attendu %v", e, panne)
	}
	if _, e := s.Del("k"); !errors.Is(e, panne) {
		t.Fatalf("DEL d'une clé expirée pendant la panne : erreur %v, attendu %v", e, panne)
	}
	if n := s.Expired.Value(); n != 0 {
		t.Fatalf("%d clé comptée comme supprimée pendant la panne, attendu 0", n)
	}

	err = nil
	s.expireCycle()
	if s.Len() != 0 || s.Used() != 0 {
		t.Fatalf("après la panne : %d clés et %d octets, attendu 0 (le ménage actif réessaie)", s.Len(), s.Used())
	}
}
