// Tests des compteurs du store (V1.2) : les clés expirées, qu'elles soient supprimées par une écriture
// qui les touche (expiration paresseuse) ou par le ménage actif, et les écritures refusées par maxmemory.
package store

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/PiotrGc/kv-go/internal/metrics"
)

// TestCompteurExpirees : chaque clé expirée compte une fois, et une seule, quel que soit le chemin
// qui la supprime. Une clé absente, ou sans échéance, ne compte jamais.
func TestCompteurExpirees(t *testing.T) {
	s, h := nouveau()
	s.Expired = metrics.NewRegistry().Counter("expirees_total", "test")
	s.SetOpt("lue", []byte("1"), SetOptions{ExpireAt: dans(h, time.Second)})
	s.SetOpt("oubliee", []byte("1"), SetOptions{ExpireAt: dans(h, time.Second)})
	s.SetOpt("longue", []byte("1"), SetOptions{ExpireAt: dans(h, time.Hour)})
	s.Set("garde", []byte("1"))

	s.Get("jamais-posee")
	if n := s.Expired.Value(); n != 0 {
		t.Fatalf("avant l'échéance : %d clés expirées comptées, attendu 0", n)
	}
	h.avancer(2 * time.Second)

	// Une lecture cache la clé expirée sans la supprimer (elle tient seulement le verrou de lecture) :
	// rien n'est compté. La première écriture qui la touche (ici DEL) la supprime et la compte ; un
	// second DEL ne trouve plus rien et ne recompte pas.
	if _, ok := s.Get("lue"); ok {
		t.Fatal("la clé expirée est encore lisible")
	}
	if n := s.Expired.Value(); n != 0 {
		t.Fatalf("après une lecture : %d, attendu 0 (la clé n'est pas encore supprimée)", n)
	}
	if n, err := s.Del("lue"); err != nil || n != 0 {
		t.Fatalf("DEL d'une clé expirée a rendu %d, attendu 0", n)
	}
	s.Del("lue")
	if n := s.Expired.Value(); n != 1 {
		t.Fatalf("après deux DEL de la clé expirée : %d, attendu 1", n)
	}

	// Ménage actif : il supprime « oubliee » (que personne ne relit) et la compte.
	s.expireCycle()
	if n := s.Expired.Value(); n != 2 {
		t.Fatalf("après le ménage actif : %d, attendu 2", n)
	}
	if s.Len() != 2 {
		t.Fatalf("%d clés en mémoire, attendu 2 (garde et longue)", s.Len())
	}
}

// TestCompteurOOM : chaque écriture refusée par maxmemory compte, SET comme INCR ; une écriture
// acceptée ne compte pas.
func TestCompteurOOM(t *testing.T) {
	s := New()
	s.MaxMemory = 1 << 10
	s.OOMRejections = metrics.NewRegistry().Counter("oom_total", "test")

	if _, err := s.SetOpt("petite", []byte("1"), SetOptions{}); err != nil {
		t.Fatalf("petite écriture refusée : %v", err)
	}
	gros := []byte(strings.Repeat("a", 2<<10))
	if _, err := s.SetOpt("grosse", gros, SetOptions{}); !errors.Is(err, ErrOOM) {
		t.Fatalf("SET de 2 Kio avec 1 Kio de limite : %v, attendu ErrOOM", err)
	}
	if n := s.OOMRejections.Value(); n != 1 {
		t.Fatalf("%d refus comptés, attendu 1", n)
	}
	// Remplir presque toute la limite, puis un INCR qui crée une clé : refusé et compté aussi.
	s.Del("petite")
	if _, err := s.SetOpt("x", []byte(strings.Repeat("a", int(1024-s.entrySize("x", nil)-1))), SetOptions{}); err != nil {
		t.Fatalf("remplissage : %v", err)
	}
	if _, err := s.IncrBy("compteur", 1); !errors.Is(err, ErrOOM) {
		t.Fatalf("INCR quand la mémoire est pleine : %v, attendu ErrOOM", err)
	}
	if n := s.OOMRejections.Value(); n != 2 {
		t.Fatalf("%d refus comptés, attendu 2", n)
	}
}

// TestSansCompteurs : sans compteurs branchés (nil), expirer et refuser marchent comme avant.
func TestSansCompteurs(t *testing.T) {
	s, h := nouveau()
	s.MaxMemory = 200 // assez pour « a », pas pour « b »
	s.SetOpt("a", []byte("1"), SetOptions{ExpireAt: dans(h, time.Second)})
	h.avancer(2 * time.Second)
	if _, ok := s.Get("a"); ok {
		t.Fatal("clé expirée lisible")
	}
	if _, err := s.SetOpt("b", []byte(strings.Repeat("a", 200)), SetOptions{}); !errors.Is(err, ErrOOM) {
		t.Fatalf("%v, attendu ErrOOM", err)
	}
}
