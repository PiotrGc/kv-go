// Tests de la limite de mémoire (V0.4) : le compteur d'octets et le refus des écritures en trop.
package store

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// TestCompteurMemoire : Used suit les écritures, remplacements et suppressions, et revient à 0.
func TestCompteurMemoire(t *testing.T) {
	s, h := nouveau()
	if s.Used() != 0 {
		t.Fatalf("store vide : Used = %d", s.Used())
	}
	s.Set("a", []byte("12345"))
	un := s.entrySize("a", []byte("12345"))
	if s.Used() != un {
		t.Fatalf("après SET : Used = %d, attendu %d", s.Used(), un)
	}
	s.Set("a", []byte("1")) // un remplacement retire l'ancienne taille avant d'ajouter la nouvelle
	if want := s.entrySize("a", []byte("1")); s.Used() != want {
		t.Fatalf("après remplacement : Used = %d, attendu %d", s.Used(), want)
	}
	s.IncrBy("a", 99) // « 1 » devient « 100 »
	if want := s.entrySize("a", []byte("100")); s.Used() != want {
		t.Fatalf("après INCRBY : Used = %d, attendu %d", s.Used(), want)
	}
	s.SetOpt("b", []byte("x"), SetOptions{ExpireAt: dans(h, time.Second)})
	s.Del("a")
	h.avancer(time.Second)
	s.expireCycle() // b a expiré : le ménage actif la supprime, et ses octets doivent être rendus
	if s.Used() != 0 {
		t.Fatalf("tout est supprimé, mais Used = %d", s.Used())
	}
}

// TestLimiteMemoire : le test de passage de la V0.4. Avec une limite de 1 Mio, une écriture qui
// ferait dépasser est refusée ; après un DEL, on peut de nouveau écrire. Les lectures et les
// suppressions marchent toujours.
func TestLimiteMemoire(t *testing.T) {
	s := New()
	s.MaxMemory = 1 << 20
	gros := []byte(strings.Repeat("a", 600<<10)) // 600 Kio

	if _, err := s.SetOpt("x", gros, SetOptions{}); err != nil {
		t.Fatalf("premier SET de 600 Kio : %v", err)
	}
	if _, err := s.SetOpt("y", gros, SetOptions{}); !errors.Is(err, ErrOOM) {
		t.Fatalf("second SET de 600 Kio (1,2 Mio au total) : %v, attendu ErrOOM", err)
	}
	if _, ok := s.Get("y"); ok {
		t.Fatal("la valeur refusée a quand même été stockée")
	}
	// Remplacer x par une valeur de même taille ne fait pas grossir la mémoire : c'est permis.
	if _, err := s.SetOpt("x", gros, SetOptions{}); err != nil {
		t.Fatalf("remplacement de même taille refusé : %v", err)
	}
	if _, ok := s.Get("x"); !ok {
		t.Fatal("GET refusé ou valeur perdue alors que la mémoire est presque pleine")
	}
	s.Del("x")
	if _, err := s.SetOpt("y", gros, SetOptions{}); err != nil {
		t.Fatalf("SET après DEL : %v, attendu accepté", err)
	}
}

// TestLimiteMemoireIncr : INCR qui crée une clé, ou qui allonge sa valeur, est aussi une écriture.
func TestLimiteMemoireIncr(t *testing.T) {
	s := New()
	s.MaxMemory = s.entrySize("n", []byte("9")) // juste la place pour « n = 9 »
	if _, err := s.IncrBy("n", 9); err != nil {
		t.Fatalf("INCRBY qui tient tout juste : %v", err)
	}
	if _, err := s.IncrBy("n", 1); !errors.Is(err, ErrOOM) {
		t.Fatalf("9 → 10 prend un octet de plus : %v, attendu ErrOOM", err)
	}
	if v, _ := s.Get("n"); string(v) != "9" {
		t.Fatalf("un INCR refusé a modifié la valeur : %q", v)
	}
}
