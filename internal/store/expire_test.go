// Tests de l'expiration (V0.3), avec une fausse horloge : on avance le temps à la main au lieu
// d'attendre de vraies secondes.
package store

import (
	"strconv"
	"sync"
	"testing"
	"time"
)

// horloge : une fausse heure, qu'on avance avec avancer. Protégée par un verrou, car le store la lit
// depuis plusieurs goroutines.
type horloge struct {
	mu sync.Mutex
	t  time.Time
}

func (h *horloge) Now() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.t
}

func (h *horloge) avancer(d time.Duration) {
	h.mu.Lock()
	h.t = h.t.Add(d)
	h.mu.Unlock()
}

// nouveau rend un store branché sur une fausse horloge.
func nouveau() (*Store, *horloge) {
	h := &horloge{t: time.Unix(1_000_000, 0)}
	s := New()
	s.Now = h.Now
	return s, h
}

// dans rend l'heure d'expiration (en ms) à d dans le futur de l'horloge h.
func dans(h *horloge, d time.Duration) int64 { return h.Now().Add(d).UnixMilli() }

func TestTTL(t *testing.T) {
	s, h := nouveau()
	if ttl := s.TTL("absente"); ttl != TTLMissing {
		t.Fatalf("TTL d'une clé absente = %d, attendu %d", ttl, TTLMissing)
	}
	s.Set("a", []byte("1"))
	if ttl := s.TTL("a"); ttl != TTLNone {
		t.Fatalf("TTL sans échéance = %d, attendu %d", ttl, TTLNone)
	}
	if ok, err := s.Expire("a", dans(h, 10*time.Second)); err != nil || !ok {
		t.Fatal("Expire sur une clé existante a rendu false")
	}
	if ttl := s.TTL("a"); ttl != 10_000 {
		t.Fatalf("TTL = %d ms, attendu 10000", ttl)
	}
	h.avancer(3 * time.Second)
	if ttl := s.TTL("a"); ttl != 7_000 {
		t.Fatalf("TTL après 3 s = %d ms, attendu 7000", ttl)
	}
}

// TestExpirationParesseuse : une clé dont l'heure est passée n'existe plus pour aucune commande,
// même si personne ne l'a encore supprimée de la mémoire.
func TestExpirationParesseuse(t *testing.T) {
	s, h := nouveau()
	s.SetOpt("a", []byte("1"), SetOptions{ExpireAt: dans(h, time.Second)})
	s.Set("garde", []byte("2"))
	h.avancer(time.Second) // pile à l'échéance : la clé est expirée (Redis : échéance ≤ maintenant)

	if _, ok := s.Get("a"); ok {
		t.Error("Get rend une clé expirée")
	}
	if n := s.Exists("a"); n != 0 {
		t.Error("Exists compte une clé expirée")
	}
	if ks := s.Keys("*"); len(ks) != 1 || ks[0] != "garde" {
		t.Errorf("Keys = %q, attendu seulement « garde »", ks)
	}
	if ttl := s.TTL("a"); ttl != TTLMissing {
		t.Errorf("TTL d'une clé expirée = %d, attendu %d", ttl, TTLMissing)
	}
	if n, err := s.Del("a"); err != nil || n != 0 {
		t.Errorf("Del d'une clé expirée = %d, attendu 0 (elle n'existait déjà plus)", n)
	}
}

func TestSetEffaceLEcheance(t *testing.T) {
	s, h := nouveau()
	s.SetOpt("a", []byte("1"), SetOptions{ExpireAt: dans(h, time.Second)})
	s.Set("a", []byte("2")) // un SET sans option retire l'échéance, comme Redis
	h.avancer(time.Hour)
	if v, ok := s.Get("a"); !ok || string(v) != "2" {
		t.Fatal("la clé a expiré alors que le second SET avait retiré son échéance")
	}
}

func TestIncrGardeLEcheance(t *testing.T) {
	s, h := nouveau()
	s.SetOpt("n", []byte("1"), SetOptions{ExpireAt: dans(h, 10*time.Second)})
	s.IncrBy("n", 1) // INCR garde l'échéance, comme Redis
	if ttl := s.TTL("n"); ttl != 10_000 {
		t.Fatalf("TTL après INCR = %d, attendu 10000", ttl)
	}
	h.avancer(10 * time.Second)
	// La clé a expiré : INCR repart de 0, sans échéance.
	if v, _ := s.IncrBy("n", 1); v != 1 {
		t.Fatalf("INCR après expiration = %d, attendu 1", v)
	}
	if ttl := s.TTL("n"); ttl != TTLNone {
		t.Fatalf("la nouvelle clé a hérité de l'échéance de l'ancienne : TTL = %d", ttl)
	}
}

func TestPersist(t *testing.T) {
	s, h := nouveau()
	s.Set("a", []byte("1"))
	if ok, err := s.Persist("a"); err != nil || ok {
		t.Error("Persist sur une clé sans échéance a rendu true")
	}
	s.Expire("a", dans(h, time.Second))
	if ok, err := s.Persist("a"); err != nil || !ok {
		t.Error("Persist sur une clé avec échéance a rendu false")
	}
	h.avancer(time.Hour)
	if _, ok := s.Get("a"); !ok {
		t.Error("la clé a expiré après Persist")
	}
	if ok, err := s.Persist("absente"); err != nil || ok {
		t.Error("Persist sur une clé absente a rendu true")
	}
}

func TestExpireCasLimites(t *testing.T) {
	s, h := nouveau()
	if ok, err := s.Expire("absente", dans(h, time.Second)); err != nil || ok {
		t.Error("Expire sur une clé absente a rendu true")
	}
	// Une échéance déjà passée supprime la clé tout de suite (EXPIRE a -1 chez Redis), et rend true.
	s.Set("a", []byte("1"))
	if ok, err := s.Expire("a", dans(h, -time.Second)); err != nil || !ok {
		t.Error("Expire dans le passé a rendu false")
	}
	if s.Len() != 0 {
		t.Errorf("Len = %d : la clé avec une échéance passée n'a pas été supprimée", s.Len())
	}
}

func TestSetNXXX(t *testing.T) {
	s, h := nouveau()
	if pose(s.SetOpt("a", []byte("1"), SetOptions{XX: true})) {
		t.Error("SET XX sur une clé absente a réussi")
	}
	if !pose(s.SetOpt("a", []byte("1"), SetOptions{NX: true})) {
		t.Error("SET NX sur une clé absente a échoué")
	}
	if pose(s.SetOpt("a", []byte("2"), SetOptions{NX: true})) {
		t.Error("SET NX sur une clé existante a réussi")
	}
	if !pose(s.SetOpt("a", []byte("3"), SetOptions{XX: true, ExpireAt: dans(h, time.Second)})) {
		t.Error("SET XX sur une clé existante a échoué")
	}
	h.avancer(time.Second)
	// La clé a expiré : pour NX, elle n'existe plus.
	if !pose(s.SetOpt("a", []byte("4"), SetOptions{NX: true})) {
		t.Error("SET NX sur une clé expirée a échoué")
	}
	if v, _ := s.Get("a"); string(v) != "4" {
		t.Errorf("valeur %q, attendu « 4 »", v)
	}
}

// TestMenageActif : le test de passage de la V0.3. 100 000 clés posées avec une échéance de 50 ms,
// jamais relues : le ménage actif (RunExpirer, vraie horloge) les supprime toutes en moins de 2 s.
// Sans lui, elles occuperaient la mémoire pour toujours.
func TestMenageActif(t *testing.T) {
	s := New()
	at := time.Now().Add(50 * time.Millisecond).UnixMilli()
	for i := range 100_000 {
		s.SetOpt("k"+strconv.Itoa(i), []byte("v"), SetOptions{ExpireAt: at})
	}
	s.Set("garde", []byte("v")) // une clé sans échéance ne doit pas être touchée
	// …ni une clé dont l'échéance n'est pas encore atteinte.
	s.SetOpt("longue", []byte("v"), SetOptions{ExpireAt: time.Now().Add(time.Hour).UnixMilli()})

	stop := make(chan struct{})
	defer close(stop)
	go s.RunExpirer(stop)

	debut := time.Now()
	for s.Len() > 2 {
		if time.Since(debut) > 2*time.Second {
			t.Fatalf("après 2 s, il reste %d clés en mémoire (attendu 2)", s.Len())
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, k := range []string{"garde", "longue"} {
		if _, ok := s.Get(k); !ok {
			t.Fatalf("le ménage actif a supprimé « %s », qui n'avait pas expiré", k)
		}
	}
}

// TestMenageActifSansEcheance : sans aucune clé à échéance, un cycle ne supprime rien et rend la
// main tout de suite (pas de boucle infinie).
func TestMenageActifSansEcheance(t *testing.T) {
	s, _ := nouveau()
	s.Set("a", []byte("1"))
	s.expireCycle()
	if s.Len() != 1 {
		t.Fatal("un cycle a supprimé une clé sans échéance")
	}
}

// pose garde seulement « la valeur a-t-elle été posée ? » du résultat de SetOpt (sans limite de
// mémoire, l'erreur est toujours nil).
func pose(ok bool, _ error) bool { return ok }
