// Tests de l'éviction (V1.7) : quelles clés partent, ce que le journal en garde, et ce qui n'efface rien.
package store

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PiotrGc/kv-go/internal/metrics"
)

// cache rend un store avec éviction où tiennent exactement n clés « c0 » à « c9 » d'un octet.
func cache(n int) (*Store, *horloge) {
	s, h := nouveau()
	s.EvictLRU = true
	s.MaxMemory = int64(n) * entrySize("c0", []byte("v"))
	s.Evicted = metrics.NewRegistry().Counter("evincees_total", "test")
	return s, h
}

// TestEvictionLRU : la clé effacée est la moins récemment utilisée. Une lecture et un INCR comptent comme
// une utilisation, et une seule clé part quand une seule suffit.
func TestEvictionLRU(t *testing.T) {
	s, h := cache(4) // moins de clés que l'échantillon : le choix est alors exact
	for i := range 4 {
		s.Set(fmt.Sprintf("c%d", i), []byte("1"))
		h.avancer(time.Second)
	}
	s.Get("c0")
	h.avancer(time.Second)
	s.IncrBy("c1", 1)
	h.avancer(time.Second)

	for _, c := range []struct{ neuve, partie string }{{"c4", "c2"}, {"c5", "c3"}, {"c6", "c0"}, {"c7", "c1"}} {
		if err := s.Set(c.neuve, []byte("v")); err != nil {
			t.Fatalf("SET %s : %v", c.neuve, err)
		}
		h.avancer(time.Second)
		if s.Exists(c.partie) != 0 || s.Len() != 4 {
			t.Fatalf("après %s : %s devait partir, il reste %v", c.neuve, c.partie, s.Keys("*"))
		}
	}
	if n := s.Evicted.Value(); n != 4 {
		t.Errorf("%d clés effacées comptées, attendu 4", n)
	}
	if s.Used() != s.MaxMemory {
		t.Errorf("Used = %d, attendu %d", s.Used(), s.MaxMemory)
	}
}

// TestEvictionJournal : le DEL de la clé effacée est écrit avant le SET qui prend sa place. Si le journal
// rate, rien ne change.
func TestEvictionJournal(t *testing.T) {
	s, h := cache(1)
	var journal []string
	panne := error(nil)
	s.OnWrite = func(cmds ...[][]byte) error {
		if panne != nil {
			return panne
		}
		for _, c := range cmds {
			journal = append(journal, string(c[0])+" "+string(c[1]))
		}
		return nil
	}
	s.Set("c0", []byte("v"))
	h.avancer(time.Second)
	s.Set("c1", []byte("v"))
	if got := strings.Join(journal, ", "); got != "SET c0, DEL c0, SET c1" {
		t.Fatalf("journal : %s", got)
	}
	panne = errors.New("disque plein")
	if err := s.Set("c2", []byte("v")); !errors.Is(err, panne) {
		t.Fatalf("journal en panne : %v", err)
	}
	if s.Exists("c1") != 1 || s.Exists("c2") != 0 || s.Evicted.Value() != 1 {
		t.Fatalf("journal en panne, mais les données ont changé : %v", s.Keys("*"))
	}
}

// TestEvictionInutile : une valeur plus grande que toute la limite est refusée sans rien effacer, et la clé
// qu'on agrandit n'est jamais effacée pour se faire de la place à elle-même.
func TestEvictionInutile(t *testing.T) {
	s, h := cache(3)
	for i := range 3 {
		s.Set(fmt.Sprintf("c%d", i), []byte("v"))
		h.avancer(time.Second)
	}
	if err := s.Set("geante", make([]byte, s.MaxMemory)); !errors.Is(err, ErrOOM) || s.Len() != 3 {
		t.Fatalf("valeur géante : %v, %d clés restantes, attendu ErrOOM et 3", err, s.Len())
	}
	// c0 est la plus ancienne, et c'est elle qui grandit : c1 part, et l'incrément n'est pas perdu.
	s.lastUse["c0"].Store(0)
	s.data["c0"] = []byte("9")
	if n, err := s.IncrBy("c0", 1); err != nil || n != 10 || s.Exists("c0") != 1 || s.Exists("c1") != 0 {
		t.Fatalf("INCR de la plus ancienne : %d, %v, il reste %v", n, err, s.Keys("*"))
	}
}

// TestSansEviction : par défaut, rien n'est effacé et aucune heure n'est gardée (pas de mémoire en plus).
func TestSansEviction(t *testing.T) {
	s, _ := cache(1)
	s.EvictLRU = false
	s.Set("c0", []byte("v"))
	if err := s.Set("c1", []byte("v")); !errors.Is(err, ErrOOM) || s.Exists("c0") != 1 {
		t.Fatalf("%v, attendu ErrOOM et c0 toujours là", err)
	}
	if len(s.lastUse) != 0 {
		t.Errorf("%d heures gardées sans éviction", len(s.lastUse))
	}
}

// TestEvictionApproche : avec beaucoup plus de clés que l'échantillon, les clés qui servent restent presque
// toutes. 200 clés dont 100 relues, puis 50 nouvelles. Le choix dépend du hasard : le test fait la moyenne de
// 20 essais. Mesuré sur 3000 essais : 98 clés relues sur 100 restent, contre 78 en effaçant au hasard.
func TestEvictionApproche(t *testing.T) {
	const essais = 20
	restent := 0
	for range essais {
		s, h := nouveau()
		s.EvictLRU = true
		s.MaxMemory = 200 * entrySize("vieille:000", []byte("v"))
		for i := range 100 {
			s.Set(fmt.Sprintf("relue:%03d", i), []byte("v"))
			s.Set(fmt.Sprintf("vieille:%03d", i), []byte("v"))
		}
		h.avancer(time.Second)
		for i := range 100 {
			s.Get(fmt.Sprintf("relue:%03d", i))
		}
		h.avancer(time.Second)
		for i := range 50 {
			if err := s.Set(fmt.Sprintf("neuve:%03d", i), []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		restent += len(s.Keys("relue:*"))
		if len(s.lastUse) != s.Len() {
			t.Fatalf("%d heures pour %d clés", len(s.lastUse), s.Len())
		}
	}
	if moyenne := restent / essais; moyenne < 90 {
		t.Errorf("il reste %d clés relues sur 100 en moyenne, attendu 90 au moins", moyenne)
	}
}

// TestEvictionConcurrente : des lecteurs et des écrivains en même temps, limite toujours respectée. Lancé
// avec -race dans la CI : il montrerait une heure écrite sans protection.
func TestEvictionConcurrente(t *testing.T) {
	s := New()
	s.EvictLRU = true
	s.MaxMemory = 50 * entrySize("c00", []byte("v"))
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 2000 {
				k := fmt.Sprintf("c%02d", (i*7+g)%100)
				if g%2 == 0 {
					s.Get(k)
				} else if err := s.Set(k, []byte("v")); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if s.Used() > s.MaxMemory || s.Used() != int64(s.Len())*entrySize("c00", []byte("v")) {
		t.Errorf("Used = %d pour %d clés, limite %d", s.Used(), s.Len(), s.MaxMemory)
	}
}
