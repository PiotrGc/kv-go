// Tests du store : lecture, écriture, suppression, compteurs et motif de KEYS.
package store

import (
	"errors"
	"math"
	"slices"
	"strconv"
	"sync"
	"testing"
)

func TestSetGetDel(t *testing.T) {
	s := New()
	if _, ok := s.Get("a"); ok {
		t.Fatal("une clé jamais posée existe")
	}
	s.Set("a", []byte("1"))
	s.Set("a", []byte("2")) // SET remplace
	if v, ok := s.Get("a"); !ok || string(v) != "2" {
		t.Fatalf("Get(a) = %q, %v ; attendu « 2 »", v, ok)
	}
	s.Set("b", []byte(""))
	// EXISTS compte les doublons, comme Redis : EXISTS a a = 2.
	if n := s.Exists("a", "a", "b", "absente"); n != 3 {
		t.Fatalf("Exists = %d, attendu 3", n)
	}
	if n, err := s.Del("a", "absente", "a"); err != nil || n != 1 {
		t.Fatalf("Del = %d, attendu 1 (une seule clé supprimée pour de vrai)", n)
	}
	if _, ok := s.Get("a"); ok {
		t.Fatal("a existe encore après Del")
	}
}

func TestIncrBy(t *testing.T) {
	s := New()
	if v, err := s.IncrBy("n", 1); v != 1 || err != nil {
		t.Fatalf("INCR sur une clé absente = %d, %v ; attendu 1 (une clé absente vaut 0)", v, err)
	}
	if v, err := s.IncrBy("n", -11); v != -10 || err != nil {
		t.Fatalf("= %d, %v ; attendu -10", v, err)
	}
	if v, _ := s.Get("n"); string(v) != "-10" {
		t.Fatalf("valeur stockée %q, attendu « -10 »", v)
	}

	// Ce que Redis refuse comme entier : espaces, +, zéros en tête, -0, vide, trop grand.
	for _, mauvais := range []string{"abc", " 1", "1 ", "+1", "01", "-0", "", "1.5", "9223372036854775808"} {
		s.Set("x", []byte(mauvais))
		if _, err := s.IncrBy("x", 1); !errors.Is(err, ErrNotInteger) {
			t.Errorf("INCR sur %q : %v, attendu ErrNotInteger", mauvais, err)
		}
	}

	s.Set("max", []byte(strconv.FormatInt(math.MaxInt64, 10)))
	if _, err := s.IncrBy("max", 1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("INCR sur MaxInt64 : %v, attendu ErrOverflow", err)
	}
	s.Set("min", []byte(strconv.FormatInt(math.MinInt64, 10)))
	if _, err := s.IncrBy("min", -1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("DECR sur MinInt64 : %v, attendu ErrOverflow", err)
	}
	if v, _ := s.Get("max"); string(v) != strconv.FormatInt(math.MaxInt64, 10) {
		t.Fatalf("un INCR refusé a modifié la valeur : %q", v)
	}
}

// TestIncrConcurrent : 100 goroutines × 1000 INCR sur la même clé. Sans verrou autour du
// « lire, ajouter 1, écrire », des incréments se perdraient, et -race le signalerait.
func TestIncrConcurrent(t *testing.T) {
	s := New()
	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				s.IncrBy("c", 1)
			}
		}()
	}
	wg.Wait()
	if v, _ := s.Get("c"); string(v) != "100000" {
		t.Fatalf("total %s, attendu 100000 (des incréments se sont perdus)", v)
	}
}

func TestKeys(t *testing.T) {
	s := New()
	for _, k := range []string{"user:1", "user:2", "user/3", "session:a"} {
		s.Set(k, nil)
	}
	got := s.Keys("user*")
	slices.Sort(got)
	if want := []string{"user/3", "user:1", "user:2"}; !slices.Equal(got, want) {
		t.Fatalf("Keys(user*) = %q, attendu %q", got, want)
	}
	if got := s.Keys("*"); len(got) != 4 {
		t.Fatalf("Keys(*) = %q, attendu les 4 clés", got)
	}
}

// TestMatch : le motif de KEYS suit les règles de Redis (stringmatchlen), qui ne sont pas celles de
// path.Match : chez Redis, * traverse aussi les « / ».
func TestMatch(t *testing.T) {
	cas := []struct {
		motif, s string
		attendu  bool
	}{
		{"*", "", true},
		{"*", "a/b", true}, // path.Match rendrait false
		{"h?llo", "hello", true},
		{"h?llo", "hllo", false},
		{"h*llo", "hllo", true},
		{"h*llo", "heeeello", true},
		{"h*llo", "hello!", false},
		{"*llo*", "hello world", true},
		{"a*b*c", "aXbYbZc", true},
		{"a*b*c", "aXbYbZ", false},
		{"h[ae]llo", "hallo", true},
		{"h[ae]llo", "hillo", false},
		{"h[^e]llo", "hallo", true},
		{"h[^e]llo", "hello", false},
		{"h[a-c]llo", "hbllo", true},
		{"h[a-c]llo", "hdllo", false},
		{"h[c-a]llo", "hbllo", true}, // Redis remet une plage à l'envers dans l'ordre
		{`h\*llo`, "h*llo", true},
		{`h\*llo`, "hello", false},
		{`[\]]`, "]", true},
		{"exact", "exact", true},
		{"exact", "exacte", false},
		{"", "", true},
		{"", "a", false},
	}
	for _, c := range cas {
		if got := Match(c.motif, c.s); got != c.attendu {
			t.Errorf("Match(%q, %q) = %v, attendu %v", c.motif, c.s, got, c.attendu)
		}
	}
}

// FuzzMatch : aucun motif, même mal formé (« [ » sans fin, « \ » final…), ne fait planter Match.
func FuzzMatch(f *testing.F) {
	f.Add("h[a-", "hb")
	f.Add(`\`, `\`)
	f.Add("[^", "x")
	f.Fuzz(func(t *testing.T, motif, s string) {
		Match(motif, s)
	})
}
