// Tests de la V1.6 : ce que maxmemory compte doit rester proche de la mémoire vraiment occupée.
package server

import (
	"bufio"
	"fmt"
	"io"
	"runtime"
	"strings"
	"testing"

	"github.com/PiotrGc/kv-go/internal/resp"
	"github.com/PiotrGc/kv-go/internal/store"
)

// tas rend les octets encore utilisés par le programme, après un passage du ramasse-miettes.
func tas() int64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// remplir envoie n SET (avec les options opt) par le parser, comme le ferait un client, dans un store avec ou
// sans éviction LRU. Rend le store et la mémoire vraiment gardée.
func remplir(t *testing.T, lru bool, n, taille int, opt ...string) (*store.Store, int64) {
	t.Helper()
	db, w, valeur := store.New(), bufio.NewWriter(io.Discard), strings.Repeat("v", taille)
	db.EvictLRU = lru
	br := resp.NewReader(nil) // un seul lecteur, comme pour une connexion
	avant := tas()
	for i := range n {
		req := cmd(append([]string{"SET", fmt.Sprintf("cle:%08d", i), valeur}, opt...)...)
		br.Reset(strings.NewReader(req))
		args, err := resp.ReadCommand(br)
		if err != nil {
			t.Fatal(err)
		}
		execute(db, w, args)
	}
	return db, tas() - avant
}

// TestMemoireCompteeProcheDuReel : le test de passage de la V1.6. Avant, une valeur de 3 octets en gardait
// plus de 500, et le conteneur aurait été tué bien avant maxmemory.
// 50 000 et 60 000 clés : une map de Go grandit entre les deux, elle est presque pleine puis à moitié vide.
func TestMemoireCompteeProcheDuReel(t *testing.T) {
	for _, c := range []struct {
		n, taille int
		opt       []string
		lru       bool
	}{
		{50_000, 3, nil, false}, {60_000, 3, nil, false}, {50_000, 40, nil, false}, {60_000, 40, nil, false},
		{50_000, 3, []string{"EX", "1000"}, false}, {60_000, 3, []string{"EX", "1000"}, false},
		{20_000, 600, nil, false}, {20_000, 1000, nil, false}, {2_000, 5000, nil, false}, {200, 100_000, nil, false}, {20, 1_100_000, nil, false},
		// Avec l'éviction, chaque clé garde aussi son heure d'utilisation, et un cache est toujours plein.
		{50_000, 3, nil, true}, {60_000, 3, nil, true}, {60_000, 3, []string{"EX", "1000"}, true}, {60_000, 40, nil, true},
	} {
		db, reel := remplir(t, c.lru, c.n, c.taille, c.opt...)
		rapport := float64(reel) / float64(db.Used())
		t.Logf("%7d clés de %7d octets %v lru=%v : compté %4d o/clé, réel %4d o/clé, rapport %.2f", c.n, c.taille, c.opt, c.lru, db.Used()/int64(c.n), reel/int64(c.n), rapport)
		if rapport > 1.35 || rapport < 0.55 { // au-dessus de 1, maxmemory laisse passer plus que prévu
			t.Errorf("%d clés de %d octets %v lru=%v : la mémoire réelle vaut %.2f fois la mémoire comptée", c.n, c.taille, c.opt, c.lru, rapport)
		}
	}
}
