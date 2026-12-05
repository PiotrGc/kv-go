// Tests des métriques du serveur (V1.2) : les commandes comptées par nom (et jamais par nom inventé),
// les clients connectés et refusés, la mémoire égale à celle de INFO, et le rejeu du journal non compté.
package server

import (
	"bufio"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PiotrGc/kv-go/internal/aof"
	"github.com/PiotrGc/kv-go/internal/metrics"
	"github.com/PiotrGc/kv-go/internal/store"
)

// page rend la page /metrics de r, comme Prometheus la lirait.
func page(t *testing.T, r *metrics.Registry) string {
	t.Helper()
	var sb strings.Builder
	if err := r.WriteText(&sb); err != nil {
		t.Fatal(err)
	}
	return sb.String()
}

// mesure rend la valeur de la série serie (nom et étiquettes, ex. `kv_go_commands_total{command="get"}`),
// ou -1 si la page ne la contient pas.
func mesure(t *testing.T, r *metrics.Registry, serie string) float64 {
	t.Helper()
	for _, l := range strings.Split(page(t, r), "\n") {
		if v, ok := strings.CutPrefix(l, serie+" "); ok {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				t.Fatalf("valeur illisible pour %s : %q", serie, v)
			}
			return f
		}
	}
	return -1
}

// avecMetriques lance un serveur sur db avec ses métriques, et rend son adresse et le registre.
func avecMetriques(t *testing.T, srv *Server) (string, *metrics.Registry) {
	t.Helper()
	if srv.DB == nil {
		srv.DB = store.New()
	}
	r := metrics.NewRegistry()
	srv.Metrics = NewMetrics(r, srv.DB)
	return lancer(t, srv), r
}

func TestMetriquesCommandes(t *testing.T) {
	addr, r := avecMetriques(t, &Server{})
	c := connecter(t, addr)
	echanger(t, c, cmd("PING"), "+PONG\r\n")
	echanger(t, c, cmd("ping"), "+PONG\r\n")
	echanger(t, c, cmd("SET", "a", "b"), "+OK\r\n")
	echanger(t, c, cmd("GET", "a"), "$1\r\nb\r\n")
	echanger(t, c, cmd("INCR", "n"), ":1\r\n")
	echanger(t, c, cmd("incr", "n"), ":2\r\n")
	// Deux commandes inventées : comptées ensemble dans « unknown », sans leur nom.
	echanger(t, c, cmd("NIMP", "x"), "-ERR unknown command 'NIMP', with args beginning with: 'x' \r\n")
	echanger(t, c, cmd("secret_123"), "-ERR unknown command 'secret_123', with args beginning with: \r\n")

	attendu := map[string]float64{"ping": 2, "set": 1, "get": 1, "incr": 2, "unknown": 2}
	for nom, n := range attendu {
		if v := mesure(t, r, `kv_go_commands_total{command="`+nom+`"}`); v != n {
			t.Errorf("commandes %s : %v, attendu %v", nom, v, n)
		}
	}
	p := strings.ToLower(page(t, r))
	for _, fuite := range []string{"nimp", "secret_123", `"a"`, `"n"`} {
		if strings.Contains(p, fuite) {
			t.Errorf("la page contient %q : un nom inventé ou une clé ne doit jamais devenir une étiquette", fuite)
		}
	}
	if v := mesure(t, r, "kv_go_keys"); v != 2 {
		t.Errorf("kv_go_keys = %v, attendu 2", v)
	}
}

// TestMetriqueMemoireEgaleInfo : kv_go_memory_used_bytes et kv_go_memory_max_bytes donnent les mêmes
// nombres que INFO (used_memory et maxmemory).
func TestMetriqueMemoireEgaleInfo(t *testing.T) {
	db := store.New()
	db.MaxMemory = 1 << 20
	addr, r := avecMetriques(t, &Server{DB: db})
	c := connecter(t, addr)
	echanger(t, c, cmd("SET", "cle", strings.Repeat("v", 500)), "+OK\r\n")
	echanger(t, c, cmd("INCR", "compteur"), ":1\r\n")

	io.WriteString(c, cmd("INFO"))
	br := bufio.NewReader(c)
	info := map[string]string{}
	entete, _ := br.ReadString('\n') // « $<longueur> »
	n, _ := strconv.Atoi(strings.TrimSpace(entete[1:]))
	corps := make([]byte, n+2)
	if _, err := io.ReadFull(br, corps); err != nil {
		t.Fatal(err)
	}
	for _, l := range strings.Split(string(corps), "\r\n") {
		if k, v, ok := strings.Cut(l, ":"); ok {
			info[k] = v
		}
	}
	for serie, cle := range map[string]string{"kv_go_memory_used_bytes": "used_memory", "kv_go_memory_max_bytes": "maxmemory"} {
		if v := mesure(t, r, serie); strconv.FormatFloat(v, 'f', -1, 64) != info[cle] {
			t.Errorf("%s = %v, INFO %s = %s", serie, v, cle, info[cle])
		}
	}
	if info["used_memory"] == "0" || info["used_memory"] == "" {
		t.Fatalf("used_memory = %q après deux écritures", info["used_memory"])
	}
}

// TestMetriquesClients : la jauge suit les clients connectés et revient à 0 ; un client refusé par
// max-clients est compté.
func TestMetriquesClients(t *testing.T) {
	addr, r := avecMetriques(t, &Server{MaxClients: 1})
	a := connecter(t, addr)
	echanger(t, a, cmd("PING"), "+PONG\r\n")
	if v := mesure(t, r, "kv_go_clients_connected"); v != 1 {
		t.Fatalf("connectés = %v, attendu 1", v)
	}
	b := connecter(t, addr)
	echanger(t, b, "", "-ERR max number of clients reached\r\n")
	b.Read(make([]byte, 1)) // attend la fermeture : le refus est compté juste avant
	if v := mesure(t, r, "kv_go_clients_rejected_total"); v != 1 {
		t.Errorf("refusés = %v, attendu 1", v)
	}
	if v := mesure(t, r, "kv_go_clients_connected"); v != 1 {
		t.Errorf("connectés après un refus = %v, attendu 1 (un client refusé n'est jamais connecté)", v)
	}
	a.Close()
	debut := time.Now()
	for mesure(t, r, "kv_go_clients_connected") != 0 {
		if time.Since(debut) > 2*time.Second {
			t.Fatal("la jauge des clients connectés n'est pas revenue à 0")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestRejeuNonCompte : les commandes rejouées depuis le journal au démarrage ne sont pas des commandes
// de clients : aucun compteur de commandes ne bouge, mais les clés rechargées sont bien là.
func TestRejeuNonCompte(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	a, err := aof.Open(path, aof.Always)
	if err != nil {
		t.Fatal(err)
	}
	ecrit := store.New()
	ecrit.OnWrite = a.Append
	ecrit.Set("a", []byte("1"))
	ecrit.Set("b", []byte("2"))
	ecrit.IncrBy("n", 5)
	a.Close()

	db := store.New()
	r := metrics.NewRegistry()
	NewMetrics(r, db) // branché AVANT le rejeu : le pire cas
	if n, _, err := Replay(db, path); err != nil || n != 3 {
		t.Fatalf("Replay : %d commandes, %v", n, err)
	}
	if strings.Contains(page(t, r), "kv_go_commands_total{") {
		t.Errorf("le rejeu a compté des commandes :\n%s", page(t, r))
	}
	if v := mesure(t, r, "kv_go_keys"); v != 3 {
		t.Errorf("kv_go_keys = %v après le rejeu, attendu 3", v)
	}
}
