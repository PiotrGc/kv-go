// Tests du mode cluster sans réseau : ce qui doit être identique sur tous les nœuds, et les messages entre eux.
// Les essais de coupure sur trois vrais processus sont dans cmd/kv-go/cluster_linux_test.go.
package server

import (
	"bufio"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/PiotrGc/kv-go/internal/raft"
	"github.com/PiotrGc/kv-go/internal/resp"
	"github.com/PiotrGc/kv-go/internal/store"
)

// args découpe une commande sur les espaces.
func args(s string) [][]byte { return bytes.Fields([]byte(s)) }

// TestEntreesDeterministes : exécuter une entrée ne dépend que d'elle. Celles-ci datent de 1970 et la limite de ce
// nœud est absente : si l'horloge ou la limite locale servait, les réponses seraient différentes.
func TestEntreesDeterministes(t *testing.T) {
	c := &Cluster{db: store.New()}
	c.db.Now = func() time.Time { return time.UnixMilli(c.now) }
	chef := &Cluster{db: store.New()} // seulement pour encode
	for i, e := range []struct {
		now, limit int64
		cmd, want  string
	}{
		{1000, 0, "SET k 5 PX 100", "+OK\r\n"},
		{1050, 0, "INCR k", ":6\r\n"}, // pas encore expirée
		{1050, 200, "SET autre x", "-OOM " + store.ErrOOM.Error() + "\r\n"},
		{1050, 0, "SET autre x", "+OK\r\n"},
		{1100, 0, purge, ""},
		{1100, 0, "DEL k autre", ":1\r\n"}, // k a été effacée par la ligne d'avant
		{1200, 0, "INCR k", ":1\r\n"},
	} {
		chef.now = e.now
		chef.limit = e.limit
		if got := string(c.exec(chef.encode(args(e.cmd)))); got != e.want {
			t.Errorf("ligne %d, %s : %q, attendu %q", i, e.cmd, got, e.want)
		}
		if e.cmd == purge && c.db.Len() != 1 {
			t.Errorf("%d clés après le ménage, 1 attendue", c.db.Len())
		}
	}
	// Après les entrées d'un autre chef, ce nœud garde sa propre limite, et c'est elle qu'il donnera s'il est élu.
	c.limit = 777
	c.exec(chef.encode(args("SET k 1")))
	if _, _, limit, _ := decodeEntry(c.encode(args("GET k"))); limit != 777 || c.db.Limit() != 777 {
		t.Errorf("limite de l'entrée %d et du store %d, 777 attendu", limit, c.db.Limit())
	}
	if got := c.exec("n'importe quoi"); got != nil {
		t.Errorf("entrée illisible : %q", got)
	}
}

// TestModes : toute commande qui change les données doit passer par le journal de Raft. En oublier une rendrait les
// nœuds différents sans aucune erreur. Le store dit lui-même ce qui est une écriture (OnWrite).
func TestModes(t *testing.T) {
	exemples := map[string]string{"SET": "SET k 1", "INCRBY": "INCRBY k 2", "EXPIRE": "EXPIRE k 9", "PEXPIRE": "PEXPIRE k 9",
		"PEXPIREAT": "PEXPIREAT k 9999999999999", "ECHO": "ECHO k", "PING": "PING", "INFO": "INFO", "DBSIZE": "DBSIZE",
		"BGREWRITEAOF": "BGREWRITEAOF", "AUTH": "AUTH k"}
	for name, cmd := range commands {
		ex, ok := exemples[name]
		if !ok {
			ex = name + " k"
		}
		db := store.New()
		db.Set("k", []byte("1"))
		db.Expire("k", time.Now().Add(time.Hour).UnixMilli())
		changed := false
		db.OnWrite = func(...[][]byte) error { changed = true; return nil }
		execute(db, bufio.NewWriter(io.Discard), args(ex))
		if changed != (cmd.mode == write) {
			t.Errorf("%s : change les données = %v, mais mode = %d", ex, changed, cmd.mode)
		}
		// Une lecture en mode local répondrait sur un suiveur en retard.
		if name == "GET" || name == "EXISTS" || name == "KEYS" || name == "TTL" || name == "PTTL" || name == "DBSIZE" {
			if cmd.mode != read {
				t.Errorf("%s doit être une lecture confirmée", name)
			}
		}
	}
}

// TestMessageAllerRetour : un message relu est le même, et un message mal formé est refusé.
func TestMessageAllerRetour(t *testing.T) {
	want := raft.Message{Kind: raft.Append, From: 1, To: 3, Term: 1<<64 - 1, Index: 7, LogTerm: 2, Commit: 6, Round: 9, OK: true,
		Entries: []raft.Entry{{Term: 3, Cmd: "a\r\n\x00é"}, {Term: 4}}}
	got, err := decodeMessage(relire(t, encodeMessage(want)))
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("relu %+v, %v\nattendu %+v", got, err, want)
	}
	for _, bad := range []string{"RAFT", "RAFT 0 1 2 3 4 5 6 7", "RAFT 0 1 2 3 4 5 6 7 1 9", "RAFT 0 1 2 3 -4 5 6 7 1",
		"RAFT 0 1 2 3 x 5 6 7 1", "RAFT 0 1 2 3 9223372036854775808 5 6 7 1", "RAFT 0 1 2 3 4 5 6 7 1 x cmd"} {
		if _, err := decodeMessage(args(bad)); err == nil {
			t.Errorf("%q accepté", bad)
		}
	}
	// Le plus gros message possible doit passer les limites du parser.
	big := raft.Message{Entries: make([]raft.Entry, raft.MaxEntries)}
	big.Entries[0].Cmd = strings.Repeat("x", 4<<20-1)
	big.Entries[1].Cmd = strings.Repeat("x", resp.MaxBulk)
	if m, err := decodeMessage(relire(t, encodeMessage(big))); err != nil || len(m.Entries) != raft.MaxEntries {
		t.Fatalf("%d entrées relues, %v", len(m.Entries), err)
	}
}

// relire passe b dans le parser du serveur.
func relire(t *testing.T, b []byte) [][]byte {
	t.Helper()
	got, err := resp.ReadCommand(resp.NewReader(bytes.NewReader(b)))
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// TestRaftSansCluster : hors cluster, la commande RAFT n'existe pas.
func TestRaftSansCluster(t *testing.T) {
	c := connecter(t, lancer(t, &Server{}))
	echanger(t, c, cmd("RAFT"), "-ERR unknown command 'RAFT', with args beginning with: \r\n")
}

// TestCommandeFausseHorsJournal : une commande au mauvais nombre d'arguments répond son erreur sans passer par le
// journal. Ici, personne ne lit c.requests : si elle y allait, le test resterait bloqué.
func TestCommandeFausseHorsJournal(t *testing.T) {
	c := &Cluster{db: store.New(), requests: make(chan *request), done: make(chan struct{})}
	time.AfterFunc(5*time.Second, func() { close(c.done) })
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	c.execute(w, args("SET k"))
	w.Flush()
	if want := "-" + wrongArgs("SET") + "\r\n"; buf.String() != want {
		t.Errorf("%q, attendu %q", buf.String(), want)
	}
}

// TestPhotoFidele : des données rechargées d'une photo sont les mêmes, échéances comprises, et même les clés expirées
// que personne n'a encore effacées. Une ligne qui n'est pas une donnée est refusée.
func TestPhotoFidele(t *testing.T) {
	from := store.New()
	now := int64(5000)
	from.Now = func() time.Time { return time.UnixMilli(now) }
	from.Set("a", []byte("x\r\n\x00"))
	from.SetOpt("expire", []byte("1"), store.SetOptions{ExpireAt: 6000})
	from.SetOpt("tard", []byte("22"), store.SetOptions{ExpireAt: 9000})
	now = 7000 // « expire » est morte, mais toujours en mémoire

	loaded := newPhotoStore()
	for args := range from.Snapshot(func() {}) {
		if err := restore(loaded, args); err != nil {
			t.Fatal(err)
		}
	}
	to := store.New()
	to.Now = from.Now
	to.Take(loaded)
	v, _ := to.Get("a")
	if to.Len() != 3 || to.Used() != from.Used() || string(v) != "x\r\n\x00" || to.TTL("tard") != 2000 ||
		to.TTL("expire") != store.TTLMissing || !reflect.DeepEqual(to.Overdue(), []string{"expire"}) {
		t.Errorf("%d clés, %d octets, a = %q, TTL %d", to.Len(), to.Used(), v, to.TTL("tard"))
	}

	big := make([]byte, resp.MaxBulk)
	for _, bad := range [][][]byte{args("DEL a"), args("SET a"), args("PEXPIREAT a x"), {[]byte("SET"), []byte("k"), big}} {
		if restore(loaded, bad) == nil {
			t.Errorf("%.30q accepté dans une photo", bad)
		}
	}
}

// TestReecritureAttend : au démarrage, le fichier ne se réécrit pas tant que le nœud ne sait pas ce qui est validé.
// Sinon il garderait tout, et doublerait de taille de redémarrage en redémarrage.
func TestReecritureAttend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft")
	node, _, journal, err := raft.Open(path, 1, []int{2, 3}, electionTimeout)
	if err != nil {
		t.Fatal(err)
	}
	chef := &Cluster{db: store.New()}
	m := raft.Message{Kind: raft.Append, From: 2, To: 1, Term: 1}
	for range 100 {
		m.Entries = append(m.Entries, raft.Entry{Term: 1, Cmd: chef.encode(args("SET k " + strings.Repeat("x", 1000)))})
	}
	node.Step(m)
	journal.Close()

	c, err := NewCluster(store.New(), path, 1, []string{"127.0.0.1:1", "127.0.0.1:1", "127.0.0.1:1"}, "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	size := func() int64 { fi, _ := os.Stat(path); return fi.Size() }
	before, _ := os.Stat(path)
	if err := c.journal.Rewrite(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if now, _ := os.Stat(path); !os.SameFile(before, now) {
		t.Fatalf("fichier déjà réécrit (%d octets) alors que rien n'est validé", size())
	}

	// Un chef dit que tout est validé : la réécriture finit, et ne garde qu'une valeur sur cent. Mandat 99 : ce nœud,
	// seul, a pu se présenter entre-temps.
	c.in <- raft.Message{Kind: raft.Append, From: 2, To: 1, Term: 99, Index: 100, LogTerm: 1, Commit: 100}
	for end := time.Now().Add(10 * time.Second); size() > 2000; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("%d octets, le fichier ne rapetisse pas", size())
		}
	}
}
