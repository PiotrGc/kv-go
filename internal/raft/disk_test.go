// Tests du disque : un vrai fichier, et une écriture qui rate.
package raft

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/PiotrGc/kv-go/internal/resp"
)

// open ouvre le nœud 2 d'un cluster de 3, et ferme son fichier à la fin du test.
func open(t *testing.T, path string) *Node {
	t.Helper()
	n, _, journal, err := Open(path, 2, []int{1, 3}, func() int { return 10 })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { journal.Close() })
	return n
}

// TestRedemarrage : après une copie, un conflit et un vote, un nœud rouvert n'a rien oublié. Surtout, il
// refuse de voter une deuxième fois dans le même mandat.
func TestRedemarrage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft")
	n := open(t, path)
	a, b, c := Entry{1, "a"}, Entry{1, "b\r\n"}, Entry{2, "c"}
	n.Step(Message{Kind: Append, From: 1, To: 2, Term: 1, Entries: []Entry{a, b, b}})
	n.Step(Message{Kind: Append, From: 3, To: 2, Term: 2, Index: 1, LogTerm: 1, Entries: []Entry{c}}) // b, b effacées
	ask := Message{Kind: VoteRequest, From: 1, To: 2, Term: 5, Index: 2, LogTerm: 2}
	if got := n.Step(ask); !got[0].OK {
		t.Fatal("vote refusé à un candidat à jour")
	}

	// Une ligne coupée à la fin du fichier : une panne pendant l'écriture suivante.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.WriteString("*4\r\n$4\r\nVOTE\r\n$1\r\n9")
	f.Close()

	n = open(t, path)
	if n.term != 5 || n.votedFor != 1 || !slices.Equal(n.log, []Entry{{}, a, c}) {
		t.Fatalf("relu : mandat %d, vote %d, journal %v", n.term, n.votedFor, n.log)
	}
	ask.From = 3
	if got := n.Step(ask); got[0].OK {
		t.Fatal("deuxième vote dans le même mandat après un redémarrage")
	}
}

// TestFichierAbime : un octet changé dans une commande garde la bonne longueur. Seule la somme de contrôle le
// voit, et le nœud refuse de démarrer.
func TestFichierAbime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft")
	n := open(t, path)
	n.Step(Message{Kind: Append, From: 1, To: 2, Term: 1, Entries: []Entry{{1, "SET solde 100"}}})
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, bytes.Replace(data, []byte("100"), []byte("900"), 1), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := Open(path, 2, []int{1, 3}, func() int { return 10 }); err == nil {
		t.Fatal("un fichier abîmé a été accepté")
	}
}

// TestDisqueEnPanne : si l'écriture rate, le nœud ne promet rien et s'arrête, même si le disque revient.
func TestDisqueEnPanne(t *testing.T) {
	var fault error
	n := New(2, []int{1, 3}, func() int { return 10 }, func(...[][]byte) error { return fault })
	ask := Message{Kind: VoteRequest, From: 1, To: 2, Term: 1}

	fault = errors.New("disque plein")
	if got := n.Step(ask); got != nil || n.Err() != fault {
		t.Fatalf("réponse %v et erreur %v après une écriture ratée", got, n.Err())
	}
	fault = nil
	if got := n.Step(ask); got != nil {
		t.Fatalf("le nœud arrêté répond %v", got)
	}

	// Un chef dont le disque tombe en panne refuse la commande.
	n = New(1, []int{2, 3}, func() int { return 1 }, func(...[][]byte) error { return fault })
	n.Tick()
	n.Step(Message{Kind: VoteReply, From: 2, To: 1, Term: 1, OK: true})
	if _, _, _, ok := n.Propose(strings.Repeat("x", resp.MaxBulk+1)); ok {
		t.Fatal("commande acceptée alors qu'elle serait impossible à relire")
	}
	fault = errors.New("disque plein")
	if _, _, msgs, ok := n.Propose("x"); ok || msgs != nil {
		t.Fatalf("commande acceptée sans disque : %v", msgs)
	}
}

// TestEntreeTropGrosse : une entrée impossible à relire, reçue d'un autre nœud, arrête celui-ci sans abîmer
// son fichier : il peut redémarrer.
func TestEntreeTropGrosse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft")
	n := open(t, path)
	a := Entry{1, "a"}
	n.Step(Message{Kind: Append, From: 1, To: 2, Term: 1, Entries: []Entry{a}})
	big := Entry{1, strings.Repeat("x", resp.MaxBulk+1)}
	if got := n.Step(Message{Kind: Append, From: 1, To: 2, Term: 1, Index: 1, LogTerm: 1, Entries: []Entry{big}}); got != nil || n.Err() == nil {
		t.Fatalf("réponse %v et erreur %v : l'entrée aurait dû être refusée", got, n.Err())
	}
	if n = open(t, path); !slices.Equal(n.log, []Entry{{}, a}) {
		t.Fatalf("%d entrées relues, 1 attendue", n.last())
	}
}

// TestPhotoCoupee : le nœud tombe pendant qu'il écrit une photo reçue. Il repart sans elle, avec ce qu'il avait, et
// peut en recevoir une autre à la suite du même fichier.
func TestPhotoCoupee(t *testing.T) {
	data := func(yield func([][]byte) bool) {
		_ = yield([][]byte{[]byte("SET"), []byte("k"), []byte("1")}) && yield([][]byte{[]byte("SET"), []byte("l"), []byte("2")})
	}
	path := filepath.Join(t.TempDir(), "raft")
	n := open(t, path)
	a := Entry{1, "a"}
	n.Step(Message{Kind: Append, From: 1, To: 2, Term: 1, Entries: []Entry{a}})
	m := Message{Kind: Snapshot, From: 1, To: 2, Term: 2, Index: 9, LogTerm: 2}
	full := slices.Collect(snapLines(m.Index, m.LogTerm, data))
	n.save(full[:len(full)-1]...) // tout, sauf DONE

	n = open(t, path)
	if n.Applied() != 0 || !slices.Equal(n.log, []Entry{{}, a}) {
		t.Fatalf("après une photo coupée : entrée %d, journal %v", n.Applied(), n.log)
	}
	if ok, got := n.Install(m, data); !ok || !got[0].OK || got[0].Index != 9 {
		t.Fatalf("photo refusée : %v, %v", ok, got)
	}
	n.Step(Message{Kind: Append, From: 1, To: 2, Term: 2, Index: 9, LogTerm: 2, Entries: []Entry{{2, "dix"}}})

	n, state, journal, err := Open(path, 2, []int{1, 3}, func() int { return 10 })
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	if n.Applied() != 9 || n.last() != 10 || n.term != 2 || len(state) != 2 || string(state[1][2]) != "2" {
		t.Fatalf("relu : entrée %d, dernière %d, mandat %d, données %q", n.Applied(), n.last(), n.term, state)
	}
}

// TestPhotoRegles : ce qu'une photo ne doit pas faire perdre, et celles qu'il faut refuser.
func TestPhotoRegles(t *testing.T) {
	data := func(func([][]byte) bool) {}
	a := Entry{1, "a"}
	node := func(save func(...[][]byte) error) *Node {
		n := New(2, []int{1, 3}, func() int { return 10 }, save)
		n.Step(Message{Kind: Append, From: 1, To: 2, Term: 1, Entries: []Entry{a, a, a}})
		return n
	}

	// Les entrées qui suivent la photo ont été promises au chef : elles restent.
	n := node(noDisk)
	if ok, _ := n.Install(Message{Kind: Snapshot, From: 1, To: 2, Term: 1, Index: 2, LogTerm: 1}, data); !ok || n.last() != 3 || n.at(3) != a {
		t.Fatalf("installée %v, dernière entrée %d, 3 attendue", ok, n.last())
	}

	// Un ancien chef apprend qu'il est dépassé, et sa photo ne sert pas.
	n = node(noDisk)
	n.Step(Message{Kind: VoteRequest, From: 3, To: 2, Term: 5, Index: 3, LogTerm: 1})
	ok, got := n.Install(Message{Kind: Snapshot, From: 1, To: 2, Term: 1, Index: 2, LogTerm: 1}, data)
	if ok || len(got) != 1 || got[0].OK || got[0].Term != 5 || n.Leader() != 0 {
		t.Fatalf("photo d'un ancien chef : installée %v, réponse %v", ok, got)
	}

	// Le disque rate : rien n'est promis, et le nœud s'arrête.
	var fault error
	n = node(func(...[][]byte) error { return fault })
	fault = errors.New("disque plein")
	ok, got = n.Install(Message{Kind: Snapshot, From: 1, To: 2, Term: 1, Index: 9, LogTerm: 1}, data)
	if ok || got != nil || n.Err() != fault || n.Applied() != 0 {
		t.Fatalf("disque en panne : installée %v, réponse %v, erreur %v", ok, got, n.Err())
	}
}
