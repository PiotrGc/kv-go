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
	n, journal, err := Open(path, 2, []int{1, 3}, func() int { return 10 })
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
	if _, _, err := Open(path, 2, []int{1, 3}, func() int { return 10 }); err == nil {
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
