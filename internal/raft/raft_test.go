// Tests de l'élection : un faux cluster en mémoire, où le réseau, le temps et les pannes sortent d'une
// graine. La même graine rejoue exactement le même scénario :
//
//	go test ./internal/raft -run 'TestUnSeulChef/graine=42$'
package raft

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

// flight : un message en route, livré au tick at.
type flight struct {
	at  int
	msg Message
}

// cluster : le faux cluster. nodes[0] est vide, car les numéros commencent à 1.
type cluster struct {
	t       *testing.T
	rng     *rand.Rand
	nodes   []*Node
	now     int
	net     []flight
	calm    bool           // vrai : plus de pertes, de retards ni de coupures
	stopped []int          // jusqu'à quel tick le nœud est arrêté (il garde sa mémoire)
	cut     []int          // jusqu'à quel tick le nœud est isolé : il tourne, mais rien ne passe
	leaders map[uint64]int // le chef vu dans chaque mandat
}

func newCluster(t *testing.T, size int, seed uint64) *cluster {
	c := &cluster{t: t, rng: rand.New(rand.NewPCG(seed, 0)), nodes: make([]*Node, size+1),
		stopped: make([]int, size+1), cut: make([]int, size+1), leaders: map[uint64]int{}}
	for id := 1; id <= size; id++ {
		var peers []int
		for p := 1; p <= size; p++ {
			if p != id {
				peers = append(peers, p)
			}
		}
		c.nodes[id] = New(id, peers, func() int { return 10 + c.rng.IntN(10) })
	}
	return c
}

// send met des messages en route. Hors calme : 20 % perdus, 20 % en double, chacun avec son retard,
// donc aussi dans le désordre.
func (c *cluster) send(msgs []Message) {
	for _, m := range msgs {
		copies, delay := 1, 1
		if !c.calm {
			delay = 15
			switch p := c.rng.IntN(10); {
			case p < 2:
				copies = 0
			case p < 4:
				copies = 2
			}
		}
		for range copies {
			c.net = append(c.net, flight{c.now + 1 + c.rng.IntN(delay), m})
		}
	}
}

// check vérifie, après chaque action du nœud id, qu'il n'est pas le deuxième chef de son mandat.
func (c *cluster) check(id int) {
	n := c.nodes[id]
	if n.Role() != Leader {
		return
	}
	if other, ok := c.leaders[n.Term()]; ok && other != id {
		c.t.Fatalf("tick %d : les nœuds %d et %d sont chefs du même mandat %d", c.now, other, id, n.Term())
	}
	c.leaders[n.Term()] = id
}

// tick avance d'une unité de temps : les pannes, puis les messages arrivés, puis l'horloge de chacun.
func (c *cluster) tick() {
	c.now++
	if !c.calm && c.rng.IntN(40) == 0 {
		down := c.stopped
		if c.rng.IntN(2) == 0 {
			down = c.cut
		}
		down[1+c.rng.IntN(len(c.nodes)-1)] = c.now + c.rng.IntN(80)
	}

	var due []Message
	c.net = slices.DeleteFunc(c.net, func(f flight) bool {
		if f.at > c.now {
			return false
		}
		due = append(due, f.msg)
		return true
	})
	for _, m := range due {
		if c.stopped[m.To] > c.now || c.cut[m.To] > c.now || c.cut[m.From] > c.now {
			continue // perdu : un des deux bouts est coupé
		}
		c.send(c.nodes[m.To].Step(m))
		c.check(m.To)
	}
	for id := 1; id < len(c.nodes); id++ {
		if c.stopped[id] <= c.now {
			c.send(c.nodes[id].Tick())
			c.check(id)
		}
	}
}

// heal arrête toutes les pannes. Les messages déjà en route arrivent quand même.
func (c *cluster) heal() {
	c.calm = true
	clear(c.stopped)
	clear(c.cut)
}

// run avance de n ticks.
func (c *cluster) run(n int) {
	for range n {
		c.tick()
	}
}

// leader rend le seul chef d'un cluster calme, et vérifie que tous suivent son mandat.
func (c *cluster) leader() int {
	c.t.Helper()
	leader := 0
	for id := 1; id < len(c.nodes); id++ {
		if c.nodes[id].Role() == Leader {
			if leader != 0 {
				c.t.Fatalf("deux chefs dans un cluster calme : %d et %d", leader, id)
			}
			leader = id
		}
	}
	if leader == 0 {
		c.t.Fatal("aucun chef dans un cluster calme")
	}
	for id := 1; id < len(c.nodes); id++ {
		if c.nodes[id].Term() != c.nodes[leader].Term() {
			c.t.Fatalf("le nœud %d est au mandat %d, le chef au mandat %d", id, c.nodes[id].Term(), c.nodes[leader].Term())
		}
	}
	return leader
}

// TestUnSeulChef : 5000 scénarios au hasard, à 3 ou 5 nœuds. Jamais deux chefs dans un mandat, et un
// chef finit par gagner quand les pannes s'arrêtent (sinon, ne jamais élire personne passerait le test).
// À 3 nœuds, une seule voix en plus de la sienne suffit : les votes comptés en double ne se voient qu'à 5.
func TestUnSeulChef(t *testing.T) {
	for seed := range uint64(5000) {
		t.Run(fmt.Sprintf("graine=%d", seed), func(t *testing.T) {
			c := newCluster(t, 3+2*int(seed%2), seed)
			c.run(400)
			c.heal()
			c.run(300)
			c.leader()
		})
	}
}

// TestNoeudIsole : un nœud coupé des autres se présente sans fin, mais n'est jamais élu.
func TestNoeudIsole(t *testing.T) {
	c := newCluster(t, 3, 1)
	n := c.nodes[1]
	for range 1000 {
		n.Tick() // ses messages ne partent jamais
		if n.Role() == Leader {
			t.Fatalf("élu tout seul au mandat %d", n.Term())
		}
	}
	if n.Role() != Candidate || n.Term() < 10 {
		t.Fatalf("rôle %d, mandat %d : il aurait dû se présenter plusieurs fois", n.Role(), n.Term())
	}
}

// TestAncienChef : le chef est isolé, les autres en élisent un nouveau. À son retour, l'ancien recule.
func TestAncienChef(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.heal()
	c.run(200)
	old := c.leader()
	term := c.nodes[old].Term()

	c.cut[old] = c.now + 200
	c.run(199)
	// Isolé, il se croit encore chef : c'est normal, il ne sait rien du nouveau mandat.
	if c.nodes[old].Role() != Leader || c.nodes[old].Term() != term {
		t.Fatalf("l'ancien chef isolé a changé : rôle %d, mandat %d", c.nodes[old].Role(), c.nodes[old].Term())
	}

	c.run(20)
	if l := c.leader(); l == old || c.nodes[l].Term() <= term {
		t.Fatalf("chef %d au mandat %d, l'ancien était %d au mandat %d", l, c.nodes[l].Term(), old, term)
	}
}

// TestAncienChefPrevenu : la réponse à un battement dépassé suffit à faire reculer un ancien chef.
func TestAncienChefPrevenu(t *testing.T) {
	old := &Node{id: 1, peers: []int{2, 3}, role: Leader, term: 1, votedFor: 1}
	other := &Node{id: 2, peers: []int{1, 3}, term: 2}

	replies := other.Step(Message{Kind: Heartbeat, From: 1, To: 2, Term: 1})
	if len(replies) != 1 {
		t.Fatalf("%d réponses à un battement dépassé, 1 attendue", len(replies))
	}
	old.Step(replies[0])
	if old.Role() != Follower || old.Term() != 2 {
		t.Fatalf("rôle %d, mandat %d : l'ancien chef aurait dû reculer au mandat 2", old.Role(), old.Term())
	}
}
