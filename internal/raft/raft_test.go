// Tests de Raft : un faux cluster en mémoire, où le réseau, le temps et les pannes sortent d'une
// graine. La même graine rejoue exactement le même scénario :
//
//	go test ./internal/raft -run 'TestSurete/graine=42$'
package raft

import (
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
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
	calm    bool         // vrai : plus de pertes, de retards ni de coupures
	stopped []int        // jusqu'à quel tick le nœud est arrêté (il garde sa mémoire, sauf si restart l'efface)
	small   bool         // messages d'une ou deux entrées
	forget  bool         // presque aucune entrée appliquée gardée en mémoire : beaucoup de photos (V2.4)
	disks   [][][][]byte // les lignes écrites sur le disque de chaque nœud : tout ce qui survit à un redémarrage
	cut     []int        // jusqu'à quel tick le nœud est isolé : il tourne, mais rien ne passe

	// Ce que l'arbitre retient pour vérifier les règles de sûreté (voir check).
	leaders   map[uint64]int // le chef vu dans chaque mandat
	before    []snapshot     // l'état de chaque nœud après sa dernière action
	committed []commit       // toutes les entrées validées, dans l'ordre ; committed[0] est vide
	applied   []int          // combien d'entrées chaque nœud a appliquées
	reads     []read         // les lectures en attente de confirmation
	served    int            // combien de lectures ont été confirmées
	installed int            // combien de photos ont été installées
	figure8   int            // combien de fois un chef avait une ancienne entrée sur la majorité sans pouvoir la valider
}

// snapshot : ce qu'on compare entre deux actions d'un nœud.
type snapshot struct {
	term uint64
	role Role
	base int
	log  []Entry // tel quel, sans les entrées oubliées
	full []Entry // avec elles
}

// read : une lecture demandée au nœud id, chef du mandat term, au tour round. Elle doit voir au moins les want
// premières entrées : celles qui étaient déjà validées quelque part au moment de la demande.
type read struct {
	id    int
	term  uint64
	round uint64
	want  int
}

// commit : une entrée validée, et le mandat du chef qui l'a validée en premier.
type commit struct {
	Entry
	by uint64
}

func newCluster(t *testing.T, size int, seed uint64) *cluster {
	c := &cluster{t: t, rng: rand.New(rand.NewPCG(seed, 0)), small: seed%4 < 2, forget: seed%8 < 4, nodes: make([]*Node, size+1), disks: make([][][][]byte, size+1),
		stopped: make([]int, size+1), cut: make([]int, size+1), leaders: map[uint64]int{},
		before: make([]snapshot, size+1), committed: make([]commit, 1), applied: make([]int, size+1)}
	for id := 1; id <= size; id++ {
		c.start(id)
	}
	return c
}

// start crée le nœud id à partir de son disque seulement, comme après un redémarrage.
// Hors calme, une écriture sur 50 est coupée par une panne : seul un début des lignes arrive sur le disque.
func (c *cluster) start(id int) {
	var peers []int
	for p := 1; p < len(c.nodes); p++ {
		if p != id {
			peers = append(peers, p)
		}
	}
	n := New(id, peers, func() int { return 10 + c.rng.IntN(10) }, func(cmds ...[][]byte) error {
		if !c.calm && c.rng.IntN(50) == 0 {
			c.disks[id] = append(c.disks[id], cmds[:c.rng.IntN(len(cmds)+1)]...)
			return errors.New("panne pendant l'écriture")
		}
		c.disks[id] = append(c.disks[id], cmds...)
		return nil
	})
	var ph photo
	for _, l := range c.disks[id] {
		if err := n.replay(l, &ph); err != nil {
			c.fail("le nœud %d ne peut pas relire son disque : %v", id, err)
		}
	}
	if want := slices.Collect(c.state(n.Applied())); !reflect.DeepEqual(ph.state, want) {
		c.fail("le nœud %d relit %d données, %d attendues à l'entrée %d", id, len(ph.state), len(want), n.Applied())
	}
	if c.forget {
		n.keep = c.rng.IntN(400) // de 0 à 6 entrées
	}
	// Un scénario sur deux envoie le journal par tout petits morceaux : les nœuds restent plus longtemps à moitié
	// à jour, et c'est la seule façon de passer par le piège de la figure 8.
	if c.small && !c.calm {
		n.batch = 1 + c.rng.IntN(2)
	}
	c.nodes[id] = n
	c.applied[id] = n.Applied() // il repart de sa photo, et refait la suite
}

// state rend les données à l'entrée index. Ici, ce sont simplement toutes les commandes appliquées jusque-là.
func (c *cluster) state(index int) iter.Seq[[][]byte] {
	return func(yield func([][]byte) bool) {
		for _, e := range c.committed[1 : index+1] {
			if !yield([][]byte{[]byte(e.Cmd)}) {
				return
			}
		}
	}
}

// full rend tout le journal d'un nœud, entrées oubliées comprises : elles étaient appliquées, donc validées.
func (c *cluster) full(n *Node) []Entry {
	var log []Entry
	for _, e := range c.committed[:n.base+1] {
		log = append(log, e.Entry)
	}
	if log[n.base].Term != n.log[0].Term {
		c.fail("mandat %d retenu pour l'entrée %d, %d attendu", n.log[0].Term, n.base, log[n.base].Term)
	}
	return append(log, n.log[1:]...)
}

// restart coupe le nœud id entre deux actions et le recrée : il doit retrouver son mandat, son vote et son
// journal, et rien d'autre.
func (c *cluster) restart(id int) {
	old := c.nodes[id]
	c.start(id)
	if n := c.nodes[id]; n.term != old.term || n.votedFor != old.votedFor || !slices.Equal(c.full(n), c.full(old)) {
		c.fail("le nœud %d a oublié quelque chose en redémarrant", id)
	}
	c.check(id)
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

// check vérifie, après CHAQUE action du nœud id, les cinq règles de sûreté de Raft (figure 3 de l'article).
// Elles ne parlent que de l'état des nœuds : si id n'a pas changé, il n'y a rien à revérifier.
func (c *cluster) check(id int) {
	if c.nodes[id].Err() != nil { // une panne pendant l'écriture : il repart de son disque, plus tard
		c.start(id)
		c.stopped[id] = c.now + c.rng.IntN(40)
	}
	n, old := c.nodes[id], c.before[id]
	fresh := n.Committed()

	// Lectures sûres : une lecture confirmée voit tout ce qui était validé quand elle a été demandée, même si
	// c'est un autre chef qui l'a validé.
	c.reads = slices.DeleteFunc(c.reads, func(r read) bool {
		if r.id != id || n.term == r.term && n.role == Leader && n.Confirmed() < r.round {
			return false
		}
		if n.term == r.term && n.role == Leader {
			c.served++
			if got := c.applied[id] + len(fresh); got < r.want {
				c.fail("vieille lecture : le chef %d (mandat %d) voit %d entrées, %d étaient validées", id, r.term, got, r.want)
			}
		}
		return true // confirmée, ou abandonnée parce que ce nœud n'est plus chef
	})
	if len(fresh) == 0 && n.term == old.term && n.role == old.role && n.base == old.base && slices.Equal(n.log, old.log) {
		return
	}
	// 5. (en premier : les autres ont besoin de la liste à jour) Machines à états identiques : la k-ième commande
	// appliquée est la même sur tous les nœuds.
	for _, e := range fresh {
		c.applied[id]++
		k := c.applied[id]
		if k == len(c.committed) {
			c.committed = append(c.committed, commit{e, n.term})
		} else if c.committed[k].Entry != e {
			c.fail("le nœud %d applique %v en position %d, un autre y a appliqué %v", id, e, k, c.committed[k].Entry)
		}
	}

	log := c.full(n)
	c.before[id] = snapshot{n.term, n.role, n.base, slices.Clone(n.log), log}
	if n.term < old.term {
		c.fail("le nœud %d recule du mandat %d au mandat %d", id, old.term, n.term)
	}

	// 1. Un chef au plus par mandat.
	if n.role == Leader {
		if other, ok := c.leaders[n.term]; ok && other != id {
			c.fail("les nœuds %d et %d sont chefs du même mandat %d", other, id, n.term)
		}
		c.leaders[n.term] = id
	}

	// 2. Un chef n'efface et ne change rien dans son journal : il ajoute à la fin.
	if n.role == Leader && old.role == Leader && n.term == old.term &&
		(len(log) < len(old.full) || !slices.Equal(log[:len(old.full)], old.full)) {
		c.fail("le chef %d a modifié son propre journal", id)
	}

	// 3. Journaux concordants : si deux journaux ont une entrée de même numéro et de même mandat, tout est
	// identique jusqu'à elle. On cherche donc la dernière entrée de même mandat, et on compare le début.
	for other := 1; other < len(c.nodes); other++ {
		o := c.full(c.nodes[other])
		for i := min(len(log), len(o)) - 1; i > 0; i-- {
			if log[i].Term == o[i].Term {
				if !slices.Equal(log[:i+1], o[:i+1]) {
					c.fail("les journaux de %d et %d diffèrent avant l'entrée %d", id, other, i)
				}
				break
			}
		}
	}

	// 4. Chef complet : un chef a toutes les entrées validées dans les mandats d'avant le sien. Un ancien
	// chef isolé, lui, ignore ce qui a été validé après lui : c'est permis.
	for l := 1; l < len(c.nodes); l++ {
		leader := c.nodes[l]
		if leader.role != Leader {
			continue
		}
		log := c.full(leader)
		for k, e := range c.committed[1:] {
			if e.by < leader.term && (k+1 >= len(log) || log[k+1] != e.Entry) {
				c.fail("il manque au chef %d (mandat %d) l'entrée %d, validée au mandat %d", l, leader.term, k+1, e.by)
			}
		}
	}

	// Pas une règle : on compte les fois où le piège de la figure 8 se présente, pour prouver que les
	// scénarios passent bien par là.
	if n.role == Leader {
		for i := n.commit + 1; i <= n.last() && n.at(i).Term < n.term; i++ {
			copies := 1
			for _, m := range n.match {
				if m >= i {
					copies++
				}
			}
			if n.majority(copies) {
				c.figure8++
				break
			}
		}
	}
}

// fail arrête le test. Le nom du sous-test donne la graine à rejouer.
func (c *cluster) fail(format string, args ...any) {
	c.t.Helper()
	c.t.Fatalf("tick %d : %s", c.now, fmt.Sprintf(format, args...))
}

// propose donne une commande unique au nœud id, et dit s'il l'a acceptée (il est, ou se croit, chef).
func (c *cluster) propose(id int, cmd string) bool {
	want := len(c.committed) - 1
	_, round, msgs, ok := c.nodes[id].Propose(cmd)
	if ok {
		c.reads = append(c.reads, read{id, c.nodes[id].Term(), round, want})
	}
	c.send(msgs)
	c.check(id)
	return ok
}

// tick avance d'une unité de temps : les pannes, puis les messages arrivés, puis l'horloge de chacun.
func (c *cluster) tick() {
	c.now++
	if !c.calm && c.rng.IntN(40) == 0 {
		down := c.stopped
		if c.rng.IntN(2) == 0 {
			down = c.cut
		}
		id := 1 + c.rng.IntN(len(c.nodes)-1)
		// Une fois sur deux, on vise un chef : c'est là que les pannes font le plus de dégâts.
		if l := slices.IndexFunc(c.before, func(s snapshot) bool { return s.role == Leader }); l > 0 && c.rng.IntN(2) == 0 {
			id = l
		}
		down[id] = c.now + c.rng.IntN(80)
		if c.rng.IntN(2) == 0 {
			c.restart(id)
		}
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
		if m.Kind == Snapshot {
			c.install(m)
		} else {
			c.send(c.nodes[m.To].Step(m))
		}
		c.check(m.To)
	}
	for id := 1; id < len(c.nodes); id++ {
		// De temps en temps, le fichier est réécrit : une photo, puis la suite du journal.
		if c.rng.IntN(60) == 0 {
			c.disks[id] = slices.Collect(c.nodes[id].Photo(c.state(c.applied[id])))
		}
		if c.stopped[id] <= c.now {
			c.send(c.nodes[id].Tick())
			c.check(id)
			if !c.calm && c.rng.IntN(8) == 0 {
				c.propose(id, fmt.Sprintf("tick %d, nœud %d", c.now, id))
			}
		}
	}
}

// install livre une photo : les données telles qu'elles étaient chez le chef à l'entrée m.Index.
func (c *cluster) install(m Message) {
	if m.LogTerm != c.committed[m.Index].Term {
		c.fail("photo de l'entrée %d avec le mandat %d, %d attendu", m.Index, m.LogTerm, c.committed[m.Index].Term)
	}
	ok, msgs := c.nodes[m.To].Install(m, c.state(m.Index))
	if ok {
		if m.Index < c.applied[m.To] {
			c.fail("une vieille photo ramène le nœud %d de %d à %d", m.To, c.applied[m.To], m.Index)
		}
		c.applied[m.To] = m.Index
		c.installed++
	}
	c.send(msgs)
}

// heal arrête toutes les pannes. Les messages déjà en route arrivent quand même.
func (c *cluster) heal() {
	c.calm = true
	clear(c.stopped)
	clear(c.cut)
	for _, n := range c.nodes[1:] {
		n.batch = MaxEntries
	}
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

// TestSurete : 5000 scénarios au hasard, à 3 ou 5 nœuds, les cinq règles vérifiées à chaque action. Quand les
// pannes s'arrêtent, le cluster doit repartir : un chef, une nouvelle commande validée, et tous les nœuds à
// jour (sinon, un cluster qui ne fait jamais rien passerait le test).
// À 3 nœuds, une seule voix en plus de la sienne suffit : les votes comptés en double ne se voient qu'à 5.
func TestSurete(t *testing.T) {
	var entries, figure8, served, installed atomic.Int64 // les scénarios tournent en parallèle, chacun avec son cluster
	t.Cleanup(func() {
		t.Logf("%d entrées validées pendant les pannes, %d lectures confirmées, %d photos installées, %d passages par le piège de la figure 8",
			entries.Load(), served.Load(), installed.Load(), figure8.Load())
	})
	for seed := range uint64(5000) {
		t.Run(fmt.Sprintf("graine=%d", seed), func(t *testing.T) {
			t.Parallel()
			c := newCluster(t, 3+2*int(seed%2), seed)
			c.run(400)
			entries.Add(int64(len(c.committed) - 1))
			served.Add(int64(c.served))
			c.heal()
			c.run(300)
			c.progress("après les pannes")
			installed.Add(int64(c.installed))
			figure8.Add(int64(c.figure8))
		})
	}
}

// progress vérifie qu'un cluster calme avance : une nouvelle commande est appliquée par tous.
func (c *cluster) progress(cmd string) {
	c.t.Helper()
	if !c.propose(c.leader(), cmd) {
		c.fail("le chef refuse une commande")
	}
	c.run(20)
	if last := c.committed[len(c.committed)-1]; last.Cmd != cmd {
		c.fail("la dernière commande validée est %q, pas %q", last.Cmd, cmd)
	}
	for id := 1; id < len(c.nodes); id++ {
		if c.applied[id] != len(c.committed)-1 {
			c.fail("le nœud %d a appliqué %d entrées sur %d", id, c.applied[id], len(c.committed)-1)
		}
	}
}

// noDisk : un disque parfait et sans mémoire, pour les tests qui ne redémarrent rien.
func noDisk(...[][]byte) error { return nil }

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
	// Isolé, il s'est retiré : personne ne lui répond. Sans ça, ses clients attendraient pour rien.
	if c.nodes[old].Role() == Leader || c.nodes[old].Leader() != 0 {
		t.Fatalf("l'ancien chef isolé ne s'est pas retiré : rôle %d, chef %d", c.nodes[old].Role(), c.nodes[old].Leader())
	}

	c.run(20)
	if l := c.leader(); l == old || c.nodes[l].Term() <= term {
		t.Fatalf("chef %d au mandat %d, l'ancien était %d au mandat %d", l, c.nodes[l].Term(), old, term)
	}
}

// TestAncienChefPrevenu : la réponse à un battement dépassé suffit à faire reculer un ancien chef.
func TestAncienChefPrevenu(t *testing.T) {
	old := &Node{id: 1, peers: []int{2, 3}, role: Leader, term: 1, votedFor: 1, log: make([]Entry, 1), save: noDisk}
	other := &Node{id: 2, peers: []int{1, 3}, term: 2, log: make([]Entry, 1), save: noDisk}

	replies := other.Step(Message{Kind: Append, From: 1, To: 2, Term: 1})
	if len(replies) != 1 {
		t.Fatalf("%d réponses à un battement dépassé, 1 attendue", len(replies))
	}
	old.Step(replies[0])
	if old.Role() != Follower || old.Term() != 2 {
		t.Fatalf("rôle %d, mandat %d : l'ancien chef aurait dû reculer au mandat 2", old.Role(), old.Term())
	}
}

// TestFigure8 rejoue le piège de l'article : l'entrée « ancienne » est sur la majorité, mais elle vient
// d'un ancien mandat. Le chef ne doit la valider qu'avec une entrée de son propre mandat.
func TestFigure8(t *testing.T) {
	n := New(1, []int{2, 3, 4, 5}, func() int { return 1 }, noDisk)
	n.replay(line("VOTE", "3", "0"), nil)
	n.replay(line("ENTRY", "1", "2", "ancienne"), nil)
	n.Tick() // candidat au mandat 4
	for _, p := range []int{2, 3} {
		n.Step(Message{Kind: VoteReply, From: p, To: 1, Term: 4, OK: true})
	}

	ack := func(index int) []Entry {
		for _, p := range []int{2, 3} {
			n.Step(Message{Kind: AppendReply, From: p, To: 1, Term: 4, Index: index, OK: true, Round: n.round})
		}
		return n.Committed()
	}
	if got := ack(1); len(got) != 0 {
		t.Fatalf("%v validée sur 3 nœuds, alors qu'un autre chef pourrait encore l'effacer", got)
	}
	if n.Confirmed() != 0 {
		t.Fatal("lecture confirmée par un chef qui ne sait pas encore ce qui est validé")
	}
	if got := ack(2); len(got) != 2 { // l'entrée 2 est l'entrée vide du mandat 4
		t.Fatalf("%v validées, les deux étaient attendues", got)
	}
}

// TestVieuxMessage : un Append en retard, plus court que ce que le nœud a déjà, ne doit rien effacer.
func TestVieuxMessage(t *testing.T) {
	n := New(2, []int{1, 3}, func() int { return 10 }, noDisk)
	a, b := Entry{1, "a"}, Entry{1, "b"}
	n.Step(Message{Kind: Append, From: 1, To: 2, Term: 1, Entries: []Entry{a, b}, Commit: 2})
	n.Step(Message{Kind: Append, From: 1, To: 2, Term: 1, Entries: []Entry{a}})
	if got := n.Committed(); !slices.Equal(got, []Entry{a, b}) {
		t.Fatalf("journal %v après un vieux message, [a b] attendu", got)
	}
}

// TestValideSeulementLeVerifie : le chef a validé 2 entrées, mais ce message n'en vérifie qu'une. La 2e du
// suiveur vient peut-être d'un ancien chef : il ne doit pas la valider. Ça arrive
// quand le journal est trop long pour un seul message, ce que les scénarios au hasard ne font pas.
func TestValideSeulementLeVerifie(t *testing.T) {
	a, wrong := Entry{1, "a"}, Entry{1, "fausse"}
	n := New(2, []int{1, 3}, func() int { return 10 }, noDisk)
	n.Step(Message{Kind: Append, From: 1, To: 2, Term: 1, Entries: []Entry{a, wrong}})
	n.Step(Message{Kind: Append, From: 3, To: 2, Term: 2, Entries: []Entry{a}, Commit: 2})
	if got := n.Committed(); !slices.Equal(got, []Entry{a}) {
		t.Fatalf("%v validées, seule %v est vérifiée", got, a)
	}
}

// TestMessageBorne : un gros retard part en plusieurs messages, chacun sous la limite, et finit par arriver.
func TestMessageBorne(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.heal()
	c.run(100)
	cmds := make([]string, 3*MaxEntries)
	leader := c.nodes[c.leader()]
	if _, _, msgs, _ := leader.Propose(cmds...); len(msgs[0].Entries) != MaxEntries {
		t.Fatalf("%d entrées dans un message, %d au plus", len(msgs[0].Entries), MaxEntries)
	}
	leader.Propose(strings.Repeat("x", maxBytes), "après") // le gros part seul, mais il part
	c.run(60)
	c.progress("rattrapé")
}

// TestMessagesFaux : ce qui arrive du réseau ne fait ni planter le nœud, ni voter un inconnu.
func TestMessagesFaux(t *testing.T) {
	n := New(1, []int{2, 3}, func() int { return 1 }, noDisk)
	n.Tick()
	n.Step(Message{Kind: VoteReply, From: 9, To: 1, Term: 1, OK: true}) // inconnu
	n.Step(Message{Kind: VoteReply, From: 2, To: 3, Term: 1, OK: true}) // pas pour nous
	if n.Role() == Leader {
		t.Fatal("élu par un inconnu")
	}
	n.Step(Message{Kind: VoteReply, From: 2, To: 1, Term: 1, OK: true})
	n.Step(Message{Kind: AppendReply, From: 2, To: 1, Term: 1, Index: 99, OK: true})
	n.Step(Message{Kind: Append, From: 2, To: 1, Term: 1, Index: -1})
	n.Step(Message{Kind: Append, From: 2, To: 1, Term: 1<<64 - 1})
	huge := Message{Kind: Snapshot, From: 2, To: 1, Term: 9, Index: 1<<63 - 1, LogTerm: 1}
	if ok, _ := n.Install(huge, func(func([][]byte) bool) {}); ok {
		t.Fatal("photo d'une entrée impossible installée")
	}
	n.Propose("x")
	if n.Role() != Leader || len(n.Committed()) != 0 {
		t.Fatal("un message faux a changé l'état du chef")
	}

	// Un chef qui contredit une entrée validée : le nœud s'arrête au lieu de diverger.
	n = New(2, []int{1, 3}, func() int { return 10 }, noDisk)
	n.Step(Message{Kind: Append, From: 1, To: 2, Term: 1, Entries: []Entry{{1, "a"}}, Commit: 1})
	if got := n.Step(Message{Kind: Append, From: 3, To: 2, Term: 2, Entries: []Entry{{2, "b"}}}); got != nil || n.Err() == nil {
		t.Fatalf("réponse %v, erreur %v", got, n.Err())
	}
}
