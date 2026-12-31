// Raccourcir le journal (V2.4) : une photo des données remplace toutes les entrées qui les ont construites.
// Utilisé par : raft.go (trim), internal/server (Photo pour le disque, Install pour un nœud trop en retard).
//
// Trois raccourcissements indépendants :
//   - en mémoire (trim), on oublie les entrées appliquées, sauf les dernières ;
//   - sur le disque (Photo), le fichier est réécrit quand il a trop grossi ;
//   - un nœud à qui il manque des entrées oubliées reçoit une photo de tout (message Snapshot, puis Install).
//
// Seul ce qui est appliqué, donc validé, est remplacé : aucune photo ne contient une entrée qui pourrait encore
// disparaître. Doc : https://raft.github.io/raft.pdf (partie 7)
package raft

import (
	"iter"
	"slices"
	"strconv"
)

const (
	keepBytes = 16 << 20 // au-delà, la moitié la plus ancienne des entrées appliquées est oubliée
	entryCost = 40       // ce que coûte une entrée en plus de sa commande : le mandat, la string et l'arrondi de Go
	// Install écrit la photo par paquets : tout d'un coup demanderait un tampon aussi grand que les données.
	installBytes = 4 << 20
)

// photo : ce que replay retient des lignes SNAP, STATE et DONE.
type photo struct {
	reading [][][]byte // la photo en cours de lecture
	state   [][][]byte // la dernière complète
}

// Applied rend le numéro de la dernière entrée appliquée.
func (n *Node) Applied() int { return n.applied }

// Hold(true) garde huit fois plus d'entrées en mémoire pendant qu'une photo part vers un autre nœud. Sinon, sous
// beaucoup d'écritures, la suite de la photo serait déjà oubliée à son arrivée, et il en faudrait une autre, sans fin.
func (n *Node) Hold(on bool) { n.hold = on }

// trim oublie les plus vieilles entrées appliquées quand il y en a trop. fresh vient d'être appliqué. La copie dans un
// nouveau tableau est nécessaire : garder l'ancien garderait aussi toutes ses commandes en mémoire.
func (n *Node) trim(fresh []Entry) {
	for _, e := range fresh {
		n.kept += entryCost + len(e.Cmd)
	}
	limit := n.keep
	if n.hold {
		limit *= 8
	}
	if n.kept <= limit {
		return
	}
	k := 0
	for n.kept > limit/2 { // kept ne compte que l'appliqué : la boucle ne va jamais plus loin
		k++
		n.kept -= entryCost + len(n.log[k].Cmd)
	}
	n.log = slices.Clone(n.log[k:])
	n.log[0].Cmd = ""
	n.base += k
}

// rebase remplace le début du journal par une photo prise à l'entrée index, du mandat term. Si le journal a bien cette
// entrée, ce qui la suit est gardé : des entrées que ce nœud a peut-être déjà promises au chef. Sinon, il est faux ou
// trop court, et tout est oublié.
func (n *Node) rebase(index int, term uint64) {
	if index <= n.last() && n.at(index).Term == term {
		n.log = slices.Clone(n.log[index-n.base:])
		n.log[0].Cmd = ""
	} else {
		n.log = []Entry{{Term: term}}
	}
	n.base, n.applied, n.commit, n.kept = index, index, max(n.commit, index), 0
	n.savedLog = n.last()
}

// Photo rend les lignes d'un fichier neuf : les données state, prises juste après la dernière entrée appliquée, puis le
// vote et la suite du journal. Tout est capturé à l'appel : le nœud peut continuer pendant que l'appelant les écrit.
func (n *Node) Photo(state iter.Seq[[][]byte]) iter.Seq[[][]byte] {
	index, term, vote := n.applied, n.term, n.votedFor
	logTerm, rest := n.at(index).Term, slices.Clone(n.log[index-n.base+1:])
	return func(yield func([][]byte) bool) {
		for l := range snapLines(index, logTerm, state) {
			if !yield(l) {
				return
			}
		}
		if !yield(voteLine(term, vote)) {
			return
		}
		for i, e := range rest {
			if !yield(entryLine(index+1+i, e)) {
				return
			}
		}
	}
}

// snapLines rend les lignes SNAP, STATE… et DONE d'une photo.
func snapLines(index int, term uint64, state iter.Seq[[][]byte]) iter.Seq[[][]byte] {
	return func(yield func([][]byte) bool) {
		if !yield(line("SNAP")) {
			return
		}
		count := 0
		for cmd := range state {
			l := append([][]byte{[]byte("STATE")}, cmd...)
			if !yield(append(l, sum(l))) {
				return
			}
			count++
		}
		yield(line("DONE", strconv.Itoa(index), strconv.FormatUint(term, 10), strconv.Itoa(count)))
	}
}

// Install reçoit la photo state d'un chef (message m, de sorte Snapshot). Si installed est vrai, elle est sur le
// disque : l'appelant doit remplacer ses données par elle AVANT toute autre action du nœud. Sinon, la photo était
// inutile ou d'un ancien chef, et rien ne change.
func (n *Node) Install(m Message, state iter.Seq[[][]byte]) (installed bool, msgs []Message) {
	if n.err != nil || !n.valid(m) {
		return false, nil
	}
	if m.Term > n.term {
		n.follow(m.Term)
	}
	reply := Message{Kind: AppendReply, From: n.id, To: m.From, Term: n.term}
	if m.Term < n.term {
		return false, n.persist([]Message{reply})
	}
	n.role, n.leader = Follower, m.From
	n.resetTimer()
	reply.OK = true
	if m.Index <= n.commit {
		reply.Index = n.commit // validé, donc pareil chez ce chef
		return false, n.persist([]Message{reply})
	}

	// Le mandat d'abord, puis la photo à la suite du fichier. Une panne avant la ligne DONE la fait oublier.
	n.persist(nil)
	var cmds [][][]byte
	size := 0
	flush := func() {
		if n.err == nil && len(cmds) > 0 {
			n.err = n.save(cmds...)
		}
		cmds, size = nil, 0
	}
	for l := range snapLines(m.Index, m.LogTerm, state) {
		cmds = append(cmds, l)
		for _, a := range l {
			size += len(a)
		}
		if size >= installBytes {
			flush()
		}
	}
	if flush(); n.err != nil {
		return false, nil
	}
	n.rebase(m.Index, m.LogTerm)
	reply.Index = m.Index
	return true, []Message{reply}
}
