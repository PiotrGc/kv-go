// Package raft : élire un seul chef parmi plusieurs kv-go (V2.0). La copie du journal viendra en V2.1.
// Utilisé par : ses tests seulement, pour l'instant. Rien n'est branché sur le serveur.
//
// Principe : le temps est découpé en mandats numérotés (term). Un nœud qui n'entend plus de chef ouvre
// un nouveau mandat et demande des votes. Chaque nœud ne vote qu'une fois par mandat, et il faut la
// majorité pour gagner. Deux majorités ont toujours un nœud en commun : il ne peut donc pas y avoir
// deux chefs dans le même mandat.
//
// Ce paquet n'a ni réseau, ni disque, ni horloge, ni hasard. L'appelant lui donne le temps (Tick), les
// messages reçus (Step) et les délais ; il récupère les messages à envoyer. Un test peut donc rejouer
// exactement le même scénario.
// Doc : https://raft.github.io/raft.pdf (figure 2 : toutes les règles)
package raft

// Role : ce qu'un nœud fait en ce moment.
type Role int

const (
	Follower  Role = iota // écoute le chef, et vote
	Candidate             // demande des votes pour devenir chef
	Leader                // élu pour ce mandat : envoie des battements pour garder sa place
)

// Kind : la sorte d'un message.
type Kind int

const (
	VoteRequest    Kind = iota // « votez pour moi »
	VoteReply                  // la réponse : oui ou non (Granted)
	Heartbeat                  // « je suis le chef » (battement de cœur)
	HeartbeatReply             // « ton mandat est dépassé » : envoyé seulement à un ancien chef
)

// Message : ce que deux nœuds s'envoient. Il peut arriver en retard, en double, ou jamais.
type Message struct {
	Kind     Kind
	From, To int
	Term     uint64 // mandat de l'expéditeur au moment de l'envoi
	Granted  bool   // VoteReply seulement : vrai si le vote est accordé
}

// HeartbeatTicks : un chef envoie un battement tous les 3 ticks. Les délais d'élection doivent être
// nettement plus longs, sinon un battement perdu suffit à lancer une élection.
const HeartbeatTicks = 3

// nobody : « je n'ai pas encore voté dans ce mandat ». Les numéros de nœud commencent donc à 1.
const nobody = 0

// Node : un nœud du cluster. Il n'a pas de verrou : un seul appelant à la fois.
type Node struct {
	id    int
	peers []int // les autres nœuds, sans soi-même

	// shortcut: ces deux champs vivent en mémoire. Dès la V2.2, ils devront être sur le disque avant
	// l'envoi des messages : un nœud qui redémarre en ayant oublié son vote pourrait voter deux fois.
	term     uint64 // le mandat le plus récent que ce nœud connaît : il ne recule jamais
	votedFor int    // pour qui il a voté dans ce mandat

	role  Role
	votes map[int]bool // candidat : qui a voté pour lui. Un ensemble, car une réponse peut arriver en double

	elapsed     int        // ticks depuis le dernier signe de vie du chef (ou le dernier battement envoyé)
	timeout     int        // nombre de ticks sans chef avant de lancer une élection
	nextTimeout func() int // donne le prochain délai, au hasard
}

// New crée un suiveur qui n'a encore rien vu. id et peers commencent à 1 ; il faut au moins 2 autres
// nœuds pour supporter une panne. nextTimeout doit rendre des délais différents d'un nœud à l'autre :
// avec le même, tous seraient candidats en même temps et se partageraient les votes sans fin.
func New(id int, peers []int, nextTimeout func() int) *Node {
	return &Node{id: id, peers: peers, nextTimeout: nextTimeout, timeout: nextTimeout()}
}

// Role rend le rôle actuel du nœud.
func (n *Node) Role() Role { return n.role }

// Term rend le mandat actuel du nœud.
func (n *Node) Term() uint64 { return n.term }

// Tick fait avancer le temps d'une unité et rend les messages à envoyer : les battements d'un chef, ou
// les demandes de vote d'un nœud qui n'entend plus de chef.
func (n *Node) Tick() []Message {
	n.elapsed++
	if n.role == Leader {
		if n.elapsed < HeartbeatTicks {
			return nil
		}
		n.elapsed = 0
		return n.broadcast(Heartbeat)
	}
	if n.elapsed < n.timeout {
		return nil
	}

	// Pas de chef depuis trop longtemps, ou élection sans gagnant : nouveau mandat, et on vote pour soi.
	n.follow(n.term + 1)
	n.role = Candidate
	n.votedFor = n.id
	n.votes = map[int]bool{n.id: true}
	n.resetTimer()
	return n.broadcast(VoteRequest)
}

// Step traite un message reçu et rend les messages à envoyer en réponse.
func (n *Node) Step(m Message) []Message {
	// La règle qui fait reculer tout le monde, même un chef : un mandat plus récent existe, on le suit.
	if m.Term > n.term {
		n.follow(m.Term)
	}
	stale := m.Term < n.term // message d'un mandat dépassé

	switch m.Kind {
	case VoteRequest:
		// Un seul vote par mandat. Redire oui au même candidat est permis : notre réponse a pu se perdre.
		// shortcut: en V2.1, refuser aussi un candidat dont le journal est en retard sur le nôtre.
		granted := !stale && (n.votedFor == nobody || n.votedFor == m.From)
		if granted {
			n.votedFor = m.From
			n.resetTimer() // on laisse au candidat le temps de gagner
		}
		return []Message{{Kind: VoteReply, From: n.id, To: m.From, Term: n.term, Granted: granted}}

	case VoteReply:
		// Une réponse en retard d'une ancienne élection ne compte pas pour celle-ci.
		if stale || n.role != Candidate || !m.Granted {
			return nil
		}
		n.votes[m.From] = true
		if len(n.votes) <= (len(n.peers)+1)/2 {
			return nil // pas encore plus de la moitié du cluster, nœuds coupés compris
		}
		n.role = Leader
		n.elapsed = 0
		return n.broadcast(Heartbeat) // tout de suite, pour arrêter les autres candidats

	case Heartbeat:
		if stale {
			// Un ancien chef qui revient : notre mandat, plus récent, va le faire reculer.
			return []Message{{Kind: HeartbeatReply, From: n.id, To: m.From, Term: n.term}}
		}
		n.role = Follower // un candidat du même mandat a perdu : ce chef a été élu
		n.resetTimer()
	}
	// HeartbeatReply : rien de plus à faire, son mandat a été lu au début.
	return nil
}

// follow passe au mandat term, plus récent, comme suiveur qui n'a pas encore voté.
// Le délai n'est pas remis à zéro : seuls un chef ou un vote accordé le font. Sinon, un nœud qui
// demande sans cesse des votes empêcherait les autres de se présenter.
func (n *Node) follow(term uint64) {
	n.term = term
	n.role = Follower
	n.votedFor = nobody
}

// resetTimer repart de zéro avec un nouveau délai.
func (n *Node) resetTimer() {
	n.elapsed = 0
	n.timeout = n.nextTimeout()
}

// broadcast prépare le même message pour tous les autres nœuds.
func (n *Node) broadcast(k Kind) []Message {
	msgs := make([]Message, 0, len(n.peers))
	for _, p := range n.peers {
		msgs = append(msgs, Message{Kind: k, From: n.id, To: p, Term: n.term})
	}
	return msgs
}
