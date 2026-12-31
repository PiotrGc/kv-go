// Package raft : élire un seul chef parmi plusieurs kv-go (V2.0), et copier son journal sur les autres
// nœuds (V2.1), en gardant sur le disque ce qu'il ne doit jamais oublier (V2.2, disk.go).
// Utilisé par : ses tests seulement, pour l'instant. Rien n'est branché sur le serveur.
//
// Principe : le temps est découpé en mandats numérotés (term). Un nœud qui n'entend plus de chef ouvre
// un nouveau mandat et demande des votes. Chaque nœud ne vote qu'une fois par mandat, et il faut la
// majorité pour gagner. Deux majorités ont toujours un nœud en commun : il ne peut donc pas y avoir
// deux chefs dans le même mandat.
//
// Le chef ajoute chaque commande à son journal et l'envoie aux autres. Quand la majorité a une entrée,
// elle est validée (committed) : elle ne disparaîtra plus, et chaque nœud peut l'appliquer. Tout nœud
// applique donc les mêmes commandes dans le même ordre.
//
// Un nœud n'a ni réseau, ni horloge, ni hasard, et ne connaît du disque qu'une fonction save. L'appelant lui
// donne le temps (Tick), les messages reçus (Step) et les délais ; il récupère les messages à envoyer. Un
// test peut donc rejouer exactement le même scénario, pannes de disque comprises.
// Doc : https://raft.github.io/raft.pdf (figure 2 : toutes les règles)
package raft

import (
	"errors"
	"slices"

	"github.com/PiotrGc/kv-go/internal/resp"
)

// Role : ce qu'un nœud fait en ce moment.
type Role int

const (
	Follower  Role = iota // écoute le chef, et vote
	Candidate             // demande des votes pour devenir chef
	Leader                // élu pour ce mandat : copie son journal sur les autres
)

// Kind : la sorte d'un message.
type Kind int

const (
	VoteRequest Kind = iota // « votez pour moi »
	VoteReply               // la réponse : oui ou non (OK)
	Append                  // « je suis le chef, voici la suite du journal » ; sans entrée, un simple battement
	AppendReply             // « copié », ou « il me manque ce qui précède », ou « ton mandat est dépassé »
	Snapshot                // « tu es trop en retard, voici toutes mes données jusqu'à Index » (snapshot.go)
)

// Entry : une ligne du journal. Cmd est une string et pas un []byte : elle ne peut pas être modifiée,
// donc plusieurs nœuds et messages peuvent la partager sans risque.
type Entry struct {
	Term uint64 // mandat du chef qui l'a créée
	Cmd  string
}

// Message : ce que deux nœuds s'envoient. Il peut arriver en retard, en double, ou jamais.
type Message struct {
	Kind     Kind
	From, To int
	Term     uint64 // mandat de l'expéditeur au moment de l'envoi

	// Index désigne une entrée du journal :
	//   - VoteRequest : la dernière du candidat ;
	//   - Append : celle qui précède Entries ;
	//   - AppendReply : si OK, la dernière dont on est sûr qu'elle est comme chez le chef ; sinon, la
	//     dernière qu'il vaut la peine d'essayer.
	Index   int
	LogTerm uint64  // VoteRequest, Append et Snapshot : le mandat de l'entrée Index
	Entries []Entry // Append : les entrées à copier
	Commit  int     // Append : jusqu'où le chef a validé
	OK      bool    // réponses : vote accordé, ou entrées copiées
	Round   uint64  // Append : le tour de confirmation du chef ; AppendReply le renvoie tel quel (voir Confirmed)
}

// HeartbeatTicks : un chef envoie un battement tous les 3 ticks. Les délais d'élection doivent être
// nettement plus longs, sinon un battement perdu suffit à lancer une élection.
const HeartbeatTicks = 3

// Un Append est limité en nombre d'entrées et en octets (il s'arrête après l'entrée qui dépasse) : encodé, il
// doit passer sous les limites du parser RESP (1024 arguments, 16 Mio). La suite part au message suivant.
const (
	MaxEntries = 500
	maxBytes   = 4 << 20
)

// nobody : « je n'ai pas encore voté dans ce mandat ». Les numéros de nœud commencent donc à 1.
const nobody = 0

// Node : un nœud du cluster. Il n'a pas de verrou : un seul appelant à la fois.
type Node struct {
	id    int
	peers []int // les autres nœuds, sans soi-même

	// term, votedFor et log sont sur le disque avant l'envoi de tout message qui en dépend (voir persist) :
	// un nœud qui redémarre en ayant oublié son vote pourrait voter deux fois.
	term     uint64 // le mandat le plus récent que ce nœud connaît : il ne recule jamais
	votedFor int    // pour qui il a voté dans ce mandat

	// Le journal depuis l'entrée base+1. Les précédentes sont déjà dans les données, et oubliées (V2.4) : log[0] ne
	// garde que le mandat de l'entrée base. Au début, base = 0, et les vraies entrées commencent à 1, comme dans
	// l'article. Toujours passer par at et last : un numéro d'entrée n'est pas un indice de log.
	log  []Entry
	base int
	keep int  // octets d'entrées déjà appliquées à garder en mémoire, pour les nœuds un peu en retard
	kept int  // octets gardés en ce moment
	hold bool // un envoi de photo est en cours (voir Hold)

	// Ce qui est déjà sur le disque, pour n'écrire que la différence.
	save      func(cmds ...[][]byte) error // écrit et attend le disque : aof.Append avec la politique Always
	savedTerm uint64
	savedVote int
	savedLog  int   // les entrées 1 à savedLog du journal
	err       error // une écriture a raté : le nœud est arrêté, définitivement

	commit  int // toutes les entrées jusqu'ici sont validées
	applied int // toutes les entrées jusqu'ici ont été rendues par Committed

	// Chef seulement, remis à zéro à chaque élection.
	next  map[int]int    // la prochaine entrée à envoyer à ce nœud (un pari, corrigé par ses réponses)
	match map[int]int    // la dernière entrée copiée chez ce nœud (une certitude)
	acked map[int]uint64 // le dernier tour auquel ce nœud a répondu (voir Confirmed)
	heard map[int]bool   // qui a répondu depuis le dernier contrôle (voir tick)
	since int            // ticks depuis ce contrôle

	batch  int    // entrées par message : MaxEntries, moins dans les tests pour passer par plus de cas
	round  uint64 // le dernier tour de confirmation lancé
	leader int    // le chef de ce mandat, s'il est connu (sinon nobody)

	role  Role
	votes map[int]bool // candidat : qui a voté pour lui. Un ensemble, car une réponse peut arriver en double

	elapsed     int        // ticks depuis le dernier signe de vie du chef (ou le dernier battement envoyé)
	timeout     int        // nombre de ticks sans chef avant de lancer une élection
	nextTimeout func() int // donne le prochain délai, au hasard
}

// New crée un suiveur qui n'a encore rien vu. id et peers commencent à 1 ; il faut au moins 2 autres
// nœuds pour supporter une panne. nextTimeout doit rendre des délais différents d'un nœud à l'autre :
// avec le même, tous seraient candidats en même temps et se partageraient les votes sans fin.
// save doit écrire toutes les commandes, dans l'ordre, et ne rendre nil que si elles sont sur le disque.
// Pour un vrai fichier, et pour retrouver l'état d'avant un redémarrage : Open.
func New(id int, peers []int, nextTimeout func() int, save func(cmds ...[][]byte) error) *Node {
	return &Node{id: id, peers: peers, save: save, log: make([]Entry, 1), keep: keepBytes, batch: MaxEntries, nextTimeout: nextTimeout, timeout: nextTimeout()}
}

// Role rend le rôle actuel du nœud.
func (n *Node) Role() Role { return n.role }

// Term rend le mandat actuel du nœud.
func (n *Node) Term() uint64 { return n.term }

// Leader rend le numéro du chef de ce mandat, ou 0 si ce nœud ne le connaît pas.
func (n *Node) Leader() int { return n.leader }

// Err rend l'erreur de disque qui a arrêté le nœud, ou nil. Un nœud arrêté ne répond plus à rien : ce qu'il a
// en mémoire n'est peut-être pas sur le disque. Il faut le recréer à partir du fichier.
func (n *Node) Err() error { return n.err }

// Last rend le numéro de la dernière entrée du journal, appliquée ou non.
func (n *Node) Last() int { return n.last() }

// last rend le numéro de la dernière entrée du journal, 0 s'il est vide.
func (n *Node) last() int { return n.base + len(n.log) - 1 }

// at rend l'entrée i, entre base (dont seul le mandat est connu) et last.
func (n *Node) at(i int) Entry { return n.log[i-n.base] }

// Propose ajoute des commandes au journal et rend les messages qui les copient aux autres. La première aura
// le numéro first, et round est le tour de confirmation lancé par ces messages : sans commande, Propose sert
// donc à préparer une lecture (voir Confirmed). Plusieurs commandes d'un coup ne coûtent qu'un fsync.
//
// ok est faux si ce nœud n'est pas chef, ou si une commande dépasse resp.MaxBulk : elle serait écrite sur le
// disque, mais refusée à la relecture, et le nœud ne redémarrerait plus. ok ne veut PAS dire que les commandes
// sont validées : si ce chef est remplacé avant, elles peuvent disparaître. Elles ne sont sûres que quand
// Committed les rend.
func (n *Node) Propose(cmds ...string) (first int, round uint64, msgs []Message, ok bool) {
	tooBig := func(cmd string) bool { return len(cmd) > resp.MaxBulk }
	if n.role != Leader || n.err != nil || slices.ContainsFunc(cmds, tooBig) {
		return 0, 0, nil, false
	}
	first = n.last() + 1
	for _, cmd := range cmds {
		n.log = append(n.log, Entry{Term: n.term, Cmd: cmd})
	}
	n.round++
	msgs = n.persist(n.replicate())
	return first, n.round, msgs, n.err == nil
}

// Confirmed rend le dernier tour auquel la majorité a répondu, ou 0. Une lecture demandée au tour r est sûre dès
// que Confirmed() >= r et que tout ce que Committed a rendu est appliqué. Sans cette attente, un ancien chef
// isolé donnerait une vieille valeur : il ne sait pas qu'un autre a été élu. Si la majorité lui répond APRÈS la
// demande, c'est qu'aucun autre chef n'avait encore été élu à ce moment-là.
//
// Il faut aussi avoir validé une entrée de son mandat : avant, un nouveau chef a bien toutes les entrées
// validées, mais il ne sait pas encore lesquelles le sont.
func (n *Node) Confirmed() uint64 {
	if n.role != Leader || n.at(n.commit).Term != n.term {
		return 0
	}
	rounds := []uint64{n.round} // soi-même
	for _, p := range n.peers {
		rounds = append(rounds, n.acked[p])
	}
	slices.Sort(rounds)
	return rounds[(len(rounds)-1)/2] // la majorité est à ce tour, ou plus loin
}

// Committed rend les entrées validées depuis le dernier appel, dans l'ordre : à appliquer aux données.
func (n *Node) Committed() []Entry {
	entries := n.log[n.applied+1-n.base : n.commit+1-n.base]
	n.applied = n.commit
	n.trim(entries)
	return entries
}

// Tick fait avancer le temps d'une unité et rend les messages à envoyer : les battements d'un chef, ou
// les demandes de vote d'un nœud qui n'entend plus de chef.
func (n *Node) Tick() []Message {
	if n.err != nil {
		return nil
	}
	return n.persist(n.tick())
}

// Step traite un message reçu et rend les messages à envoyer en réponse.
func (n *Node) Step(m Message) []Message {
	// Le message vient du réseau : rien de ce qu'il contient n'est sûr. Un inconnu ne vote pas, et un numéro
	// négatif ferait planter le nœud.
	if n.err != nil || !n.valid(m) {
		return nil
	}
	return n.persist(n.step(m))
}

// valid dit si un message reçu est possible. Un numéro négatif ferait planter le nœud. Un numéro énorme ferait le
// tour de l'entier à l'entrée suivante et, une fois sur le disque, empêcherait tout redémarrage : >>62 vaut 0
// seulement entre 0 et 4 milliards de milliards.
func (n *Node) valid(m Message) bool {
	return m.To == n.id && slices.Contains(n.peers, m.From) &&
		m.Index>>62 == 0 && m.Commit>>62 == 0 && m.Term>>62 == 0 && m.LogTerm <= m.Term
}

// tick fait le travail de Tick, en mémoire seulement.
func (n *Node) tick() []Message {
	n.elapsed++
	if n.role == Leader {
		// Un chef que la majorité n'entend plus se retire : il ne peut plus rien valider, et les clients doivent
		// chercher ailleurs au lieu d'attendre. Ce n'est pas une règle de sûreté, Confirmed s'en charge.
		if n.since++; n.since >= n.timeout {
			if !n.majority(len(n.heard) + 1) {
				n.role, n.leader = Follower, nobody
				n.resetTimer()
				return nil
			}
			n.since = 0
			clear(n.heard)
		}
		if n.elapsed < HeartbeatTicks {
			return nil
		}
		n.elapsed = 0
		return n.replicate() // renvoie aussi ce qui s'est perdu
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
	var msgs []Message
	for _, p := range n.peers {
		msgs = append(msgs, Message{Kind: VoteRequest, From: n.id, To: p, Term: n.term,
			Index: n.last(), LogTerm: n.at(n.last()).Term})
	}
	return msgs
}

// step fait le travail de Step, en mémoire seulement.
func (n *Node) step(m Message) []Message {
	// La règle qui fait reculer tout le monde, même un chef : un mandat plus récent existe, on le suit.
	if m.Term > n.term {
		n.follow(m.Term)
	}
	stale := m.Term < n.term // message d'un mandat dépassé

	switch m.Kind {
	case VoteRequest:
		// Un seul vote par mandat. Redire oui au même candidat est permis : notre réponse a pu se perdre.
		granted := !stale && (n.votedFor == nobody || n.votedFor == m.From) && n.upToDate(m)
		if granted {
			n.votedFor = m.From
			n.resetTimer() // on laisse au candidat le temps de gagner
		}
		return []Message{{Kind: VoteReply, From: n.id, To: m.From, Term: n.term, OK: granted}}

	case VoteReply:
		// Une réponse en retard d'une ancienne élection ne compte pas pour celle-ci.
		if stale || n.role != Candidate || !m.OK {
			return nil
		}
		n.votes[m.From] = true
		if !n.majority(len(n.votes)) {
			return nil
		}
		n.role = Leader
		n.elapsed = 0
		n.leader = n.id
		n.next, n.match, n.acked = map[int]int{}, map[int]int{}, map[int]uint64{}
		n.heard, n.since = map[int]bool{}, 0
		for _, p := range n.peers {
			n.next[p] = n.last() + 1 // on parie que tous ont déjà tout ; sinon, leurs refus feront reculer
		}
		// Une entrée vide, pour valider tout de suite les entrées des anciens mandats (voir advance).
		n.log = append(n.log, Entry{Term: n.term})
		return n.replicate() // sans attendre, pour arrêter les autres candidats

	case Append:
		reply := Message{Kind: AppendReply, From: n.id, To: m.From, Term: n.term, Round: m.Round}
		if stale {
			return []Message{reply} // un ancien chef qui revient : notre mandat, plus récent, le fera reculer
		}
		n.role = Follower // un candidat du même mandat a perdu : ce chef a été élu
		n.leader = m.From
		n.resetTimer()
		reply.Index, reply.OK = n.accept(m)
		return []Message{reply}

	case AppendReply:
		if stale || n.role != Leader || m.Index > n.last() {
			return nil // la dernière condition est impossible sans un message faux, et ferait planter appendTo
		}
		// Même un refus compte : il prouve que ce nœud n'a pas suivi un chef plus récent.
		n.heard[m.From] = true
		n.acked[m.From] = max(n.acked[m.From], m.Round)
		if !m.OK {
			// Son journal diffère du nôtre avant cette entrée : on réessaie plus tôt, sans jamais revenir
			// sous match (le refus est peut-être un vieux message).
			n.next[m.From] = max(n.match[m.From]+1, min(n.next[m.From], m.Index+1))
			if n.next[m.From] <= n.base {
				// Ce qu'il lui faut est oublié : il recevra les données elles-mêmes, telles qu'elles sont ici.
				return []Message{{Kind: Snapshot, From: n.id, To: m.From, Term: n.term,
					Index: n.applied, LogTerm: n.at(n.applied).Term}}
			}
			return []Message{n.appendTo(m.From)}
		}
		n.match[m.From] = max(n.match[m.From], m.Index) // une réponse en retard ne fait pas reculer
		n.next[m.From] = n.match[m.From] + 1
		n.advance()
	}
	return nil
}

// upToDate dit si le journal du candidat est au moins aussi à jour que le nôtre : une dernière entrée
// d'un mandat plus récent ou, à mandat égal, un journal au moins aussi long. Une entrée validée est chez
// la majorité, et il faut une majorité de voix : un candidat à qui il en manque une est donc refusé.
func (n *Node) upToDate(m Message) bool {
	mine := n.at(n.last()).Term
	return m.LogTerm > mine || m.LogTerm == mine && m.Index >= n.last()
}

// accept copie les entrées du chef dans le journal. Rend l'index et l'accord à mettre dans la réponse.
func (n *Node) accept(m Message) (index int, ok bool) {
	// L'entrée d'avant doit être la même que chez le chef. Si oui, tout ce qui la précède l'est aussi :
	// la même vérification a été faite à chaque copie.
	// shortcut: on recule d'une entrée par aller-retour, à améliorer si les nœuds divergent de beaucoup.
	if m.Index > n.last() {
		return n.last(), false
	}
	if m.Index < n.base {
		// Le début du message est déjà dans nos données, donc validé : le chef a forcément les mêmes entrées.
		known := min(n.base-m.Index, len(m.Entries))
		m.Index, m.Entries = m.Index+known, m.Entries[known:]
		if m.Index < n.base {
			return m.Index, true
		}
		m.LogTerm = n.at(n.base).Term
	}
	if n.at(m.Index).Term != m.LogTerm {
		return m.Index - 1, false
	}
	for i, e := range m.Entries {
		at := m.Index + 1 + i
		if at <= n.last() && n.at(at).Term == e.Term {
			continue // déjà là. Ne surtout pas couper ici : un vieux message effacerait la suite
		}
		if at <= n.commit {
			// Raft l'interdit. Mieux vaut un nœud arrêté que des données différentes sans que personne le voie.
			n.err = errors.New("le chef contredit une entrée déjà validée")
			return 0, false
		}
		// Conflit, ou fin du journal : le chef a raison. Le « :at » du milieu force append à copier dans un
		// nouveau tableau : l'ancien est peut-être encore dans des messages en route.
		n.log = append(n.log[:at-n.base:at-n.base], m.Entries[i:]...)
		n.savedLog = min(n.savedLog, at-1) // à partir d'ici, le disque a l'ancienne version
		break
	}
	// Seul ce qui vient d'être comparé au chef peut être validé : la suite de notre journal est peut-être fausse.
	index = m.Index + len(m.Entries)
	n.commit = max(n.commit, min(m.Commit, index))
	return index, true
}

// advance valide, chez le chef, la dernière entrée copiée sur la majorité, et tout ce qui la précède.
//
// Piège (figure 8 de l'article) : une entrée d'un ANCIEN mandat ne se valide jamais en comptant ses
// copies. Même présente sur la majorité, un autre nœud pourrait encore être élu et l'effacer. On attend
// donc qu'une entrée de notre mandat soit copiée : elle valide alors les anciennes avec elle.
// C'est pour ça qu'un nouveau chef commence par une entrée vide.
func (n *Node) advance() {
	for i := n.last(); i > n.commit && n.at(i).Term == n.term; i-- {
		copies := 1 // la nôtre
		for _, p := range n.peers {
			if n.match[p] >= i {
				copies++
			}
		}
		if n.majority(copies) {
			n.commit = i
			return
		}
	}
}

// majority dit si count fait plus de la moitié du cluster, nœuds coupés compris.
func (n *Node) majority(count int) bool { return count > (len(n.peers)+1)/2 }

// follow passe au mandat term, plus récent, comme suiveur qui n'a pas encore voté.
// Le délai n'est pas remis à zéro : seuls un chef ou un vote accordé le font. Sinon, un nœud qui
// demande sans cesse des votes empêcherait les autres de se présenter.
func (n *Node) follow(term uint64) {
	n.term = term
	n.role = Follower
	n.votedFor = nobody
	n.leader = nobody
}

// resetTimer repart de zéro avec un nouveau délai.
func (n *Node) resetTimer() {
	n.elapsed = 0
	n.timeout = n.nextTimeout()
}

// replicate prépare, pour chaque autre nœud, la suite du journal qui lui manque.
func (n *Node) replicate() []Message {
	var msgs []Message
	for _, p := range n.peers {
		msgs = append(msgs, n.appendTo(p))
	}
	return msgs
}

// appendTo prépare le message qui envoie au nœud p la suite du journal à partir de next.
// shortcut: tant qu'il n'a pas répondu, la même suite repart à chaque fois ; et un nœud très en retard rattrape
// MaxEntries entrées par message, donc environ 3 000 par seconde au repos. À améliorer si ça se voit.
func (n *Node) appendTo(p int) Message {
	prev := n.next[p] - 1
	end, size := prev+1, 0
	if prev < n.base { // il lui manque des entrées oubliées : un simple battement, son refus demandera une photo
		prev, end = n.base, n.base+1
		size = maxBytes
	}
	for end <= n.last() && end-prev <= n.batch && size < maxBytes {
		size += len(n.at(end).Cmd)
		end++
	}
	return Message{Kind: Append, From: n.id, To: p, Term: n.term, Index: prev, LogTerm: n.at(prev).Term,
		Entries: n.log[prev+1-n.base : end-n.base], Commit: n.commit, Round: n.round}
}
