// Ce qu'un nœud garde sur le disque : son mandat, son vote et son journal (V2.2).
// Utilisé par : raft.go (persist, après chaque action) et l'appelant (Open, au démarrage).
//
// Le fichier est un journal au format RESP, écrit par le paquet aof : on ajoute à la fin, et une dernière
// ligne coupée par une panne est retirée au démarrage. Les sortes de lignes, avec une somme de contrôle à la
// fin de chacune :
//
//	VOTE  <mandat> <vote> <somme>             le mandat du nœud et pour qui il a voté (0 : personne)
//	ENTRY <numéro> <mandat> <commande> <somme> l'entrée de ce numéro ; elle efface les suivantes
//	SNAP  <somme>                             le début d'une photo des données (snapshot.go)
//	STATE <commande…> <somme>                 un morceau de la photo : SET ou PEXPIREAT
//	DONE  <numéro> <mandat> <nombre> <somme>  la photo est complète : elle remplace tout jusqu'à cette entrée
//
// Une photo sans son DONE ne compte pas : le nœud est tombé pendant qu'il l'écrivait. Le fichier est raccourci par
// la réécriture du paquet aof, qui met à sa place une photo suivie des entrées pas encore appliquées.
package raft

import (
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"

	"github.com/PiotrGc/kv-go/internal/aof"
	"github.com/PiotrGc/kv-go/internal/resp"
)

// Open crée le nœud id à partir du fichier path, ou un nœud neuf si le fichier n'existe pas. state est la photo des
// données à l'entrée Applied() : l'appelant la recharge avant tout. À la fin, il ferme le journal rendu. Chaque nœud a son propre fichier : le perdre, ou prendre celui d'un
// autre, c'est oublier ses votes.
func Open(path string, id int, peers []int, nextTimeout func() int) (n *Node, state [][][]byte, journal *aof.AOF, err error) {
	n = New(id, peers, nextTimeout, nil)
	var ph photo
	var bad error // la première ligne refusée ; Load ne sait pas s'arrêter avant la fin
	_, _, err = aof.Load(path, func(args [][]byte) {
		if bad == nil {
			bad = n.replay(args, &ph)
		}
	})
	if err = errors.Join(err, bad); err != nil {
		return nil, nil, nil, fmt.Errorf("état de Raft %s : %w", path, err)
	}

	journal, err = aof.Open(path, aof.Always)
	if err != nil {
		return nil, nil, nil, err
	}
	// Un fichier neuf n'est à l'abri que si son NOM l'est aussi : il est dans le dossier, qui a son fsync.
	dir, err := os.Open(filepath.Dir(path))
	if err == nil {
		err = errors.Join(dir.Sync(), dir.Close())
	}
	if err != nil {
		return nil, nil, nil, errors.Join(err, journal.Close())
	}
	n.save = journal.Append
	return n, ph.state, journal, nil
}

// persist met sur le disque ce que l'action vient de changer, puis rend les messages. Si l'écriture rate,
// elle ne rend rien et arrête le nœud : promettre un vote ou une copie qui n'est pas sur le disque peut
// donner deux chefs, ou perdre une écriture validée. Pour les autres, il est simplement en panne.
func (n *Node) persist(msgs []Message) []Message {
	if n.err != nil {
		return nil // l'action elle-même a échoué (voir accept) : ne rien écrire, ne rien promettre
	}
	var cmds [][][]byte
	// Le mandat d'abord : si une panne coupe l'écriture, le début seul reste cohérent.
	if n.term != n.savedTerm || n.votedFor != n.savedVote {
		cmds = append(cmds, voteLine(n.term, n.votedFor))
	}
	for i := n.savedLog + 1; i <= n.last(); i++ {
		// Propose refuse déjà ces commandes, mais une entrée peut aussi venir d'un autre nœud. S'arrêter ici
		// laisse un fichier lisible ; l'écrire empêcherait tout redémarrage.
		if len(n.at(i).Cmd) > resp.MaxBulk {
			n.err = fmt.Errorf("entrée %d trop grosse pour être relue : %d octets", i, len(n.at(i).Cmd))
			return nil
		}
		cmds = append(cmds, entryLine(i, n.at(i)))
	}
	if len(cmds) == 0 {
		return msgs // rien de neuf : un battement ne coûte pas d'accès au disque
	}
	if n.err = n.save(cmds...); n.err != nil {
		return nil
	}
	n.savedTerm, n.savedVote, n.savedLog = n.term, n.votedFor, n.last()
	return msgs
}

func voteLine(term uint64, vote int) [][]byte {
	return line("VOTE", strconv.FormatUint(term, 10), strconv.Itoa(vote))
}

func entryLine(i int, e Entry) [][]byte {
	return line("ENTRY", strconv.Itoa(i), strconv.FormatUint(e.Term, 10), e.Cmd)
}

// line prépare une ligne du fichier, avec sa somme de contrôle à la fin.
func line(args ...string) [][]byte {
	var l [][]byte
	for _, a := range args {
		l = append(l, []byte(a))
	}
	return append(l, sum(l))
}

// sum calcule la somme de contrôle d'une ligne. Sans elle, une coupure de courant pourrait laisser une
// entrée de la bonne longueur mais au contenu faux : même numéro et même mandat que chez le chef, donc
// jamais corrigée. On passe par le format RESP, qui sépare les arguments : « 1 23 » et « 12 3 » diffèrent.
func sum(args [][]byte) []byte {
	return strconv.AppendUint(nil, uint64(crc32.ChecksumIEEE(resp.AppendCommand(nil, args))), 16)
}

// replay relit une ligne du fichier. Une ligne qui n'a pas pu être écrite par persist est une erreur : mieux
// vaut ne pas démarrer que voter avec une mémoire fausse.
// ph retient la photo en cours de lecture, puis la dernière photo complète.
func (n *Node) replay(args [][]byte, ph *photo) error {
	end := len(args) - 1
	if end < 0 || string(sum(args[:end])) != string(args[end]) {
		return errors.New("ligne abîmée : mauvaise somme de contrôle")
	}
	switch kind := string(args[0]); {
	case kind == "VOTE" && end == 3:
		term, err1 := strconv.ParseUint(string(args[1]), 10, 64)
		vote, err2 := strconv.Atoi(string(args[2]))
		if err := errors.Join(err1, err2); err != nil {
			return err
		}
		if term < n.term {
			return fmt.Errorf("le mandat recule de %d à %d", n.term, term)
		}
		n.term, n.votedFor = term, vote
	case kind == "ENTRY" && end == 4:
		at, err1 := strconv.Atoi(string(args[1]))
		term, err2 := strconv.ParseUint(string(args[2]), 10, 64)
		if err := errors.Join(err1, err2); err != nil {
			return err
		}
		if at <= n.base || at > n.last()+1 {
			return fmt.Errorf("entrée %d après l'entrée %d", at, n.last())
		}
		n.log = append(n.log[:at-n.base], Entry{Term: term, Cmd: string(args[3])})
	case kind == "SNAP" && end == 1:
		ph.reading = nil // une photo commencée avant une panne est oubliée ici
	case kind == "STATE" && end > 1:
		ph.reading = append(ph.reading, args[1:end])
	case kind == "DONE" && end == 4:
		at, err1 := strconv.Atoi(string(args[1]))
		term, err2 := strconv.ParseUint(string(args[2]), 10, 64)
		count, err3 := strconv.Atoi(string(args[3]))
		if err := errors.Join(err1, err2, err3); err != nil {
			return err
		}
		if count != len(ph.reading) || at < n.base {
			return fmt.Errorf("photo incomplète : %d lignes sur %d", len(ph.reading), count)
		}
		n.rebase(at, term)
		ph.state, ph.reading = ph.reading, nil
	default:
		return fmt.Errorf("ligne inconnue : %q", kind)
	}
	n.savedTerm, n.savedVote, n.savedLog = n.term, n.votedFor, n.last()
	return nil
}
