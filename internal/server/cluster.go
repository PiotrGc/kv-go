// Le mode cluster (V2.3) : plusieurs kv-go gardent les mêmes données grâce à Raft (internal/raft).
// Utilisé par : server.go (handleConn) quand Server.Cluster est réglé, et cmd/kv-go (option -cluster-nodes).
// Le réseau entre les nœuds est dans peers.go.
//
// Sans cluster, une commande est exécutée tout de suite, et son résultat va dans le journal AOF. Ici, c'est
// l'inverse : la commande d'écriture va d'abord dans le journal de Raft, et chaque nœud l'exécute quand elle
// est validée par la majorité. Le client ne reçoit sa réponse qu'à ce moment-là.
//
// Pour que tous les nœuds arrivent au même résultat, exécuter une entrée ne doit dépendre que du journal :
//   - l'heure est celle du chef, écrite dans l'entrée : sinon une clé pourrait expirer sur un nœud, et pas sur
//     un autre qui exécute la même commande un peu plus tard ;
//   - la limite de mémoire est aussi celle du chef, pour la même raison ;
//   - l'éviction LRU est interdite : elle choisit au hasard, et selon les lectures faites sur chaque nœud.
//
// Une seule goroutine (run) touche au nœud Raft et exécute les commandes, l'une après l'autre, comme Redis. Les
// goroutines des clients lui donnent leur commande et attendent la réponse.
package server

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"log"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/PiotrGc/kv-go/internal/raft"
	"github.com/PiotrGc/kv-go/internal/resp"
	"github.com/PiotrGc/kv-go/internal/store"
)

const (
	// clusterTick : l'unité de temps de Raft. Un battement part toutes les 150 ms (raft.HeartbeatTicks), et une
	// élection commence après 500 à 1000 ms sans chef (ElectionTimeout) : bien plus qu'un fsync lent.
	clusterTick = 50 * time.Millisecond
	// clusterWait : au-delà, le client reçoit une erreur. Moins que le délai d'arrêt de cmd/kv-go (5 s).
	clusterWait = 3 * time.Second
	// purgeTicks : toutes les secondes, le chef fait effacer les clés expirées que personne ne relit.
	purgeTicks = 20
	purge      = "PURGE" // le nom interne de cette entrée : absent de la table, donc impossible pour un client
)

// ElectionTimeout rend un délai d'élection au hasard, en ticks. À donner à raft.Open.
func ElectionTimeout() int { return 10 + rnd(10) }

// Cluster relie un nœud Raft aux données et aux autres nœuds.
type Cluster struct {
	id       int
	addrs    []string // l'adresse de chaque nœud, le n° 1 en premier : elle sert aux clients et aux autres nœuds
	password string
	db       *store.Store
	limit    int64 // le -maxmemory de CE nœud : il sert quand ce nœud est chef

	in       chan raft.Message         // reçus des autres nœuds
	out      map[int]chan raft.Message // à envoyer, un channel par nœud
	requests chan *request             // des clients
	stop     chan struct{}             // fermé par Close
	done     chan struct{}             // fermé quand run est finie
	err      error                     // pourquoi run s'est arrêtée ; à lire après done

	// Seulement pour la goroutine run.
	node   *raft.Node
	now    int64            // l'heure que voient les commandes (UnixMilli)
	index  int              // la dernière entrée exécutée
	writes map[int]*request // les écritures en attente, par numéro d'entrée
	reads  []*request       // les lectures en attente de confirmation
	ticks  int
}

// request : une commande d'un client, et le channel où il attend sa réponse.
type request struct {
	args     [][]byte
	write    bool
	reply    chan []byte // une place : répondre ne bloque jamais run, même si le client est parti
	deadline time.Time
	term     uint64 // le mandat du chef quand il l'a acceptée
	round    uint64 // lecture : le tour à attendre (raft.Confirmed)
}

// NewCluster fait démarrer le nœud id. À appeler avant Serve. db doit être vide, node vient d'être ouvert : les
// données se reconstruisent à partir de son journal, dès qu'un chef dit jusqu'où il est validé.
func NewCluster(db *store.Store, node *raft.Node, id int, addrs []string, password string) *Cluster {
	c := &Cluster{id: id, addrs: addrs, password: password, db: db, limit: db.Limit(), node: node,
		in: make(chan raft.Message, 256), out: map[int]chan raft.Message{}, requests: make(chan *request),
		stop: make(chan struct{}), done: make(chan struct{}), writes: map[int]*request{}}
	db.Now = func() time.Time { return time.UnixMilli(c.now) }
	for i, addr := range addrs {
		if i+1 != id {
			c.out[i+1] = make(chan raft.Message, 64)
			go c.sendTo(i+1, addr, c.out[i+1])
		}
	}
	go c.run()
	return c
}

// Close arrête le nœud. À appeler après Shutdown : les dernières commandes ont encore besoin de lui.
func (c *Cluster) Close() {
	close(c.stop)
	<-c.done
}

// Done est fermé quand le nœud s'est arrêté, et Err dit alors pourquoi (nil après Close). Un disque en panne
// arrête le nœud pour de bon : le programme doit s'arrêter aussi, et repartir de ce que le disque contient.
func (c *Cluster) Done() <-chan struct{} { return c.done }

// Err : voir Done.
func (c *Cluster) Err() error { return c.err }

// execute traite la commande d'un client et écrit la réponse dans w. Elle remplace la fonction execute.
func (c *Cluster) execute(w *bufio.Writer, args [][]byte) {
	name := strings.ToUpper(string(args[0]))
	if name == raftCommand { // un message d'un autre nœud : pas de réponse, Raft renvoie ses propres messages
		m, err := decodeMessage(args)
		if err != nil {
			resp.WriteError(w, "ERR "+err.Error())
			return
		}
		select {
		case c.in <- m:
		case <-c.done:
		}
		return
	}
	cmd := commands[name]
	if cmd.mode == local || !cmd.accepts(len(args)) {
		// PING, INFO… et les commandes inconnues ou mal formées : elles rendent leur erreur sans toucher aux
		// données, donc sans remplir le journal.
		execute(c.db, w, args)
		return
	}
	r := &request{args: args, write: cmd.mode == write, reply: make(chan []byte, 1), deadline: time.Now().Add(clusterWait)}
	select {
	case c.requests <- r:
	case <-c.done:
		resp.WriteError(w, errDown)
		return
	}
	select {
	case b := <-r.reply:
		w.Write(b)
	case <-c.done:
		resp.WriteError(w, errUnknown)
	}
}

// Les réponses propres au cluster. « CLUSTERDOWN » et « MOVED » sont les préfixes de Redis Cluster : les clients
// les connaissent, et redis-cli -c suit MOVED tout seul.
const (
	errDown    = "CLUSTERDOWN no leader or no majority, nothing was done, try again"
	errLost    = "TRYAGAIN the leader changed, this write was not applied"
	errUnknown = "ERR no majority confirmed this write in time: it may or may not be applied"
	errTooBig  = "ERR command too big for a cluster (8 MiB, protocol included)"
)

// run fait vivre le nœud : le temps, les messages et les commandes, l'un après l'autre.
func (c *Cluster) run() {
	defer close(c.done)
	ticker := time.NewTicker(clusterTick)
	defer ticker.Stop()
	for {
		var msgs []raft.Message
		select {
		case <-c.stop:
			return
		case <-ticker.C:
			msgs = c.tick()
		case m := <-c.in:
			msgs = c.node.Step(m)
		case r := <-c.requests:
			// Prendre aussi les commandes déjà arrivées : toutes partagent un seul fsync et un seul message. Pendant
			// ce fsync, d'autres arrivent et forment le lot suivant.
			batch := []*request{r}
			for more := true; more && len(batch) < raft.MaxEntries; {
				select {
				case r := <-c.requests:
					batch = append(batch, r)
				default:
					more = false
				}
			}
			msgs = c.propose(batch)
		}
		if err := c.node.Err(); err != nil {
			c.err = err
			return // sans envoyer ni répondre : rien n'est promis
		}
		for _, m := range msgs {
			select {
			case c.out[m.To] <- m:
			default: // ce nœud ne suit pas : message perdu, Raft le renverra
			}
		}
		c.apply(c.node.Committed())
		c.answerReads()
	}
}

// tick avance l'horloge de Raft, abandonne les demandes trop vieilles et lance le ménage des clés expirées.
func (c *Cluster) tick() []raft.Message {
	msgs := c.node.Tick()
	now := time.Now()
	for i, r := range c.writes {
		if now.After(r.deadline) {
			r.fail(errUnknown) // elle est dans le journal : elle peut encore être validée plus tard
			delete(c.writes, i)
		}
	}
	c.reads = slices.DeleteFunc(c.reads, func(r *request) bool {
		if now.After(r.deadline) {
			r.fail(errDown)
			return true
		}
		return false
	})

	// Le chef n'envoie pas la liste des clés : entre-temps, un SET a pu en recréer une. L'entrée dit seulement
	// « efface ce qui a expiré à cette heure-ci », et chaque nœud trouve les mêmes clés.
	if c.ticks++; c.ticks%purgeTicks == 0 && c.node.Role() == raft.Leader {
		c.clock()
		if len(c.db.Overdue()) > 0 {
			_, _, more, _ := c.node.Propose(c.encode([][]byte{[]byte(purge)}))
			msgs = append(msgs, more...)
		}
	}
	return msgs
}

// clock met à jour l'heure des commandes. Elle ne recule pas, même si l'horloge du PC est corrigée.
func (c *Cluster) clock() { c.now = max(c.now, time.Now().UnixMilli()) }

// encode prépare une entrée du journal : « heure limite-de-mémoire commande », la commande au format RESP.
func (c *Cluster) encode(args [][]byte) string {
	head := fmt.Sprintf("%d %d ", c.now, c.limit)
	return string(resp.AppendCommand([]byte(head), args))
}

// propose donne un lot de commandes à Raft. Les lectures n'y vont pas : elles attendent seulement la réponse de la
// majorité à ces messages.
func (c *Cluster) propose(batch []*request) []raft.Message {
	c.clock()
	var cmds []string
	var writes []*request
	batch = slices.DeleteFunc(batch, func(r *request) bool {
		if !r.write {
			return false
		}
		cmd := c.encode(r.args)
		if len(cmd) > resp.MaxBulk {
			r.fail(errTooBig)
			return true
		}
		cmds, writes = append(cmds, cmd), append(writes, r)
		return false
	})
	first, round, msgs, ok := c.node.Propose(cmds...)
	if !ok {
		for _, r := range batch {
			c.refuse(r)
		}
		return nil
	}
	for i, r := range writes {
		if old := c.writes[first+i]; old != nil {
			old.fail(errUnknown) // d'un ancien mandat : un autre nœud a peut-être encore son entrée
		}
		r.term = c.node.Term()
		c.writes[first+i] = r
	}
	for _, r := range batch {
		if !r.write {
			r.term, r.round = c.node.Term(), round
			c.reads = append(c.reads, r)
		}
	}
	return msgs
}

// refuse répond que ce nœud n'est pas le chef, et où il est si on le sait. Rien n'a été fait.
func (c *Cluster) refuse(r *request) {
	if l := c.node.Leader(); l != 0 && l != c.id {
		r.fail("MOVED 0 " + c.addrs[l-1]) // 0 : le numéro de « slot » de Redis Cluster, qui n'existe pas ici
		return
	}
	r.fail(errDown)
}

// apply exécute les entrées validées, dans l'ordre, et répond aux clients qui les attendaient ici.
func (c *Cluster) apply(entries []raft.Entry) {
	for _, e := range entries {
		c.index++
		var out []byte
		if e.Cmd != "" { // vide : l'entrée d'un nouveau chef
			out = c.exec(e.Cmd)
		}
		r := c.writes[c.index]
		if r == nil {
			continue
		}
		delete(c.writes, c.index)
		if r.term != e.Term {
			r.fail(errLost) // un autre chef a mis sa propre entrée à ce numéro
			continue
		}
		r.reply <- out
	}
}

// exec exécute une entrée du journal avec l'heure et la limite qu'elle contient, et rend la réponse.
func (c *Cluster) exec(cmd string) []byte {
	args, now, limit, err := decodeEntry(cmd)
	if err != nil {
		log.Printf("cluster : entrée %d illisible, ignorée par tous les nœuds : %v", c.index, err)
		return nil
	}
	c.now = now
	// Seulement pour cette entrée. La garder ferait oublier à ce nœud sa propre limite : devenu chef, il
	// imposerait celle de l'ancien.
	c.db.SetMaxMemory(limit)
	defer c.db.SetMaxMemory(c.limit)
	if string(args[0]) == purge {
		c.db.Del(c.db.Overdue()...)
		return nil
	}
	return c.reply(args)
}

// decodeEntry relit ce que encode a écrit.
func decodeEntry(cmd string) (args [][]byte, now, limit int64, err error) {
	parts := strings.SplitN(cmd, " ", 3)
	if len(parts) != 3 {
		return nil, 0, 0, errors.New("en-tête absent")
	}
	now, err1 := strconv.ParseInt(parts[0], 10, 64)
	limit, err2 := strconv.ParseInt(parts[1], 10, 64)
	args, err3 := resp.ReadCommand(resp.NewReader(strings.NewReader(parts[2])))
	return args, now, limit, errors.Join(err1, err2, err3)
}

// reply exécute une commande et rend sa réponse, au format RESP. Un panic dans une commande ne doit pas arrêter
// le nœud : la même entrée arrêterait les autres aussi, puis chacun d'eux à chaque redémarrage.
func (c *Cluster) reply(args [][]byte) (out []byte) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("panic pendant une commande du cluster : %v", r)
			out = []byte("-ERR internal error\r\n")
		}
	}()
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	execute(c.db, w, args)
	w.Flush()
	return buf.Bytes()
}

// answerReads répond aux lectures confirmées. À appeler après apply : tout ce qui est validé est exécuté.
func (c *Cluster) answerReads() {
	if len(c.reads) == 0 {
		return
	}
	confirmed, term, leader := c.node.Confirmed(), c.node.Term(), c.node.Role() == raft.Leader
	c.clock()
	c.reads = slices.DeleteFunc(c.reads, func(r *request) bool {
		switch {
		case !leader || term != r.term:
			c.refuse(r)
		case r.round <= confirmed:
			r.reply <- c.reply(r.args)
		default:
			return false // pas encore
		}
		return true
	})
}

// fail répond une erreur.
func (r *request) fail(msg string) { r.reply <- []byte("-" + msg + "\r\n") }
