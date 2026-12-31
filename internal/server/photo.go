// Les photos des données d'un cluster (V2.4) : celle que le journal écrit pour se raccourcir, et celle qu'un chef envoie
// à un nœud trop en retard. Les règles sont dans internal/raft/snapshot.go.
// Utilisé par : cluster.go et server.go.
package server

import (
	"bufio"
	"errors"
	"fmt"
	"iter"
	"log"
	"net"
	"strconv"
	"time"

	"github.com/PiotrGc/kv-go/internal/raft"
	"github.com/PiotrGc/kv-go/internal/resp"
	"github.com/PiotrGc/kv-go/internal/store"
)

const (
	photoEnd = "END" // la dernière commande d'un envoi, avec le nombre de commandes d'avant
	// photoWait : le temps laissé à l'autre nœud pour écrire la photo sur son disque et répondre.
	photoWait = time.Minute
)

// photoRequest : le journal demande une photo. begin doit être appelée au moment exact où elle est prise.
type photoRequest struct {
	begin func()
	reply chan iter.Seq[[][]byte]
}

// photo est appelée par la goroutine de réécriture du journal (aof.AOF.Snapshot). Seule la goroutine run peut prendre la
// photo : entre deux actions, ce qui est en mémoire et ce qui est dans le fichier vont ensemble.
func (c *Cluster) photo(begin func()) iter.Seq[[][]byte] {
	r := photoRequest{begin, make(chan iter.Seq[[][]byte], 1)}
	select {
	case c.photos <- r:
		return <-r.reply
	case <-c.done:
		// Sans photo ni begin, la réécriture recopie l'ancien fichier en entier : rien n'est perdu.
		return func(func([][]byte) bool) {}
	}
}

// newPhotoStore crée un store pour recharger une photo. Le temps y est arrêté en 1970, comme pour le rejeu du journal
// AOF : une clé déjà expirée doit rester, car son effacement est une entrée du journal, plus loin.
func newPhotoStore() *store.Store {
	db := store.New()
	db.Now = func() time.Time { return time.UnixMilli(0) }
	return db
}

// restore recharge un morceau de photo : SET ou PEXPIREAT, ce que rend store.Snapshot, et rien d'autre.
func restore(db *store.Store, args [][]byte) error {
	// La taille : une ligne du fichier plus grosse que ce que le parser accepte empêcherait tout redémarrage. Une
	// écriture normale est déjà limitée à MaxBulk en tout (propose).
	if len(args) != 3 || len(args[1])+len(args[2]) > resp.MaxBulk {
		return errors.New("invalid snapshot command")
	}
	switch string(args[0]) {
	case "SET":
		return db.Set(string(args[1]), args[2])
	case "PEXPIREAT":
		at, ok := store.ParseInt(args[2])
		if !ok {
			return store.ErrNotInteger
		}
		_, err := db.Expire(string(args[1]), at)
		return err
	}
	return errors.New("invalid snapshot command")
}

// sendPhoto commence l'envoi des données au nœud m.To. Une seule photo part à la fois : les anciennes valeurs qu'elle
// contient restent en mémoire jusqu'à la fin. Raft redemandera s'il en faut une autre.
func (c *Cluster) sendPhoto(m raft.Message) {
	if c.sending {
		return
	}
	c.sending = true
	c.node.Hold(true)
	// m.Index est la dernière entrée appliquée, et run n'en a pas appliqué d'autre depuis : ce sont bien ces données.
	state := c.db.Snapshot(func() {})
	go func() {
		start := time.Now()
		n, err := c.transfer(m, state)
		if err != nil {
			log.Printf("cluster : envoi des données au nœud %d raté : %v", m.To, err)
		} else {
			log.Printf("cluster : %d commandes envoyées au nœud %d, trop en retard, en %v", n, m.To, time.Since(start).Round(time.Millisecond))
		}
		c.sent <- struct{}{} // une place, un seul envoi à la fois : ne bloque jamais
	}()
}

// transfer envoie une photo sur sa propre connexion : l'en-tête RAFT, les commandes, puis END. Rend leur nombre.
func (c *Cluster) transfer(m raft.Message, state iter.Seq[[][]byte]) (n int, err error) {
	conn, err := c.dial(c.addrs[m.To-1])
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	w := bufio.NewWriterSize(&deadlineConn{conn, peerSendTimeout}, 64<<10)
	w.Write(encodeMessage(m))
	var buf []byte
	for args := range state {
		buf = resp.AppendCommand(buf[:0], args)
		if _, err := w.Write(buf); err != nil {
			return n, err
		}
		n++
	}
	w.Write(resp.AppendCommand(nil, [][]byte{[]byte(photoEnd), strconv.AppendInt(nil, int64(n), 10)}))
	if err := w.Flush(); err != nil {
		return n, err
	}
	conn.SetReadDeadline(time.Now().Add(photoWait))
	got, err := bufio.NewReader(conn).ReadString('\n')
	if err == nil && got != "+OK\r\n" {
		err = fmt.Errorf("refusé : %q", got)
	}
	return n, err
}

// install : une photo reçue en entier, à donner à run.
type install struct {
	m    raft.Message
	db   *store.Store
	done chan struct{}
}

// receivePhoto lit la photo annoncée par m, dans un store à part. Rien ne change tant qu'elle n'est pas complète : si la
// connexion se coupe, tout est oublié.
func (s *Server) receivePhoto(conn net.Conn, br *bufio.Reader, w *bufio.Writer, m *raft.Message) error {
	c := s.Cluster
	if !c.receiving.TryLock() {
		return errors.New("already receiving a snapshot")
	}
	defer c.receiving.Unlock()
	db := newPhotoStore()
	for n := 0; ; n++ {
		conn.SetReadDeadline(time.Now().Add(valeur(s.ReadTimeout, DefaultReadTimeout)))
		if s.isClosing() {
			return errors.New("shutting down")
		}
		args, err := resp.ReadCommand(br)
		if err != nil {
			return err
		}
		if string(args[0]) == photoEnd {
			if len(args) != 2 || string(args[1]) != strconv.Itoa(n) {
				return errors.New("incomplete snapshot")
			}
			break
		}
		if err := restore(db, args); err != nil {
			return err
		}
	}
	i := &install{*m, db, make(chan struct{})}
	select {
	case c.installs <- i:
	case <-c.done:
		return errors.New("shutting down")
	}
	select {
	case <-i.done:
		resp.WriteSimple(w, "OK")
		return nil
	case <-c.done:
		return errors.New("shutting down")
	}
}

// install met la photo sur le disque, puis à la place des données. Appelée par run.
func (c *Cluster) install(i *install) []raft.Message {
	ok, msgs := c.node.Install(i.m, i.db.Snapshot(func() {}))
	if c.node.Err() != nil {
		return nil // run s'arrête, sans que l'envoyeur reçoive OK
	}
	if ok {
		c.db.Take(i.db)
		c.index = i.m.Index
		// Ce nœud était peut-être chef : ses écritures en attente sont dans la photo, ou perdues. On ne sait pas.
		for at, r := range c.writes {
			if at <= c.index {
				r.fail(errUnknown)
				delete(c.writes, at)
			}
		}
		log.Printf("cluster : données reçues du nœud %d jusqu'à l'entrée %d (%d clés)", i.m.From, c.index, c.db.Len())
	}
	close(i.done)
	return msgs
}
