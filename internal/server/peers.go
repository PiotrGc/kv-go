// Le réseau entre les nœuds d'un cluster (V2.3).
// Utilisé par : cluster.go.
//
// Pas de second port ni de second protocole : un nœud est un client de plus. Il se connecte au port normal des
// autres, donne le mot de passe avec AUTH s'il y en a un, puis envoie ses messages Raft avec une commande à part,
// « RAFT … ». Les limites de taille, les délais et le mot de passe des clients le protègent donc déjà.
//
// Conséquence : qui a accès au port (et le mot de passe) peut fausser le cluster, comme il peut déjà effacer
// toutes les données. Rien n'est chiffré : ce port reste sur la machine ou sur un réseau Docker privé.
package server

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"strconv"
	"time"

	"github.com/PiotrGc/kv-go/internal/raft"
	"github.com/PiotrGc/kv-go/internal/resp"
)

const (
	raftCommand     = "RAFT"
	raftFields      = 10                     // les champs fixes de la commande, nom compris
	peerDialTimeout = 500 * time.Millisecond // aussi pour la réponse à AUTH
	peerRetry       = 200 * time.Millisecond // attente après un échec
	peerSendTimeout = 5 * time.Second
)

// rnd rend un nombre au hasard entre 0 et n-1.
func rnd(n int) int { return rand.IntN(n) }

// encodeMessage écrit un message : RAFT sorte de vers mandat index mandat-index validé tour ok, puis deux
// arguments par entrée, son mandat et sa commande.
func encodeMessage(m raft.Message) []byte {
	args := [][]byte{[]byte(raftCommand)}
	num := func(n uint64) { args = append(args, strconv.AppendUint(nil, n, 10)) }
	num(uint64(m.Kind))
	num(uint64(m.From))
	num(uint64(m.To))
	num(m.Term)
	num(uint64(m.Index))
	num(m.LogTerm)
	num(uint64(m.Commit))
	num(m.Round)
	num(uint64(boolInt(m.OK)))
	for _, e := range m.Entries {
		num(e.Term)
		args = append(args, []byte(e.Cmd))
	}
	return resp.AppendCommand(nil, args)
}

// decodeMessage relit un message. Il vient du réseau : tout ce qui n'a pas la bonne forme est refusé. Le reste
// (expéditeur connu, numéros possibles) est vérifié par raft.Step.
func decodeMessage(args [][]byte) (m raft.Message, err error) {
	if len(args) < raftFields || (len(args)-raftFields)%2 != 0 {
		return m, errors.New("invalid RAFT message: wrong number of fields")
	}
	next := 1
	num := func(bits int) uint64 { // 63 bits pour ce qui devient un int : jamais négatif
		n, e := strconv.ParseUint(string(args[next]), 10, bits)
		if next++; e != nil {
			err = errors.New("invalid RAFT message: not a number")
		}
		return n
	}
	m = raft.Message{Kind: raft.Kind(num(8)), From: int(num(31)), To: int(num(31)), Term: num(64),
		Index: int(num(63)), LogTerm: num(64), Commit: int(num(63)), Round: num(64), OK: num(1) == 1}
	for next < len(args) {
		e := raft.Entry{Term: num(64)}
		e.Cmd = string(args[next])
		next++
		m.Entries = append(m.Entries, e)
	}
	return m, err
}

// sendTo envoie au nœud id les messages de out, et se reconnecte quand il faut. Un message qui ne part pas est
// perdu : Raft est fait pour ça, et renvoie ce qui compte au battement suivant.
func (c *Cluster) sendTo(id int, addr string, out <-chan raft.Message) {
	var conn net.Conn
	up := true // ce que dit le dernier message de log : une ligne par changement, pas une par essai
	report := func(err error) {
		if (err == nil) != up {
			up = err == nil
			if up {
				log.Printf("cluster : nœud %d (%s) joignable", id, addr)
			} else {
				log.Printf("cluster : nœud %d (%s) injoignable : %v", id, addr, err)
			}
		}
	}
	for {
		select {
		case <-c.stop:
			if conn != nil {
				conn.Close()
			}
			return
		case m := <-out:
			if conn == nil {
				var err error
				conn, err = c.dial(addr)
				report(err)
				if err != nil {
					time.Sleep(peerRetry)
					continue
				}
			}
			conn.SetWriteDeadline(time.Now().Add(peerSendTimeout))
			if _, err := conn.Write(encodeMessage(m)); err != nil {
				report(err)
				conn.Close()
				conn = nil
			}
		}
	}
}

// dial se connecte à un autre nœud et vérifie qu'il nous accepte : mot de passe, et une place libre.
func (c *Cluster) dial(addr string) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", addr, peerDialTimeout)
	if err != nil {
		return nil, err
	}
	hello, want := []string{"PING"}, "+PONG\r\n"
	if c.password != "" {
		hello, want = []string{"AUTH", c.password}, "+OK\r\n"
	}
	var args [][]byte
	for _, a := range hello {
		args = append(args, []byte(a))
	}
	conn.SetDeadline(time.Now().Add(peerDialTimeout))
	conn.Write(resp.AppendCommand(nil, args)) // une erreur se verra à la lecture
	got, err := bufio.NewReader(conn).ReadString('\n')
	if err == nil && got != want {
		err = fmt.Errorf("refusé : %q", got)
	}
	if err != nil {
		conn.Close()
		return nil, err
	}
	conn.SetDeadline(time.Time{})
	return conn, nil
}
