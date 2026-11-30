// Les commandes de données de la V0.2 : SET, GET, DEL, EXISTS, INCR, DECR, INCRBY et KEYS.
// Utilisé par : la table commands (commands.go). Les données elles-mêmes sont dans internal/store.
// Les réponses et les erreurs reprennent celles de Redis 7, au mot près.
package server

import (
	"bufio"
	"errors"

	"github.com/PiotrGc/kv-go/internal/resp"
	"github.com/PiotrGc/kv-go/internal/store"
)

// set : SET clé valeur → OK. Les options (EX, PX, NX, XX) arrivent en V0.3 : en attendant, tout
// argument en plus reçoit « syntax error », comme une option inconnue chez Redis.
func set(db *store.Store, w *bufio.Writer, args [][]byte) {
	if len(args) > 3 {
		resp.WriteError(w, "ERR syntax error")
		return
	}
	// args[2] peut être stocké tel quel : le parser crée une nouvelle tranche par argument, et
	// personne ne la modifie ensuite.
	db.Set(string(args[1]), args[2])
	resp.WriteSimple(w, "OK")
}

// get : GET clé → la valeur, ou « rien » ($-1) si la clé n'existe pas.
func get(db *store.Store, w *bufio.Writer, args [][]byte) {
	v, ok := db.Get(string(args[1]))
	if !ok {
		resp.WriteNull(w)
		return
	}
	resp.WriteBulk(w, v)
}

// del : DEL clé [clé…] → le nombre de clés supprimées.
func del(db *store.Store, w *bufio.Writer, args [][]byte) {
	resp.WriteInt(w, int64(db.Del(keyNames(args[1:])...)))
}

// exists : EXISTS clé [clé…] → le nombre de clés qui existent (les doublons comptent).
func exists(db *store.Store, w *bufio.Writer, args [][]byte) {
	resp.WriteInt(w, int64(db.Exists(keyNames(args[1:])...)))
}

// incr, decr et incrby passent tous par incrBy, qui écrit la réponse ou l'erreur.
func incr(db *store.Store, w *bufio.Writer, args [][]byte) { incrBy(db, w, args[1], 1) }
func decr(db *store.Store, w *bufio.Writer, args [][]byte) { incrBy(db, w, args[1], -1) }

// incrby : INCRBY clé n. Le pas n doit être un entier au format strict de Redis.
func incrby(db *store.Store, w *bufio.Writer, args [][]byte) {
	delta, ok := store.ParseInt(args[2])
	if !ok {
		resp.WriteError(w, "ERR "+store.ErrNotInteger.Error())
		return
	}
	incrBy(db, w, args[1], delta)
}

func incrBy(db *store.Store, w *bufio.Writer, key []byte, delta int64) {
	n, err := db.IncrBy(string(key), delta)
	// errors.Is : les deux erreurs du store (pas un entier, débordement) ont chacune leur message.
	if errors.Is(err, store.ErrNotInteger) || errors.Is(err, store.ErrOverflow) {
		resp.WriteError(w, "ERR "+err.Error())
		return
	}
	resp.WriteInt(w, n)
}

// keys : KEYS motif → un tableau des clés qui correspondent.
func keys(db *store.Store, w *bufio.Writer, args [][]byte) {
	ks := db.Keys(string(args[1]))
	resp.WriteArray(w, len(ks))
	for _, k := range ks {
		resp.WriteBulk(w, []byte(k))
	}
}

// keyNames convertit des arguments en noms de clés.
func keyNames(args [][]byte) []string {
	names := make([]string, len(args))
	for i, a := range args {
		names[i] = string(a)
	}
	return names
}
