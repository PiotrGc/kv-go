// Les commandes que le serveur sait exécuter, et l'aiguillage d'une commande vers sa fonction.
// Utilisé par : server.go (handleConn), une fois la commande lue.
// V0.1 : PING et ECHO. V0.2 : les commandes de données (data.go). V0.3 : l'expiration (expire.go).
package server

import (
	"bufio"
	"strings"

	"github.com/PiotrGc/kv-go/internal/resp"
	"github.com/PiotrGc/kv-go/internal/store"
)

// command : une commande et son nombre d'arguments, nom compris, avec la convention de Redis.
// arity > 0 : exactement arity. arity < 0 : au moins -arity. Ex. ECHO = 2 (ECHO + le message).
// run reçoit le store partagé par tous les clients. mode ne sert qu'en cluster (V2.3, cluster.go).
type command struct {
	arity int
	mode  mode
	run   func(db *store.Store, w *bufio.Writer, args [][]byte)
}

// mode : ce qu'une commande demande à un cluster.
type mode int

const (
	local mode = iota // rien : elle ne touche pas aux données
	read              // le chef doit d'abord vérifier qu'il l'est encore
	write             // elle passe par le journal de Raft. À ne jamais oublier : les nœuds deviendraient différents
)

// commands : la table des commandes, par nom en majuscules (Redis ne tient pas compte de la casse).
// Arités reprises de Redis (commande COMMAND INFO).
var commands = map[string]command{
	"PING":   {arity: -1, run: ping},
	"ECHO":   {arity: 2, run: echo},
	"AUTH":   {arity: -2, run: authUnused}, // V1.8 (auth.go) : handleConn la traite s'il y a un mot de passe
	"SET":    {arity: -3, mode: write, run: set},
	"GET":    {arity: 2, mode: read, run: get},
	"DEL":    {arity: -2, mode: write, run: del},
	"EXISTS": {arity: -2, mode: read, run: exists},
	"INCR":   {arity: 2, mode: write, run: incr},
	"DECR":   {arity: 2, mode: write, run: decr},
	"INCRBY": {arity: 3, mode: write, run: incrby},
	"KEYS":   {arity: 2, mode: read, run: keys},
	// V0.3 : l'expiration (expire.go).
	"EXPIRE":    {arity: -3, mode: write, run: expireCmd(1000)},
	"PEXPIRE":   {arity: -3, mode: write, run: expireCmd(1)},
	"PEXPIREAT": {arity: -3, mode: write, run: pexpireat},
	"TTL":       {arity: 2, mode: read, run: ttl},
	"PTTL":      {arity: 2, mode: read, run: pttl},
	"PERSIST":   {arity: 2, mode: write, run: persist},
	"DBSIZE":    {arity: 1, mode: read, run: dbsize},
	// V0.4 : la mémoire (memory.go).
	"INFO": {arity: -1, run: info},
	// V1.5 : la réécriture du journal (aof.go).
	"BGREWRITEAOF": {arity: 1, run: bgrewriteaof},
}

// accepts dit si n arguments, nom compris, conviennent à la commande.
func (c command) accepts(n int) bool {
	return n == c.arity || c.arity < 0 && n >= -c.arity
}

// execute trouve la commande, vérifie son nombre d'arguments, puis l'exécute.
// Une erreur ici (commande inconnue, mauvais nombre d'arguments) ne ferme pas la connexion.
func execute(db *store.Store, w *bufio.Writer, args [][]byte) {
	name := strings.ToUpper(string(args[0]))
	cmd, ok := commands[name]
	if !ok {
		resp.WriteError(w, unknownCommand(args))
		return
	}
	if !cmd.accepts(len(args)) {
		resp.WriteError(w, wrongArgs(name))
		return
	}
	cmd.run(db, w, args)
}

// unknownCommand fabrique le message de Redis 7, mot pour mot :
// « ERR unknown command 'NIMP', with args beginning with: 'a' 'b' ».
// Comme Redis, on cite les arguments tant que le message fait moins de 128 caractères, et chacun
// est coupé pour ne pas dépasser. Les \r\n éventuels sont retirés par resp.WriteError.
func unknownCommand(args [][]byte) string {
	var cites strings.Builder
	for _, a := range args[1:] {
		if cites.Len() >= 128 {
			break
		}
		cites.WriteString("'" + truncate(string(a), 128-cites.Len()) + "' ")
	}
	return "ERR unknown command '" + truncate(string(args[0]), 128) + "', with args beginning with: " + cites.String()
}

// wrongArgs : le message de Redis pour un mauvais nombre d'arguments. Le nom est en minuscules.
func wrongArgs(name string) string {
	return "ERR wrong number of arguments for '" + strings.ToLower(name) + "' command"
}

// truncate coupe s à n octets au plus.
func truncate(s string, n int) string {
	return s[:min(len(s), n)]
}

// ping : « PONG », ou le message donné en argument (PING salut → salut).
func ping(_ *store.Store, w *bufio.Writer, args [][]byte) {
	switch len(args) {
	case 1:
		resp.WriteSimple(w, "PONG")
	case 2:
		resp.WriteBulk(w, args[1])
	default:
		resp.WriteError(w, wrongArgs("ping"))
	}
}

// echo renvoie son argument tel quel.
func echo(_ *store.Store, w *bufio.Writer, args [][]byte) {
	resp.WriteBulk(w, args[1])
}
