// Les commandes d'expiration de la V0.3 : SET avec ses options (EX, PX, NX, XX), EXPIRE, PEXPIRE,
// TTL, PTTL, PERSIST, et DBSIZE.
// Utilisé par : la table commands (commands.go). L'expiration elle-même est dans internal/store.
// Les réponses et les erreurs reprennent celles de Redis 7, au mot près.
package server

import (
	"bufio"
	"math"
	"strings"

	"github.com/PiotrGc/kv-go/internal/resp"
	"github.com/PiotrGc/kv-go/internal/store"
)

// set : SET clé valeur [NX | XX] [EX secondes | PX millisecondes].
// Comme Redis, on lit d'abord toutes les options (une erreur de syntaxe passe avant tout), puis on
// vérifie la durée. Si NX ou XX empêche l'écriture, la réponse est « rien » ($-1).
func set(db *store.Store, w *bufio.Writer, args [][]byte) {
	var opt store.SetOptions
	var unit int64    // 1000 pour EX (secondes), 1 pour PX (millisecondes), 0 si aucune durée
	var ttlArg []byte // la durée, telle qu'envoyée
	for j := 3; j < len(args); j++ {
		switch a := strings.ToUpper(string(args[j])); {
		case a == "NX" && !opt.XX:
			opt.NX = true
		case a == "XX" && !opt.NX:
			opt.XX = true
		case (a == "EX" || a == "PX") && unit == 0 && j+1 < len(args):
			unit = 1000
			if a == "PX" {
				unit = 1
			}
			j++ // l'argument suivant est la durée
			ttlArg = args[j]
		default:
			resp.WriteError(w, "ERR syntax error") // option inconnue, en double, ou NX avec XX
			return
		}
	}
	if unit != 0 {
		n, ok := store.ParseInt(ttlArg)
		if !ok {
			resp.WriteError(w, "ERR "+store.ErrNotInteger.Error())
			return
		}
		at, ok := expireAt(db, n, unit)
		if n <= 0 || !ok {
			resp.WriteError(w, "ERR invalid expire time in 'set' command")
			return
		}
		opt.ExpireAt = at
	}
	// args[2] peut être stocké tel quel : le parser crée une nouvelle tranche par argument.
	ok, err := db.SetOpt(string(args[1]), args[2], opt)
	switch {
	case err != nil:
		writeStoreError(w, err) // mémoire pleine (V0.4) ou journal en panne (V1.3)
	case !ok:
		resp.WriteNull(w) // NX ou XX a empêché l'écriture
	default:
		resp.WriteSimple(w, "OK")
	}
}

// expireCmd fabrique EXPIRE (unit = 1000, en secondes) et PEXPIRE (unit = 1, en millisecondes).
// Réponse : 1 si l'échéance est posée, 0 si la clé n'existe pas. Une durée négative ou nulle
// supprime la clé tout de suite.
func expireCmd(unit int64) func(*store.Store, *bufio.Writer, [][]byte) {
	return func(db *store.Store, w *bufio.Writer, args [][]byte) {
		// Redis 7 accepte des options (NX, XX, GT, LT) : elles sont notées en « Plus tard ».
		if len(args) > 3 {
			resp.WriteError(w, "ERR Unsupported option "+string(args[3]))
			return
		}
		n, ok := store.ParseInt(args[2])
		if !ok {
			resp.WriteError(w, "ERR "+store.ErrNotInteger.Error())
			return
		}
		at, ok := expireAt(db, n, unit)
		if !ok {
			resp.WriteError(w, "ERR invalid expire time in '"+strings.ToLower(string(args[0]))+"' command")
			return
		}
		set, err := db.Expire(string(args[1]), at)
		writeCount(w, boolInt(set), err)
	}
}

// expireAt transforme une durée relative (n × unit millisecondes) en échéance absolue (UnixMilli).
// Rend false si le calcul déborde d'un int64 : « EX 9223372036854775807 » ferait sinon « le tour »
// et donnerait une échéance dans le passé.
func expireAt(db *store.Store, n, unit int64) (int64, bool) {
	if n > math.MaxInt64/unit || n < math.MinInt64/unit {
		return 0, false
	}
	ms, now := n*unit, db.Now().UnixMilli()
	if (ms > 0 && now > math.MaxInt64-ms) || (ms < 0 && now < math.MinInt64-ms) {
		return 0, false
	}
	return now + ms, true
}

// ttl : TTL clé → les secondes restantes, arrondies au plus proche comme Redis ((ms + 500) / 1000),
// -1 sans échéance, -2 si la clé n'existe pas.
func ttl(db *store.Store, w *bufio.Writer, args [][]byte) {
	ms := db.TTL(string(args[1]))
	if ms < 0 {
		resp.WriteInt(w, ms) // -1 ou -2, tels quels
		return
	}
	resp.WriteInt(w, (ms+500)/1000)
}

// pttl : PTTL clé → les millisecondes restantes, ou -1 / -2.
func pttl(db *store.Store, w *bufio.Writer, args [][]byte) {
	resp.WriteInt(w, db.TTL(string(args[1])))
}

// persist : PERSIST clé → 1 si une échéance a été retirée, 0 sinon.
func persist(db *store.Store, w *bufio.Writer, args [][]byte) {
	removed, err := db.Persist(string(args[1]))
	writeCount(w, boolInt(removed), err)
}

// dbsize : DBSIZE → le nombre de clés en mémoire (les expirées pas encore supprimées comptent,
// comme chez Redis).
func dbsize(db *store.Store, w *bufio.Writer, _ [][]byte) {
	resp.WriteInt(w, int64(db.Len()))
}

// boolInt : true → 1, false → 0 (les réponses « oui / non » de Redis sont des entiers).
func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// pexpireat : PEXPIREAT clé heure-en-ms → comme EXPIRE, mais avec une heure absolue (UnixMilli).
// C'est sous cette forme que le journal AOF écrit les échéances (V0.5).
func pexpireat(db *store.Store, w *bufio.Writer, args [][]byte) {
	if len(args) > 3 {
		resp.WriteError(w, "ERR Unsupported option "+string(args[3]))
		return
	}
	at, ok := store.ParseInt(args[2])
	if !ok {
		resp.WriteError(w, "ERR "+store.ErrNotInteger.Error())
		return
	}
	set, err := db.Expire(string(args[1]), at)
	writeCount(w, boolInt(set), err)
}
