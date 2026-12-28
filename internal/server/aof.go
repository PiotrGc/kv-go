// Le rejeu du journal AOF au démarrage (V0.5) et la commande BGREWRITEAOF (V1.5).
// Utilisé par : cmd/kv-go, avant d'ouvrir la socket, et la table commands. Le travail sur les fichiers est
// dans internal/aof.
package server

import (
	"bufio"
	"errors"
	"io"
	"time"

	"github.com/PiotrGc/kv-go/internal/aof"
	"github.com/PiotrGc/kv-go/internal/resp"
	"github.com/PiotrGc/kv-go/internal/store"
)

// Replay rejoue le journal path dans db, en passant chaque commande par la même table que les
// commandes des clients. Rend le nombre de commandes rejouées, et truncated = true si la dernière
// était coupée (le fichier a alors été réparé).
//
// Pendant le rejeu :
//   - le temps est arrêté au 1ᵉʳ janvier 1970 : aucune clé n'expire. Sinon, une échéance déjà passée
//     supprimerait une clé au milieu du rejeu, et la suite (un INCR…) serait mal rejouée. C'est ce
//     que fait Redis (pas d'expiration pendant le chargement). Les clés expirées disparaissent juste
//     après, par l'expiration paresseuse ou le ménage actif ;
//   - pas de limite de mémoire : les données ont déjà été acceptées une fois. Si la limite a baissé
//     depuis, les écritures seront refusées jusqu'à ce qu'on fasse de la place, comme chez Redis (ou les
//     premières écritures feront cette place, avec db.EvictLRU).
//
// À appeler avant de brancher db.OnWrite (sinon le rejeu se réécrirait dans le journal) et avant
// Serve (db.Now et db.MaxMemory sont modifiés le temps du rejeu).
func Replay(db *store.Store, path string) (n int, truncated bool, err error) {
	now, limit := db.Now, db.MaxMemory
	db.Now = func() time.Time { return time.UnixMilli(0) }
	db.MaxMemory = 0
	defer func() { db.Now, db.MaxMemory = now, limit }()

	w := bufio.NewWriter(io.Discard) // les réponses du rejeu ne vont nulle part
	return aof.Load(path, func(args [][]byte) { execute(db, w, args) })
}

// Attach branche le journal sur db : chaque écriture y va, et il peut se réécrire à partir des données de
// db. À appeler après Replay et avant Serve.
func Attach(db *store.Store, journal *aof.AOF) {
	journal.Snapshot = db.Snapshot
	db.OnWrite, db.OnRewrite = journal.Append, journal.Rewrite
}

// bgrewriteaof : BGREWRITEAOF → lance la réécriture et répond tout de suite, avec les mots de Redis. La
// fin est affichée dans les logs, et la taille du journal se voit dans /metrics.
func bgrewriteaof(db *store.Store, w *bufio.Writer, _ [][]byte) {
	if db.OnRewrite == nil {
		resp.WriteError(w, "ERR append only file is disabled (-appendonly=false)")
		return
	}
	switch err := db.OnRewrite(); {
	case errors.Is(err, aof.ErrRewriting):
		resp.WriteError(w, "ERR "+err.Error())
	case err != nil: // un fsync a raté : même refus que pour une écriture
		writeStoreError(w, err)
	default:
		resp.WriteSimple(w, "Background append only file rewriting started")
	}
}
