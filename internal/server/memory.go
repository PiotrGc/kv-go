// Ce que voit le client quand le store refuse une écriture (mémoire pleine depuis la V0.4, journal en
// panne depuis la V1.3), et la commande INFO.
// Utilisé par : les commandes d'écriture (expire.go et data.go) et la table commands.
// Le compteur et la limite elle-même sont dans internal/store/memory.go.
package server

import (
	"bufio"
	"errors"
	"fmt"
	"io/fs"

	"github.com/PiotrGc/kv-go/internal/resp"
	"github.com/PiotrGc/kv-go/internal/store"
)

// writeStoreError écrit l'erreur de Redis qui correspond à une écriture refusée par le store. Un préfixe
// autre que « ERR » permet aux clients de reconnaître le cas : « OOM » (Out Of Memory) quand la mémoire
// est pleine, « MISCONF » quand le journal ne s'écrit plus.
func writeStoreError(w *bufio.Writer, err error) {
	switch {
	case errors.Is(err, store.ErrOOM):
		resp.WriteError(w, "OOM "+err.Error())
	case errors.Is(err, store.ErrNotInteger), errors.Is(err, store.ErrOverflow):
		resp.WriteError(w, "ERR "+err.Error())
	default: // toute autre erreur vient du journal
		// *fs.PathError contient le chemin du fichier : le client n'a besoin que de la cause.
		var pe *fs.PathError
		if errors.As(err, &pe) {
			err = pe.Err
		}
		resp.WriteError(w, "MISCONF Errors writing to the AOF file: "+err.Error())
	}
}

// writeCount répond à INCR, DEL, EXPIRE et PERSIST : l'entier n, ou l'erreur du store.
func writeCount(w *bufio.Writer, n int64, err error) {
	if err != nil {
		writeStoreError(w, err)
		return
	}
	resp.WriteInt(w, n)
}

// info : INFO [section] → un texte « clé:valeur » au format de Redis, dans une bulk string.
// Seule la section « memory » existe : la section demandée est donc ignorée.
func info(db *store.Store, w *bufio.Writer, _ [][]byte) {
	text := fmt.Sprintf("# Memory\r\nused_memory:%d\r\nmaxmemory:%d\r\n", db.Used(), db.MaxMemory)
	resp.WriteBulk(w, []byte(text))
}
