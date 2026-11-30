// Ce que voit le client de la limite de mémoire (V0.4) : l'erreur OOM et la commande INFO.
// Utilisé par : SET (expire.go), INCR (data.go) et la table commands.
// Le compteur et la limite elle-même sont dans internal/store/memory.go.
package server

import (
	"bufio"
	"fmt"

	"github.com/PiotrGc/kv-go/internal/resp"
	"github.com/PiotrGc/kv-go/internal/store"
)

// writeOOM écrit l'erreur de Redis quand la mémoire est pleine. Le préfixe « OOM » (Out Of Memory),
// au lieu de « ERR », permet aux clients de reconnaître ce cas.
func writeOOM(w *bufio.Writer) {
	resp.WriteError(w, "OOM "+store.ErrOOM.Error())
}

// info : INFO [section] → un texte « clé:valeur » au format de Redis, dans une bulk string.
// Seule la section « memory » existe : la section demandée est donc ignorée.
func info(db *store.Store, w *bufio.Writer, _ [][]byte) {
	text := fmt.Sprintf("# Memory\r\nused_memory:%d\r\nmaxmemory:%d\r\n", db.Used(), db.MaxMemory)
	resp.WriteBulk(w, []byte(text))
}
