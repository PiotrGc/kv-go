// Tests de l'écriture des réponses RESP : chaque type est vérifié octet par octet, puis un test
// d'aller-retour (fuzzing) vérifie que tout ce qu'on écrit se relit à l'identique.
package resp

import (
	"bufio"
	"bytes"
	"errors"
	"strings"
	"testing"
)

// ecrire appelle f sur un *bufio.Writer et rend les octets produits.
func ecrire(f func(w *bufio.Writer)) string {
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	f(w)
	w.Flush()
	return buf.String()
}

func TestEcriture(t *testing.T) {
	cas := []struct {
		nom, attendu string
		f            func(w *bufio.Writer)
	}{
		{"simple string", "+OK\r\n", func(w *bufio.Writer) { WriteSimple(w, "OK") }},
		// Un CR ou un LF dans une simple string ou une erreur finirait la ligne trop tôt, et le reste
		// serait lu comme une autre réponse. Redis les remplace par des espaces, nous aussi.
		{"simple string nettoyée", "+a  b\r\n", func(w *bufio.Writer) { WriteSimple(w, "a\r\nb") }},
		{"erreur", "-ERR unknown command\r\n", func(w *bufio.Writer) { WriteError(w, "ERR unknown command") }},
		{"erreur nettoyée", "-ERR x +OK\r\n", func(w *bufio.Writer) { WriteError(w, "ERR x\n+OK") }},
		{"entier", ":42\r\n", func(w *bufio.Writer) { WriteInt(w, 42) }},
		{"entier négatif", ":-7\r\n", func(w *bufio.Writer) { WriteInt(w, -7) }},
		{"bulk string", "$5\r\nhello\r\n", func(w *bufio.Writer) { WriteBulk(w, []byte("hello")) }},
		{"bulk string binaire", "$4\r\na\r\nb\r\n", func(w *bufio.Writer) { WriteBulk(w, []byte("a\r\nb")) }},
		{"bulk string vide", "$0\r\n\r\n", func(w *bufio.Writer) { WriteBulk(w, []byte{}) }},
		{"rien (null)", "$-1\r\n", func(w *bufio.Writer) { WriteNull(w) }},
		{"tableau", "*2\r\n$1\r\na\r\n:1\r\n", func(w *bufio.Writer) {
			WriteArray(w, 2)
			WriteBulk(w, []byte("a"))
			WriteInt(w, 1)
		}},
	}
	for _, c := range cas {
		t.Run(c.nom, func(t *testing.T) {
			if got := ecrire(c.f); got != c.attendu {
				t.Fatalf("écrit %q, attendu %q", got, c.attendu)
			}
		})
	}
}

// FuzzAllerRetour : une commande de deux arguments quelconques (binaires, vides, avec des \r\n…),
// écrite en RESP puis relue, redonne exactement les mêmes octets.
// `go test` rejoue seulement les exemples ci-dessous ; `go test -fuzz=FuzzAllerRetour` en invente
// des millions d'autres.
func FuzzAllerRetour(f *testing.F) {
	f.Add([]byte("SET"), []byte("valeur"))
	f.Add([]byte(""), []byte("\r\n"))
	f.Add([]byte("*1\r\n$4\r\n"), []byte{0, 255, '\n'})
	f.Fuzz(func(t *testing.T, a, b []byte) {
		enc := ecrire(func(w *bufio.Writer) {
			WriteArray(w, 2)
			WriteBulk(w, a)
			WriteBulk(w, b)
		})
		args, err := lire(enc)
		if err != nil {
			t.Fatalf("relecture de %q : %v", enc, err)
		}
		if len(args) != 2 || !bytes.Equal(args[0], a) || !bytes.Equal(args[1], b) {
			t.Fatalf("relu %q, attendu %q et %q", args, a, b)
		}
	})
}

// FuzzReadCommand : n'importe quels octets reçus ne font jamais planter le parser. Il rend une
// commande, une *ProtocolError, io.EOF ou io.ErrUnexpectedEOF, rien d'autre.
func FuzzReadCommand(f *testing.F) {
	f.Add([]byte("*1\r\n$4\r\nPING\r\n"))
	f.Add([]byte("*2\r\n$-5\r\n"))
	f.Add([]byte("*99999999999999999999\r\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		_, err := ReadCommand(NewReader(bytes.NewReader(data)))
		if err == nil {
			return
		}
		var pe *ProtocolError
		msg := err.Error()
		if !errors.As(err, &pe) && msg != "EOF" && msg != "unexpected EOF" {
			t.Fatalf("erreur inattendue %T : %v", err, err)
		}
		if strings.ContainsAny(msg, "\r\n") {
			t.Fatalf("message d'erreur avec un retour à la ligne : %q", msg)
		}
	})
}

// FuzzAppendCommand : une commande encodée par AppendCommand se relit à l'identique avec ReadCommand.
func FuzzAppendCommand(f *testing.F) {
	f.Add([]byte("SET"), []byte("k\r\n"), []byte(""))
	f.Fuzz(func(t *testing.T, a, b, c []byte) {
		args, err := lire(string(AppendCommand(nil, [][]byte{a, b, c})))
		if err != nil || len(args) != 3 || !bytes.Equal(args[0], a) || !bytes.Equal(args[1], b) || !bytes.Equal(args[2], c) {
			t.Fatalf("relu %q (%v), attendu %q %q %q", args, err, a, b, c)
		}
	})
}
