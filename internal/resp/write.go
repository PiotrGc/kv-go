// L'écriture des réponses RESP2, un type par fonction.
// Utilisé par : le serveur (à partir de la V0.1) pour répondre, et plus tard le journal AOF.
//
// Les fonctions écrivent dans un *bufio.Writer et ne rendent pas d'erreur : un bufio.Writer garde
// la première erreur d'écriture, et c'est Flush, à la fin de la réponse, qui la rend.
// Le tampon regroupe aussi les réponses : 100 commandes reçues d'un coup partent en un seul envoi.
package resp

import (
	"bufio"
	"strconv"
	"strings"
)

// crlf remplace \r et \n par des espaces : dans une simple string ou une erreur, ils couperaient la
// ligne, et la suite serait lue par le client comme une autre réponse. Redis fait pareil.
var crlf = strings.NewReplacer("\r", " ", "\n", " ")

// WriteSimple écrit une simple string : « +OK\r\n ». Pour des réponses courtes et sûres.
func WriteSimple(w *bufio.Writer, s string) {
	w.WriteByte('+')
	crlf.WriteString(w, s)
	w.WriteString("\r\n")
}

// WriteError écrit une erreur : « -ERR message\r\n ». Le premier mot (ERR, WRONGTYPE, OOM…) est le
// type d'erreur, que les clients savent reconnaître. msg peut contenir ce qu'a envoyé le client
// (ex. le nom d'une commande inconnue) : il est nettoyé comme une simple string.
func WriteError(w *bufio.Writer, msg string) {
	w.WriteByte('-')
	crlf.WriteString(w, msg)
	w.WriteString("\r\n")
}

// WriteInt écrit un entier : « :42\r\n ».
func WriteInt(w *bufio.Writer, n int64) {
	w.WriteByte(':')
	// AppendInt écrit les chiffres dans le tampon existant, sans créer de chaîne intermédiaire.
	w.Write(strconv.AppendInt(w.AvailableBuffer(), n, 10))
	w.WriteString("\r\n")
}

// WriteBulk écrit une bulk string : « $5\r\nhello\r\n ». Elle est binaire : sa taille, écrite
// devant, dit où elle finit, donc elle peut contenir n'importe quel octet, \r\n compris.
func WriteBulk(w *bufio.Writer, b []byte) {
	w.WriteByte('$')
	w.Write(strconv.AppendInt(w.AvailableBuffer(), int64(len(b)), 10))
	w.WriteString("\r\n")
	w.Write(b)
	w.WriteString("\r\n")
}

// WriteNull écrit « rien » : « $-1\r\n ». C'est la réponse de GET sur une clé qui n'existe pas.
func WriteNull(w *bufio.Writer) {
	w.WriteString("$-1\r\n")
}

// WriteArray écrit l'en-tête d'un tableau de n éléments : « *n\r\n ». Les n éléments suivent,
// écrits par l'appelant avec les autres fonctions.
func WriteArray(w *bufio.Writer, n int) {
	w.WriteByte('*')
	w.Write(strconv.AppendInt(w.AvailableBuffer(), int64(n), 10))
	w.WriteString("\r\n")
}

// AppendCommand ajoute à b une commande encodée en RESP (un tableau de bulk strings), exactement
// comme un client l'enverrait, et rend la tranche agrandie. Sert au journal AOF : relu au démarrage
// par le même parser que les commandes des clients.
func AppendCommand(b []byte, args [][]byte) []byte {
	b = append(b, '*')
	b = strconv.AppendInt(b, int64(len(args)), 10)
	b = append(b, "\r\n"...)
	for _, a := range args {
		b = append(b, '$')
		b = strconv.AppendInt(b, int64(len(a)), 10)
		b = append(b, "\r\n"...)
		b = append(b, a...)
		b = append(b, "\r\n"...)
	}
	return b
}
