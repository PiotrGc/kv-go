// Package resp lit et écrit le protocole de Redis, RESP2 (REdis Serialization Protocol).
// Ce fichier : la lecture d'une commande envoyée par un client.
// Utilisé par : le serveur (à partir de la V0.1), qui lit les commandes l'une après l'autre.
//
// Une commande arrive toujours sous la forme d'un tableau de « bulk strings » :
//
//	*2\r\n        ← un tableau de 2 éléments
//	$3\r\nGET\r\n ← une bulk string de 3 octets : GET
//	$3\r\nfoo\r\n ← une bulk string de 3 octets : foo
//
// Spécification : https://redis.io/docs/latest/develop/reference/protocol-spec/
package resp

import (
	"bufio"
	"io"
	"strconv"
	"strings"
)

// Limites sur ce qu'un client peut envoyer. Tout ce qui arrive sur la socket est non fiable :
// sans ces limites, un client pourrait annoncer « *999999999 » et nous faire réserver des Go.
const (
	MaxArgs    = 1024     // arguments par commande
	MaxBulk    = 8 << 20  // 8 Mio par argument
	MaxCommand = 16 << 20 // 16 Mio pour toute la commande (sinon 1024 × 8 Mio = 8 Gio)
	MaxLine    = 64 << 10 // 64 Kio pour une ligne d'en-tête (« *2 » ou « $3 »)
	firstRead  = 4 << 10  // la première réservation pour un argument (voir readBulk)
)

// limits : ce qu'un client a le droit d'envoyer. refusal est le premier mot de l'erreur au-delà.
type limits struct {
	args, bulk int64 // arguments par commande, octets par argument
	line       int   // octets pour une ligne d'en-tête
	refusal    string
}

var (
	known = limits{MaxArgs, MaxBulk, MaxLine, "invalid"}
	// unknown : un client qui n'a pas encore donné le mot de passe (V1.8). Assez pour AUTH (un mot de passe
	// fait 1 Kio au plus), et c'est tout. Redis permet 10 arguments de 16 Kio : 1000 inconnus occupaient
	// alors 240 Mio, assez pour faire tuer le conteneur sans connaître le mot de passe.
	unknown = limits{10, 2 << 10, 128, "unauthenticated"}
)

// ProtocolError : le client a envoyé quelque chose qui n'est pas du RESP valide.
// Le serveur répond « -ERR Protocol error: … », puis ferme la connexion : on ne sait plus où
// commence la commande suivante. Les messages sont ceux de Redis, en anglais, car c'est ce
// qu'affichent les clients Redis.
type ProtocolError struct{ Msg string }

// Error rend le message tel que Redis l'écrit : « Protocol error: … ».
func (e *ProtocolError) Error() string { return "Protocol error: " + e.Msg }

// protoErr fabrique une *ProtocolError (raccourci pour les nombreux refus du parser).
func protoErr(msg string) error { return &ProtocolError{msg} }

// NewReader enveloppe la connexion dans un lecteur avec tampon (16 Kio, comme Redis).
// Sans tampon, chaque octet lu coûterait un appel système. Le serveur garde ce même lecteur
// pour toute la connexion : il contient peut-être déjà le début de la commande suivante (pipelining).
func NewReader(r io.Reader) *bufio.Reader {
	return bufio.NewReaderSize(r, 16<<10)
}

// ReadCommand lit une commande complète et rend ses arguments (le nom de la commande compris).
// Rend io.EOF si le client a fermé proprement entre deux commandes, io.ErrUnexpectedEOF s'il a
// fermé au milieu d'une commande, et une *ProtocolError si les octets sont invalides.
func ReadCommand(br *bufio.Reader) ([][]byte, error) {
	return readCommand(br, known)
}

// ReadUnauthenticated fait comme ReadCommand, avec les petites limites d'un client pas encore authentifié.
func ReadUnauthenticated(br *bufio.Reader) ([][]byte, error) {
	return readCommand(br, unknown)
}

// readCommand lit une commande sous les limites l.
func readCommand(br *bufio.Reader, l limits) ([][]byte, error) {
	for {
		line, err := readLine(br, l.line)
		if err != nil {
			return nil, err // io.EOF ici = fermeture propre, avant le premier octet
		}
		if line == "" || line[0] != '*' {
			// Redis accepte aussi des commandes tapées à la main (« PING\r\n »), dites inline.
			// Les vrais clients envoient toujours des tableaux : c'est noté en « Plus tard ».
			return nil, protoErr("inline commands are not supported")
		}
		n, ok := parseInt(line[1:])
		if !ok || n > l.args {
			return nil, protoErr(l.refusal + " multibulk length")
		}
		if n <= 0 {
			continue // tableau vide ou « nul » : Redis l'ignore et attend la commande suivante
		}
		return readArgs(br, int(n), l)
	}
}

// readArgs lit les n bulk strings qui suivent l'en-tête « *n », sous les limites l.
func readArgs(br *bufio.Reader, n int, l limits) ([][]byte, error) {
	args := make([][]byte, 0, n) // n ≤ MaxArgs : la réservation reste petite
	total := 0
	for range n {
		line, err := readLine(br, l.line)
		if err != nil {
			return nil, unexpected(err)
		}
		if line == "" || line[0] != '$' {
			return nil, protoErr("expected '$', got '" + line[:min(1, len(line))] + "'")
		}
		size, ok := parseInt(line[1:])
		if !ok || size < 0 || size > l.bulk {
			return nil, protoErr(l.refusal + " bulk length")
		}
		// La limite par commande se vérifie à l'annonce, avant de lire les données.
		if total += int(size); total > MaxCommand {
			return nil, protoErr("command too big")
		}

		b, err := readBulk(br, int(size))
		if err != nil {
			return nil, unexpected(err)
		}
		// La taille annoncée dit où finit l'argument : juste après, il doit y avoir \r\n.
		// Peek regarde ces 2 octets sans les copier, Discard les consomme.
		end, err := br.Peek(2)
		if err != nil {
			return nil, unexpected(err)
		}
		if string(end) != "\r\n" {
			return nil, protoErr("expected CRLF")
		}
		br.Discard(2)
		args = append(args, b)
	}
	return args, nil
}

// readBulk lit size octets. La tranche rendue fait exactement size octets, sans réserve : le store garde
// celle d'une valeur telle quelle, et une place inutile échapperait au compte de maxmemory (V1.6).
//
// Le tampon commence petit et double au fur et à mesure que les octets arrivent. On ne réserve jamais
// d'un coup la taille annoncée : un client qui annonce 8 Mio sans rien envoyer ne coûte que firstRead.
func readBulk(br *bufio.Reader, size int) ([]byte, error) {
	b := make([]byte, min(size, firstRead))
	for n := 0; ; {
		// io.ReadFull remplit b[n:] en entier, ou rend une erreur.
		if _, err := io.ReadFull(br, b[n:]); err != nil {
			return nil, err
		}
		if n = len(b); n == size {
			return b, nil
		}
		bigger := make([]byte, min(size, 2*n))
		copy(bigger, b)
		b = bigger
	}
}

// readLine lit une ligne terminée par \r\n et la rend sans le \r\n.
// Un \n seul ou un \r seul est refusé : on est strict, comme pour le Serveur HTTP.
// Au-delà de limit octets sans fin de ligne, on s'arrête sans lire la suite.
func readLine(br *bufio.Reader, limit int) (string, error) {
	var sb strings.Builder
	for {
		c, err := br.ReadByte()
		if err != nil {
			if err == io.EOF && sb.Len() > 0 {
				return "", io.ErrUnexpectedEOF
			}
			return "", err
		}
		switch c {
		case '\n':
			return "", protoErr("expected CRLF")
		case '\r':
			next, err := br.ReadByte()
			if err != nil {
				return "", unexpected(err)
			}
			if next != '\n' {
				return "", protoErr("expected CRLF")
			}
			return sb.String(), nil
		}
		if sb.Len() == limit {
			return "", protoErr("line too long")
		}
		sb.WriteByte(c)
	}
}

// parseInt lit un entier écrit en décimal strict : un « - » facultatif, puis des chiffres.
// strconv.ParseInt seul accepterait aussi « +5 ». Un nombre trop grand pour un int64 est refusé
// par ParseInt (err != nil).
func parseInt(s string) (int64, bool) {
	digits := strings.TrimPrefix(s, "-")
	if digits == "" {
		return 0, false
	}
	for i := range len(digits) {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil
}

// unexpected : au milieu d'une commande, une fin de flux n'est pas une fermeture propre.
func unexpected(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}
