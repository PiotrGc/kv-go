// Tests de la lecture des commandes RESP (ReadCommand) : les cas valides, les refus, les coupures
// et les limites de taille.
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"
	"testing"
)

// lire lit une commande depuis une chaîne.
func lire(s string) ([][]byte, error) {
	return ReadCommand(NewReader(strings.NewReader(s)))
}

// texte transforme les arguments en chaînes, plus lisibles dans les messages d'échec.
func texte(args [][]byte) []string {
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = string(a)
	}
	return out
}

func TestReadCommandValide(t *testing.T) {
	cas := []struct {
		nom, entree string
		attendu     []string
	}{
		{"PING", "*1\r\n$4\r\nPING\r\n", []string{"PING"}},
		// « clé » fait 4 octets en UTF-8 (é = 2 octets) : la taille annoncée compte des octets, pas des lettres.
		{"taille en octets", "*2\r\n$3\r\nGET\r\n$4\r\nclé\r\n", []string{"GET", "clé"}},
		{"argument vide", "*2\r\n$4\r\nECHO\r\n$0\r\n\r\n", []string{"ECHO", ""}},
		// Un bulk string est binaire : il peut contenir \r\n, c'est sa taille qui dit où il finit.
		{"CRLF dans un argument", "*2\r\n$4\r\nECHO\r\n$4\r\na\r\nb\r\n", []string{"ECHO", "a\r\nb"}},
		// Redis ignore les tableaux vides ou négatifs et passe à la commande suivante.
		{"tableaux vides sautés", "*0\r\n*-1\r\n*1\r\n$4\r\nPING\r\n", []string{"PING"}},
	}
	for _, c := range cas {
		t.Run(c.nom, func(t *testing.T) {
			args, err := lire(c.entree)
			if err != nil {
				t.Fatalf("erreur inattendue : %v", err)
			}
			if got := texte(args); strings.Join(got, "|") != strings.Join(c.attendu, "|") || len(got) != len(c.attendu) {
				t.Fatalf("lu %q, attendu %q", got, c.attendu)
			}
		})
	}
}

// TestReadCommandALaSuite : deux commandes envoyées d'un coup (pipelining) se lisent l'une après
// l'autre avec le même lecteur.
func TestReadCommandALaSuite(t *testing.T) {
	br := NewReader(strings.NewReader("*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n"))
	for _, attendu := range []string{"PING", "ECHO|hi"} {
		args, err := ReadCommand(br)
		if err != nil || strings.Join(texte(args), "|") != attendu {
			t.Fatalf("lu %q (%v), attendu %q", texte(args), err, attendu)
		}
	}
	if _, err := ReadCommand(br); err != io.EOF {
		t.Fatalf("après la dernière commande : %v, attendu io.EOF", err)
	}
}

func TestReadCommandRefus(t *testing.T) {
	cas := []struct{ nom, entree, message string }{
		{"commande inline", "PING\r\n", "inline commands are not supported"},
		{"type inconnu à la place de $", "*1\r\n:4\r\nPING\r\n", "expected '$', got ':'"},
		{"nombre non numérique", "*x\r\n", "invalid multibulk length"},
		{"nombre vide", "*\r\n", "invalid multibulk length"},
		{"nombre avec +", "*+1\r\n", "invalid multibulk length"},
		{"nombre avec espace", "* 1\r\n", "invalid multibulk length"},
		{"trop d'arguments", "*1025\r\n", "invalid multibulk length"},
		{"taille négative", "*1\r\n$-1\r\n", "invalid bulk length"},
		{"taille non numérique", "*1\r\n$x\r\n", "invalid bulk length"},
		{"taille avec +", "*1\r\n$+4\r\nPING\r\n", "invalid bulk length"},
		{"argument trop gros", "*1\r\n$8388609\r\n", "invalid bulk length"},
		{"LF seul", "*1\n$4\r\nPING\r\n", "expected CRLF"},
		// Pas de \n plus loin dans l'en-tête : sinon c'est lui qui déclencherait l'erreur, et le test
		// passerait même si le CR seul était accepté (trouvé par une mutation).
		{"CR seul", "*1\r$4\r\nPING\r\n", "expected CRLF"},
		// Taille annoncée 2, mais 4 octets envoyés : après 2 octets, on attend \r\n et on trouve « NG ».
		{"argument plus long qu'annoncé", "*1\r\n$2\r\nPING\r\n", "expected CRLF"},
	}
	for _, c := range cas {
		t.Run(c.nom, func(t *testing.T) {
			_, err := lire(c.entree)
			var pe *ProtocolError
			if !errors.As(err, &pe) {
				t.Fatalf("erreur %v (%T), attendu une *ProtocolError", err, err)
			}
			if pe.Error() != "Protocol error: "+c.message {
				t.Fatalf("message %q, attendu %q", pe.Error(), "Protocol error: "+c.message)
			}
		})
	}
}

// TestReadCommandCoupee : le client part au milieu d'une commande. Il n'y a plus personne à qui
// répondre : ce n'est pas une erreur de protocole, c'est io.ErrUnexpectedEOF.
// Les cas « à la limite » vérifient aussi que la limite elle-même est acceptée : l'en-tête passe,
// et c'est seulement la fin du flux qui arrête la lecture.
func TestReadCommandCoupee(t *testing.T) {
	cas := []struct{ nom, entree string }{
		{"au milieu d'un nombre", "*1"},
		{"au milieu d'un argument", "*1\r\n$4\r\nPI"},
		{"argument plus court qu'annoncé", "*1\r\n$6\r\nPING\r\n"},
		{"avant le CRLF final", "*1\r\n$4\r\nPING"},
		{"1024 arguments, la limite", "*1024\r\n"},
		{"8 Mio, la limite", "*1\r\n$8388608\r\n"},
	}
	for _, c := range cas {
		t.Run(c.nom, func(t *testing.T) {
			if _, err := lire(c.entree); err != io.ErrUnexpectedEOF {
				t.Fatalf("erreur %v, attendu io.ErrUnexpectedEOF", err)
			}
		})
	}
	if _, err := lire(""); err != io.EOF {
		t.Fatalf("flux vide : %v, attendu io.EOF (fermeture propre)", err)
	}
}

// TestReadCommandTropGrosse : 3 arguments de 8 Mio chacun respectent la limite par argument, mais
// pas la limite par commande (16 Mio). Le refus arrive à l'en-tête du 3e, avant de lire ses données.
func TestReadCommandTropGrosse(t *testing.T) {
	gros := strings.Repeat("a", MaxBulk)
	entree := "*3\r\n$8388608\r\n" + gros + "\r\n$8388608\r\n" + gros + "\r\n$8388608\r\n"
	_, err := lire(entree)
	var pe *ProtocolError
	if !errors.As(err, &pe) || pe.Msg != "command too big" {
		t.Fatalf("erreur %v, attendu « command too big »", err)
	}
}

// compteur compte les octets lus dans un flux.
type compteur struct {
	r io.Reader
	n int
}

func (c *compteur) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}

// TestLigneTropLongue : 10 Mo de chiffres sans fin de ligne. Le lecteur doit s'arrêter peu après
// MaxLine octets, sans lire (ni garder en mémoire) tout le reste.
func TestLigneTropLongue(t *testing.T) {
	src := &compteur{r: strings.NewReader("*" + strings.Repeat("1", 10<<20))}
	_, err := ReadCommand(bufio.NewReaderSize(src, 4096))
	var pe *ProtocolError
	if !errors.As(err, &pe) || pe.Msg != "line too long" {
		t.Fatalf("erreur %v, attendu « line too long »", err)
	}
	if src.n > MaxLine+4096 {
		t.Fatalf("%d octets lus pour refuser la ligne, attendu au plus %d", src.n, MaxLine+4096)
	}
}

// TestAnnonceSansEnvoi : un client annonce 8 Mio et n'envoie presque rien. Le parser ne doit réserver
// qu'en proportion de ce qui est vraiment arrivé, sinon 1000 clients coûteraient 8 Gio.
func TestAnnonceSansEnvoi(t *testing.T) {
	for _, recu := range []int{0, 100, 100_000} {
		req := "*1\r\n$8388608\r\n" + strings.Repeat("a", recu)
		br := NewReader(strings.NewReader(req))
		var avant, apres runtime.MemStats
		runtime.ReadMemStats(&avant)
		_, err := ReadCommand(br)
		runtime.ReadMemStats(&apres)
		if err != io.ErrUnexpectedEOF {
			t.Fatalf("%d octets reçus sur 8 Mio : erreur %v, attendu %v", recu, err, io.ErrUnexpectedEOF)
		}
		// TotalAlloc compte tout ce qui a été réservé, même déjà rendu : les agrandissements successifs
		// (4 + 8 + 16… Kio) font au plus 4 fois ce qui est arrivé.
		if reserve := apres.TotalAlloc - avant.TotalAlloc; reserve > uint64(16<<10+4*recu) {
			t.Errorf("%d octets reçus sur 8 Mio annoncés : %d octets réservés", recu, reserve)
		}
	}
}

// TestArgumentSansReserve : un argument rendu par le parser ne garde pas de place inutile, car le store
// conserve cette tranche telle quelle.
func TestArgumentSansReserve(t *testing.T) {
	for _, taille := range []int{0, 1, 3, 40, 511, 4095, 4096, 4097, 8192, 8193, 100_000, 1 << 20, MaxBulk} {
		val := strings.Repeat("a", taille-min(taille, 1)) + strings.Repeat("z", min(taille, 1))
		args, err := ReadCommand(NewReader(strings.NewReader(fmt.Sprintf("*1\r\n$%d\r\n%s\r\n", taille, val))))
		if err != nil || string(args[0]) != val {
			t.Fatalf("argument de %d octets mal relu (erreur %v)", taille, err)
		}
		if cap(args[0]) != taille {
			t.Errorf("argument de %d octets : %d octets réservés", taille, cap(args[0]))
		}
	}
}
