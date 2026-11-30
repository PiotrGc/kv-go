// Tests d'intégration des commandes d'expiration (V0.3) : SET avec EX/PX/NX/XX, EXPIRE, PEXPIRE,
// TTL, PTTL, PERSIST et DBSIZE, avec une fausse horloge.
package server

import (
	"sync"
	"testing"
	"time"

	"github.com/PiotrGc/kv-go/internal/store"
)

// fausseHeure : une heure qu'on avance à la main.
type fausseHeure struct {
	mu sync.Mutex
	t  time.Time
}

func (f *fausseHeure) Now() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.t }
func (f *fausseHeure) avancer(d time.Duration) {
	f.mu.Lock()
	f.t = f.t.Add(d)
	f.mu.Unlock()
}

func TestCommandesExpiration(t *testing.T) {
	h := &fausseHeure{t: time.Unix(1_000_000, 0)}
	db := store.New()
	db.Now = h.Now
	c := connecter(t, lancer(t, &Server{DB: db}))

	const (
		syntaxe   = "-ERR syntax error\r\n"
		nonEntier = "-ERR value is not an integer or out of range\r\n"
		rien      = "$-1\r\n"
	)
	etapes := []struct {
		nom, req, attendu string
		avance            time.Duration // temps qui passe APRÈS cette étape
	}{
		{"TTL absente", cmd("TTL", "a"), ":-2\r\n", 0},
		{"DBSIZE vide", cmd("DBSIZE"), ":0\r\n", 0},
		{"SET EX", cmd("SET", "a", "v", "EX", "10"), "+OK\r\n", 0},
		// Plus loin, DBSIZE dépendrait du passage du ménage actif : une clé expirée compte tant
		// qu'elle n'est pas supprimée (comme chez Redis). Ici, rien n'a encore expiré.
		{"DBSIZE", cmd("DBSIZE"), ":1\r\n", 0},
		{"TTL", cmd("TTL", "a"), ":10\r\n", 0},
		{"PTTL", cmd("PTTL", "a"), ":10000\r\n", 2500 * time.Millisecond},
		// 7,5 s restantes : TTL arrondit au plus proche, comme Redis ((ms + 500) / 1000).
		{"TTL arrondi", cmd("TTL", "a"), ":8\r\n", 0},
		{"PTTL après 2,5 s", cmd("PTTL", "a"), ":7500\r\n", 7500 * time.Millisecond},
		{"GET expirée", cmd("GET", "a"), rien, 0},
		{"TTL expirée", cmd("TTL", "a"), ":-2\r\n", 0},

		{"SET px", cmd("set", "b", "v", "px", "1500"), "+OK\r\n", 0},
		{"PTTL px", cmd("PTTL", "b"), ":1500\r\n", 0},
		{"PERSIST", cmd("PERSIST", "b"), ":1\r\n", 0},
		{"PERSIST sans échéance", cmd("PERSIST", "b"), ":0\r\n", 0},
		{"TTL sans échéance", cmd("TTL", "b"), ":-1\r\n", 0},
		{"EXPIRE", cmd("EXPIRE", "b", "100"), ":1\r\n", 0},
		{"PEXPIRE", cmd("PEXPIRE", "b", "2000"), ":1\r\n", 0},
		{"PTTL après PEXPIRE", cmd("PTTL", "b"), ":2000\r\n", 0},
		{"EXPIRE absente", cmd("EXPIRE", "zz", "10"), ":0\r\n", 0},
		{"EXPIRE négatif supprime", cmd("EXPIRE", "b", "-1"), ":1\r\n", 0},
		{"GET après EXPIRE négatif", cmd("GET", "b"), rien, 0},

		{"SET NX absente", cmd("SET", "c", "1", "NX"), "+OK\r\n", 0},
		{"SET NX existante", cmd("SET", "c", "2", "NX"), rien, 0},
		{"SET XX existante", cmd("SET", "c", "3", "XX"), "+OK\r\n", 0},
		{"SET XX absente", cmd("SET", "d", "1", "XX"), rien, 0},
		{"GET après NX/XX", cmd("GET", "c"), "$1\r\n3\r\n", 0},

		{"SET NX XX", cmd("SET", "c", "1", "NX", "XX"), syntaxe, 0},
		{"SET EX et PX", cmd("SET", "c", "1", "EX", "1", "PX", "1"), syntaxe, 0},
		{"SET EX sans valeur", cmd("SET", "c", "1", "EX"), syntaxe, 0},
		{"SET option inconnue", cmd("SET", "c", "1", "NIMP"), syntaxe, 0},
		{"SET EX 0", cmd("SET", "c", "1", "EX", "0"), "-ERR invalid expire time in 'set' command\r\n", 0},
		{"SET EX négatif", cmd("SET", "c", "1", "EX", "-5"), "-ERR invalid expire time in 'set' command\r\n", 0},
		{"SET EX énorme", cmd("SET", "c", "1", "EX", "9223372036854775807"), "-ERR invalid expire time in 'set' command\r\n", 0},
		{"SET EX pas entier", cmd("SET", "c", "1", "EX", "dix"), nonEntier, 0},
		{"EXPIRE pas entier", cmd("EXPIRE", "c", "1.5"), nonEntier, 0},
		{"EXPIRE énorme", cmd("EXPIRE", "c", "9223372036854775807"), "-ERR invalid expire time in 'expire' command\r\n", 0},
		{"EXPIRE option", cmd("EXPIRE", "c", "10", "NX"), "-ERR Unsupported option NX\r\n", 0},
		{"GET après les refus", cmd("GET", "c"), "$1\r\n3\r\n", 0},
	}
	for _, e := range etapes {
		t.Run(e.nom, func(t *testing.T) { echanger(t, c, e.req, e.attendu) })
		h.avancer(e.avance)
	}
}

// TestMenageActifServeur : le serveur lance bien le ménage actif. Une clé posée avec PX 50 et jamais
// relue disparaît de DBSIZE (qui compte aussi les clés expirées pas encore supprimées).
func TestMenageActifServeur(t *testing.T) {
	c := connecter(t, lancer(t, &Server{}))
	echanger(t, c, cmd("SET", "k", "v", "PX", "50"), "+OK\r\n")
	time.Sleep(500 * time.Millisecond)
	echanger(t, c, cmd("DBSIZE"), ":0\r\n")
}
