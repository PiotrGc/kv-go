// Les métriques du serveur : commandes par type, clients connectés et refusés, et les jauges du store
// (clés, mémoire) calculées au moment où Prometheus lit la page.
// Utilisé par : server.go (qui compte aux endroits où il traite déjà les clients et les commandes) et
// cmd/kv-go (qui crée les métriques avec -metrics-addr). Le rejeu du journal AOF passe par execute et
// non par handleConn : il n'est donc pas compté, et un redémarrage ne fausse pas les compteurs.
// Aucune clé, aucune valeur, aucune IP dans les étiquettes : seulement le nom d'une commande connue.
package server

import (
	"strings"

	"github.com/PiotrGc/kv-go/internal/aof"
	"github.com/PiotrGc/kv-go/internal/metrics"
	"github.com/PiotrGc/kv-go/internal/store"
)

// Metrics regroupe les métriques du serveur. Un *Metrics nil ne compte rien (sans -metrics-addr).
type Metrics struct {
	commandes *metrics.CounterVec // {command}
	connectes *metrics.Gauge
	refuses   *metrics.Counter
	auths     *metrics.Counter
}

// NewMetrics enregistre les métriques du serveur et du store db dans r. À appeler avant Serve, et
// après le rejeu du journal (Replay modifie db.MaxMemory pendant le rejeu).
func NewMetrics(r *metrics.Registry, db *store.Store) *Metrics {
	m := &Metrics{
		commandes: r.CounterVec("kv_go_commands_total",
			"Commandes reçues, par nom (en minuscules, « unknown » pour une commande inconnue).", "command"),
		connectes: r.Gauge("kv_go_clients_connected", "Clients connectés."),
		refuses: r.Counter("kv_go_clients_rejected_total",
			"Clients refusés parce que max-clients était atteint."),
		auths: r.Counter("kv_go_auth_failures_total",
			"Mots de passe refusés (commande AUTH)."),
	}
	r.GaugeFunc("kv_go_keys", "Clés en mémoire, y compris les clés expirées pas encore supprimées.",
		func() float64 { return float64(db.Len()) })
	r.GaugeFunc("kv_go_memory_used_bytes", "Octets comptés pour la limite maxmemory (le used_memory de INFO).",
		func() float64 { return float64(db.Used()) })
	r.GaugeFunc("kv_go_memory_max_bytes", "La limite maxmemory en octets (0 = sans limite).",
		func() float64 { return float64(db.MaxMemory) })
	db.Expired = r.Counter("kv_go_expired_keys_total", "Clés supprimées parce qu'elles avaient expiré.")
	db.OOMRejections = r.Counter("kv_go_oom_rejections_total",
		"Écritures refusées parce que maxmemory serait dépassée.")
	db.Evicted = r.Counter("kv_go_evicted_keys_total",
		"Clés effacées pour faire de la place (-maxmemory-policy allkeys-lru).")
	return m
}

// JournalMetrics enregistre l'état du journal dans r (V1.4). Sans elles, un disque plein ne se voyait que
// dans les logs : kv-go répond encore à PING et aux lectures, donc Prometheus le croyait en bonne santé.
func JournalMetrics(r *metrics.Registry, journal *aof.AOF) {
	r.GaugeFunc("kv_go_aof_write_failed", "1 si la dernière écriture du journal a raté (les écritures des clients sont refusées), sinon 0.",
		func() float64 {
			if failed, _ := journal.State(); failed {
				return 1
			}
			return 0
		})
	r.GaugeFunc("kv_go_aof_size_bytes", "Taille du journal (AOF) en octets.", func() float64 {
		_, size := journal.State()
		return float64(size)
	})
}

// commande compte une commande reçue. Une commande inconnue compte dans « unknown », sans son nom :
// un client ne peut pas créer une série par nom inventé.
func (m *Metrics) commande(nom []byte) {
	if m == nil {
		return
	}
	n := strings.ToUpper(string(nom))
	if _, ok := commands[n]; !ok {
		m.commandes.With("unknown").Inc()
		return
	}
	m.commandes.With(strings.ToLower(n)).Inc()
}

func (m *Metrics) connexion(delta int64) {
	if m == nil {
		return
	}
	m.connectes.Add(delta)
}

func (m *Metrics) refus() {
	if m == nil {
		return
	}
	m.refuses.Inc()
}

func (m *Metrics) authRatee() {
	if m == nil {
		return
	}
	m.auths.Inc()
}
