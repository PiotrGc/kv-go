// Package metrics : des métriques au format texte de Prometheus, écrites à la main (sans client_golang),
// et le mini serveur HTTP qui sert la page /metrics (http.go).
// Utilisé par : internal/server (commandes, clients), internal/store (clés expirées, refus OOM) et
// cmd/kv-go, qui sert la page sur un second port (option -metrics-addr).
// Repris de serveur-http v1.2 : deux dépôts indépendants, donc une copie plutôt qu'une dépendance.
// Ce fichier n'écrit que dans un io.Writer ; le réseau est dans http.go.
//
// Tout est sûr en parallèle : les valeurs sont des atomiques, et les familles à étiquettes ont un verrou.
// Un pointeur nil est accepté partout et ne compte rien : sans -metrics-addr, le serveur appelle les
// mêmes méthodes sur des métriques nil, sans un seul « if ».
//
// Le format (version 0.0.4) : https://prometheus.io/docs/instrumenting/exposition_formats/
package metrics

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ContentType : l'en-tête de la page /metrics, celui que Prometheus attend pour le format texte.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// DefBuckets : les bornes par défaut des histogrammes de durée, en secondes (celles de Prometheus).
// De 5 ms à 10 s : assez fin pour un fichier servi depuis le disque, assez large pour un gros téléchargement.
var DefBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}

// nomValide : la règle de Prometheus pour un nom de métrique ou d'étiquette.
// Accepte « serveur_http_requests_total », refuse « 1abc » (chiffre au début) et « a-b » (tiret).
var nomValide = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)

// Counter : un compteur qui ne fait que monter (requêtes, erreurs…). Prometheus calcule la pente
// avec rate() : une remise à zéro (redémarrage) est comprise, une baisse ne doit jamais arriver.
type Counter struct{ v atomic.Uint64 }

// Inc ajoute 1.
func (c *Counter) Inc() { c.Add(1) }

// Add ajoute n. Ne fait rien sur un compteur nil.
func (c *Counter) Add(n uint64) {
	if c == nil {
		return
	}
	c.v.Add(n)
}

// Value rend la valeur actuelle (0 pour un compteur nil). Sert surtout aux tests.
func (c *Counter) Value() uint64 {
	if c == nil {
		return 0
	}
	return c.v.Load()
}

// Gauge : une jauge, une valeur qui monte et descend (connexions ouvertes…).
type Gauge struct{ v atomic.Int64 }

// Inc ajoute 1, Dec retire 1.
func (g *Gauge) Inc() { g.Add(1) }
func (g *Gauge) Dec() { g.Add(-1) }

// Add ajoute n (négatif pour retirer). Ne fait rien sur une jauge nil.
func (g *Gauge) Add(n int64) {
	if g == nil {
		return
	}
	g.v.Add(n)
}

// Set remplace la valeur. Ne fait rien sur une jauge nil.
func (g *Gauge) Set(n int64) {
	if g == nil {
		return
	}
	g.v.Store(n)
}

// Value rend la valeur actuelle (0 pour une jauge nil).
func (g *Gauge) Value() int64 {
	if g == nil {
		return 0
	}
	return g.v.Load()
}

// CounterVec : une famille de compteurs, un par combinaison de valeurs d'étiquettes
// (par ex. method="GET", code="200"). Chaque combinaison est une « série » pour Prometheus.
// Attention : chaque valeur différente crée une série. Ne jamais y mettre une donnée venue du client
// (chemin, IP, clé) : un attaquant créerait des millions de séries, et ferait tomber Prometheus.
type CounterVec struct {
	etiquettes []string
	mu         sync.Mutex
	series     map[string]*serie // clé : les valeurs jointes par \xff, un octet qui n'apparaît pas en UTF-8
}

type serie struct {
	valeurs []string
	c       Counter
}

// With rend le compteur de cette combinaison de valeurs, en le créant au premier appel.
// Les valeurs sont dans l'ordre des étiquettes déclarées. Panique si leur nombre est faux : c'est un bug
// du programme, autant le voir au premier appel. Rend nil sur une famille nil.
func (v *CounterVec) With(valeurs ...string) *Counter {
	if v == nil {
		return nil
	}
	if len(valeurs) != len(v.etiquettes) {
		panic(fmt.Sprintf("metrics : %d valeur(s) pour %d étiquette(s)", len(valeurs), len(v.etiquettes)))
	}
	cle := strings.Join(valeurs, "\xff")
	v.mu.Lock()
	defer v.mu.Unlock()
	s, ok := v.series[cle]
	if !ok {
		s = &serie{valeurs: slices.Clone(valeurs)} // une copie : l'appelant peut réutiliser son tableau
		v.series[cle] = s
	}
	return &s.c
}

// Histogram : la répartition de valeurs (des durées, en secondes) dans des « seaux » à bornes fixes.
// Prometheus en tire des percentiles avec histogram_quantile(), par ex. le temps sous lequel passent
// 95 % des requêtes. Chaque Observe ne coûte que deux opérations atomiques, sans verrou.
type Histogram struct {
	bornes []float64       // bornes hautes, triées : un seau i contient les valeurs <= bornes[i]
	seaux  []atomic.Uint64 // len(bornes)+1 : le dernier compte ce qui dépasse toutes les bornes (+Inf)
	somme  atomic.Uint64   // la somme des valeurs, rangée sous forme de bits de float64 (voir Observe)
}

// Observe range une valeur. Ne fait rien sur un histogramme nil.
func (h *Histogram) Observe(v float64) {
	if h == nil {
		return
	}
	// SearchFloat64s rend le premier index i tel que bornes[i] >= v : exactement le seau « le ».
	h.seaux[sort.SearchFloat64s(h.bornes, v)].Add(1)
	// Il n'existe pas d'addition atomique sur les float64. On boucle donc avec une comparaison-échange :
	// on lit l'ancienne somme, on calcule la nouvelle, et on ne l'écrit que si personne ne l'a changée
	// entre-temps ; sinon on recommence. Sans verrou, et sans incrémentation perdue.
	for {
		ancien := h.somme.Load()
		nouveau := math.Float64bits(math.Float64frombits(ancien) + v)
		if h.somme.CompareAndSwap(ancien, nouveau) {
			return
		}
	}
}

// famille : une métrique enregistrée, et la façon d'écrire ses lignes.
type famille struct {
	nom, aide, genre string // genre : counter, gauge ou histogram (le « # TYPE »)
	ecrire           func(w *bufio.Writer, nom string)
}

// Registry : l'ensemble des métriques d'un programme, et l'écriture de la page /metrics.
// On enregistre tout au démarrage ; WriteText peut ensuite être appelé en parallèle des compteurs.
type Registry struct {
	mu       sync.Mutex
	familles []famille
	noms     map[string]bool
}

// NewRegistry crée un registre vide.
func NewRegistry() *Registry {
	return &Registry{noms: map[string]bool{}}
}

// ajouter enregistre une famille. Panique sur un nom invalide ou déjà pris : une erreur de programmation,
// visible au démarrage, plutôt qu'une page que Prometheus refuserait.
func (r *Registry) ajouter(f famille) {
	if !nomValide.MatchString(f.nom) {
		panic("metrics : nom invalide : " + f.nom)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.noms[f.nom] {
		panic("metrics : nom déjà enregistré : " + f.nom)
	}
	r.noms[f.nom] = true
	r.familles = append(r.familles, f)
}

// Counter enregistre et rend un compteur sans étiquette.
func (r *Registry) Counter(nom, aide string) *Counter {
	c := &Counter{}
	r.ajouter(famille{nom, aide, "counter", func(w *bufio.Writer, nom string) {
		fmt.Fprintf(w, "%s %d\n", nom, c.Value())
	}})
	return c
}

// CounterVec enregistre et rend une famille de compteurs avec ces étiquettes.
func (r *Registry) CounterVec(nom, aide string, etiquettes ...string) *CounterVec {
	for _, e := range etiquettes {
		// « le » est réservé aux bornes des histogrammes, et les noms commençant par __ à Prometheus.
		if !nomValide.MatchString(e) || e == "le" || strings.HasPrefix(e, "__") {
			panic("metrics : étiquette invalide : " + e)
		}
	}
	v := &CounterVec{etiquettes: etiquettes, series: map[string]*serie{}}
	r.ajouter(famille{nom, aide, "counter", func(w *bufio.Writer, nom string) {
		// Une copie de la liste sous le verrou, triée : une page stable d'un appel à l'autre, et le verrou
		// n'est pas tenu pendant l'écriture (qui peut être lente si Prometheus lit lentement).
		v.mu.Lock()
		series := make([]*serie, 0, len(v.series))
		for _, s := range v.series {
			series = append(series, s)
		}
		v.mu.Unlock()
		slices.SortFunc(series, func(a, b *serie) int { return slices.Compare(a.valeurs, b.valeurs) })
		for _, s := range series {
			w.WriteString(nom)
			w.WriteByte('{')
			for i, e := range etiquettes {
				if i > 0 {
					w.WriteByte(',')
				}
				fmt.Fprintf(w, `%s="%s"`, e, echapperEtiquette(s.valeurs[i]))
			}
			fmt.Fprintf(w, "} %d\n", s.c.Value())
		}
	}})
	return v
}

// Gauge enregistre et rend une jauge.
func (r *Registry) Gauge(nom, aide string) *Gauge {
	g := &Gauge{}
	r.ajouter(famille{nom, aide, "gauge", func(w *bufio.Writer, nom string) {
		fmt.Fprintf(w, "%s %d\n", nom, g.Value())
	}})
	return g
}

// GaugeFunc enregistre une jauge calculée au moment où Prometheus lit la page (mémoire, goroutines…).
// f est appelée pendant WriteText : elle doit être rapide, et sûre en parallèle.
func (r *Registry) GaugeFunc(nom, aide string, f func() float64) {
	r.ajouter(famille{nom, aide, "gauge", func(w *bufio.Writer, nom string) {
		fmt.Fprintf(w, "%s %s\n", nom, formatFloat(f()))
	}})
}

// Histogram enregistre et rend un histogramme. Les bornes doivent être strictement croissantes.
func (r *Registry) Histogram(nom, aide string, bornes []float64) *Histogram {
	if len(bornes) == 0 || !slices.IsSorted(bornes) || len(slices.Compact(slices.Clone(bornes))) != len(bornes) {
		panic("metrics : bornes d'histogramme vides, non triées ou en double : " + nom)
	}
	h := &Histogram{bornes: slices.Clone(bornes), seaux: make([]atomic.Uint64, len(bornes)+1)}
	r.ajouter(famille{nom, aide, "histogram", func(w *bufio.Writer, nom string) {
		// Prometheus attend des seaux CUMULÉS : le seau « le=1 » compte aussi tout ce qui est sous 0.1.
		// Le total (_count) est la somme des seaux lus ici, pas un compteur à part : ainsi le dernier seau
		// (+Inf) et _count sont toujours égaux, même si des Observe arrivent pendant l'écriture.
		var cumul uint64
		for i, b := range h.bornes {
			cumul += h.seaux[i].Load()
			fmt.Fprintf(w, "%s_bucket{le=\"%s\"} %d\n", nom, formatFloat(b), cumul)
		}
		cumul += h.seaux[len(h.bornes)].Load()
		fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n", nom, cumul)
		fmt.Fprintf(w, "%s_sum %s\n", nom, formatFloat(math.Float64frombits(h.somme.Load())))
		fmt.Fprintf(w, "%s_count %d\n", nom, cumul)
	}})
	return h
}

// RegisterRuntime ajoute les métriques du processus : l'heure de démarrage, le nombre de goroutines et la
// mémoire du tas. Ce sont les noms standard, que les tableaux de bord de Grafana connaissent déjà.
func (r *Registry) RegisterRuntime() {
	debut := float64(time.Now().UnixNano()) / 1e9
	r.GaugeFunc("process_start_time_seconds", "Heure de démarrage du processus (secondes depuis 1970).",
		func() float64 { return debut })
	r.GaugeFunc("go_goroutines", "Nombre de goroutines en cours.",
		func() float64 { return float64(runtime.NumGoroutine()) })
	r.GaugeFunc("go_memstats_heap_alloc_bytes", "Mémoire du tas utilisée (octets).", func() float64 {
		// ReadMemStats arrête le programme un très court instant : acceptable toutes les 15 s, pas plus.
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return float64(m.HeapAlloc)
	})
}

// WriteText écrit la page /metrics : pour chaque famille, « # HELP », « # TYPE », puis ses lignes.
func (r *Registry) WriteText(w io.Writer) error {
	r.mu.Lock()
	familles := slices.Clone(r.familles)
	r.mu.Unlock()
	bw := bufio.NewWriter(w) // un tampon : une seule écriture réseau au lieu d'une par ligne
	for _, f := range familles {
		fmt.Fprintf(bw, "# HELP %s %s\n", f.nom, echapperAide(f.aide))
		fmt.Fprintf(bw, "# TYPE %s %s\n", f.nom, f.genre)
		f.ecrire(bw, f.nom)
	}
	return bw.Flush()
}

// echapperAide : dans un « # HELP », seuls \ et le retour à la ligne sont échappés.
func echapperAide(s string) string {
	return strings.NewReplacer(`\`, `\\`, "\n", `\n`).Replace(s)
}

// echapperEtiquette : dans une valeur d'étiquette, \, " et le retour à la ligne sont échappés.
// Sans ça, une valeur contenant " fermerait la valeur trop tôt, et un retour à la ligne créerait une
// fausse ligne dans la page.
func echapperEtiquette(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s)
}

// formatFloat écrit un flottant comme Prometheus le lit : la forme la plus courte qui redonne exactement
// la même valeur (0.1, 1e+21), et +Inf, -Inf, NaN pour les valeurs spéciales.
func formatFloat(v float64) string {
	switch {
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case math.IsNaN(v):
		return "NaN"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}
