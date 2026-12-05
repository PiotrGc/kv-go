// Tests du paquet metrics : les valeurs (en parallèle), le format texte de Prometheus à l'octet près,
// l'échappement, et les erreurs de programmation refusées au démarrage.
package metrics

import (
	"strings"
	"sync"
	"testing"
)

// texte rend la page /metrics d'un registre, ou fait échouer le test.
func texte(t *testing.T, r *Registry) string {
	t.Helper()
	var sb strings.Builder
	if err := r.WriteText(&sb); err != nil {
		t.Fatal(err)
	}
	return sb.String()
}

// Le format exact attendu par Prometheus : HELP, TYPE, puis une ligne par série. Les familles sortent
// dans l'ordre d'enregistrement, et les séries d'une famille à étiquettes dans l'ordre de leurs valeurs.
func TestFormatTexte(t *testing.T) {
	r := NewRegistry()
	r.Counter("app_demarrages_total", "Nombre de démarrages.").Inc()
	req := r.CounterVec("app_requetes_total", "Requêtes traitées.", "method", "code")
	req.With("GET", "200").Add(3)
	req.With("GET", "404").Inc()
	req.With("HEAD", "200").Inc()
	g := r.Gauge("app_connexions", "Connexions ouvertes.")
	g.Add(5)
	g.Dec()
	r.GaugeFunc("app_temperature", "Une valeur calculée à la demande.", func() float64 { return 21.5 })
	h := r.Histogram("app_duree_secondes", "Durée des requêtes.", []float64{0.1, 1})
	for _, v := range []float64{0.25, 0.5, 3} { // des valeurs exactes en binaire : la somme vaut 3.75
		h.Observe(v)
	}

	attendu := `# HELP app_demarrages_total Nombre de démarrages.
# TYPE app_demarrages_total counter
app_demarrages_total 1
# HELP app_requetes_total Requêtes traitées.
# TYPE app_requetes_total counter
app_requetes_total{method="GET",code="200"} 3
app_requetes_total{method="GET",code="404"} 1
app_requetes_total{method="HEAD",code="200"} 1
# HELP app_connexions Connexions ouvertes.
# TYPE app_connexions gauge
app_connexions 4
# HELP app_temperature Une valeur calculée à la demande.
# TYPE app_temperature gauge
app_temperature 21.5
# HELP app_duree_secondes Durée des requêtes.
# TYPE app_duree_secondes histogram
app_duree_secondes_bucket{le="0.1"} 0
app_duree_secondes_bucket{le="1"} 2
app_duree_secondes_bucket{le="+Inf"} 3
app_duree_secondes_sum 3.75
app_duree_secondes_count 3
`
	if got := texte(t, r); got != attendu {
		t.Errorf("format :\n%s\n--- attendu ---\n%s", got, attendu)
	}
}

// Une valeur égale à une borne compte dans ce seau : « le » veut dire « inférieur ou égal ».
func TestBorneInclusive(t *testing.T) {
	r := NewRegistry()
	h := r.Histogram("d", "d", []float64{1, 2})
	h.Observe(1)
	h.Observe(2)
	if got := texte(t, r); !strings.Contains(got, `d_bucket{le="1"} 1`) || !strings.Contains(got, `d_bucket{le="2"} 2`) {
		t.Errorf("bornes non inclusives :\n%s", got)
	}
}

// 50 goroutines qui comptent en même temps : aucune incrémentation perdue (et -race ne trouve rien).
func TestCompteursEnParallele(t *testing.T) {
	r := NewRegistry()
	c := r.Counter("c", "c")
	v := r.CounterVec("v", "v", "code")
	g := r.Gauge("g", "g")
	h := r.Histogram("h", "h", DefBuckets)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				c.Inc()
				v.With("200").Inc()
				g.Inc()
				h.Observe(0.01)
			}
		}()
	}
	wg.Wait()
	got := texte(t, r)
	for _, ligne := range []string{"c 50000", `v{code="200"} 50000`, "g 50000", "h_count 50000"} {
		if !strings.Contains(got, ligne+"\n") {
			t.Errorf("ligne %q absente :\n%s", ligne, got)
		}
	}
}

// Un pointeur nil ne compte rien et ne plante pas : sans -metrics-addr, le serveur appelle les mêmes
// méthodes sur des métriques nil, sans un seul « if ».
func TestNilNeCompteRien(t *testing.T) {
	var c *Counter
	var g *Gauge
	var v *CounterVec
	var h *Histogram
	c.Inc()
	c.Add(2)
	g.Inc()
	g.Dec()
	g.Set(3)
	v.With("a").Inc()
	h.Observe(1)
	if c.Value() != 0 || g.Value() != 0 {
		t.Error("une métrique nil doit valoir 0")
	}
}

// Les valeurs d'étiquettes et les textes d'aide sont échappés : un \ ou un " venu de l'extérieur ne doit
// pas pouvoir casser une ligne, et un retour à la ligne ne doit pas pouvoir en ajouter une fausse.
func TestEchappement(t *testing.T) {
	r := NewRegistry()
	r.CounterVec("e_total", "aide sur\ndeux lignes \\ fin", "valeur").With("a\"b\\c\nd").Inc()
	got := texte(t, r)
	if !strings.Contains(got, "# HELP e_total aide sur\\ndeux lignes \\\\ fin\n") {
		t.Errorf("aide mal échappée :\n%s", got)
	}
	if !strings.Contains(got, `e_total{valeur="a\"b\\c\nd"} 1`+"\n") {
		t.Errorf("étiquette mal échappée :\n%s", got)
	}
}

// Les erreurs de programmation (nom invalide, nom en double, mauvais nombre d'étiquettes) font paniquer
// tout de suite, au démarrage, plutôt que de produire une page que Prometheus refuserait.
func TestErreursDeProgrammation(t *testing.T) {
	cas := map[string]func(){
		"nom invalide":   func() { NewRegistry().Counter("1abc", "x") },
		"nom avec tiret": func() { NewRegistry().Counter("a-b", "x") },
		"étiquette le":   func() { NewRegistry().CounterVec("a", "x", "le") },
		"doublon": func() {
			r := NewRegistry()
			r.Counter("a", "x")
			r.Gauge("a", "x")
		},
		"bornes non triées": func() { NewRegistry().Histogram("a", "x", []float64{2, 1}) },
		"trop de valeurs":   func() { NewRegistry().CounterVec("a", "x", "un").With("1", "2") },
	}
	for nom, f := range cas {
		t.Run(nom, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("aurait dû paniquer")
				}
			}()
			f()
		})
	}
}

// Les valeurs spéciales des flottants s'écrivent comme Prometheus les lit.
func TestFlottantsSpeciaux(t *testing.T) {
	for v, attendu := range map[float64]string{0: "0", 1e21: "1e+21", 0.001: "0.001", -2.5: "-2.5"} {
		if got := formatFloat(v); got != attendu {
			t.Errorf("formatFloat(%v) = %q, attendu %q", v, got, attendu)
		}
	}
}
