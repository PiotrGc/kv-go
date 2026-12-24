// Tests du journal AOF : écrire, relire, un fichier coupé après un crash, un fichier abîmé.
package aof

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// args fabrique une commande à partir de chaînes.
func args(s ...string) [][]byte {
	out := make([][]byte, len(s))
	for i, a := range s {
		out[i] = []byte(a)
	}
	return out
}

// relire charge le journal et rend les commandes lues, chacune sous la forme « SET|a|1 ».
func relire(t *testing.T, path string) ([]string, bool) {
	t.Helper()
	var lues []string
	n, truncated, err := Load(path, func(a [][]byte) {
		parts := make([]string, len(a))
		for i, p := range a {
			parts[i] = string(p)
		}
		lues = append(lues, strings.Join(parts, "|"))
	})
	if err != nil {
		t.Fatalf("Load : %v", err)
	}
	if n != len(lues) {
		t.Fatalf("Load rend n = %d, mais a appelé apply %d fois", n, len(lues))
	}
	return lues, truncated
}

func TestEcrireRelire(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	for _, p := range []Policy{Always, EverySec, No} {
		a, err := Open(path, p)
		if err != nil {
			t.Fatal(err)
		}
		a.Append(args("SET", "clé", "a\r\nb"))
		if err := a.Close(); err != nil {
			t.Fatalf("Close : %v", err)
		}
	}
	// Trois ouvertures successives : le fichier grandit, il n'est jamais écrasé.
	lues, truncated := relire(t, path)
	if len(lues) != 3 || truncated || lues[0] != "SET|clé|a\r\nb" {
		t.Fatalf("relu %q (coupé : %v), attendu 3 fois la même commande", lues, truncated)
	}
}

// TestFichierAbsent : au tout premier lancement, il n'y a pas encore de journal. Ce n'est pas une erreur.
func TestFichierAbsent(t *testing.T) {
	lues, truncated := relire(t, filepath.Join(t.TempDir(), "absent.aof"))
	if len(lues) != 0 || truncated {
		t.Fatalf("relu %q d'un fichier qui n'existe pas", lues)
	}
}

// TestFichierCoupe : le serveur a planté au milieu de l'écriture de la dernière commande. Load rejoue
// tout le reste, signale la coupure, et raccourcit le fichier à la dernière commande complète.
// Sans ce raccourcissement, les prochaines commandes s'écriraient APRÈS le morceau cassé, et le
// journal deviendrait illisible au lancement suivant.
func TestFichierCoupe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	complet := "*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n"
	if err := os.WriteFile(path, []byte(complet+"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nval"), 0o600); err != nil {
		t.Fatal(err)
	}
	lues, truncated := relire(t, path)
	if len(lues) != 2 || !truncated {
		t.Fatalf("relu %q (coupé : %v), attendu 2 commandes et la coupure signalée", lues, truncated)
	}
	if b, _ := os.ReadFile(path); string(b) != complet {
		t.Fatalf("fichier après Load : %q, attendu raccourci à %q", b, complet)
	}

	// La suite s'écrit proprement derrière, et tout se relit.
	a, err := Open(path, Always)
	if err != nil {
		t.Fatal(err)
	}
	a.Append(args("INCR", "n"))
	a.Close()
	if lues, truncated := relire(t, path); len(lues) != 3 || truncated {
		t.Fatalf("après réparation : relu %q (coupé : %v), attendu 3 commandes", lues, truncated)
	}
}

// TestFichierAbime : des octets invalides AU MILIEU du journal (pas seulement à la fin) ne viennent
// pas d'un crash : le fichier a été abîmé. Load refuse, plutôt que de démarrer avec des données
// fausses ou de jeter silencieusement tout ce qui suit.
func TestFichierAbime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	os.WriteFile(path, []byte("*1\r\n$4\r\nPING\r\nn'importe quoi\r\n*1\r\n$4\r\nPING\r\n"), 0o600)
	_, _, err := Load(path, func([][]byte) {})
	// « *1\r\n$4\r\nPING\r\n » fait 4 + 4 + 6 = 14 octets : l'erreur est juste après.
	if err == nil || !strings.Contains(err.Error(), "14 octets") {
		t.Fatalf("erreur %v, attendu un refus qui donne l'endroit (après 14 octets)", err)
	}
	if b, _ := os.ReadFile(path); !strings.Contains(string(b), "n'importe quoi") {
		t.Fatal("Load a modifié un fichier abîmé : on ne touche pas aux données qu'on ne comprend pas")
	}
}

func TestParsePolicy(t *testing.T) {
	for s, want := range map[string]Policy{"always": Always, "everysec": EverySec, "no": No, "EVERYSEC": EverySec} {
		if p, err := ParsePolicy(s); err != nil || p != want {
			t.Errorf("ParsePolicy(%q) = %v, %v", s, p, err)
		}
	}
	if _, err := ParsePolicy("parfois"); err == nil {
		t.Error("ParsePolicy(parfois) accepté")
	}
}

// TestCoupeRateePuisRefaite : l'écriture rate ET le morceau écrit ne peut pas être retiré tout de
// suite. Il doit l'être avant l'écriture suivante, sinon celle-ci irait derrière le morceau cassé.
func TestCoupeRateePuisRefaite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	a, err := Open(path, No)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Append(args("INCR", "n")); err != nil {
		t.Fatal(err)
	}
	// Un fichier ouvert en lecture seule refuse vraiment l'écriture et la coupe.
	bon := a.f
	if a.f, err = os.Open(path); err != nil {
		t.Fatal(err)
	}
	if err := a.Append(args("INCR", "refusee")); err == nil {
		t.Fatal("Append sur un fichier en lecture seule : aucune erreur")
	}
	a.f.Close()
	a.f = bon
	bon.WriteString("*2\r\n$4\r\nIN") // le morceau que laisserait un disque plein

	if err := a.Append(args("INCR", "n")); err != nil {
		t.Fatalf("le disque remarche, mais Append rend %v", err)
	}
	a.Close()
	if lues, truncated := relire(t, path); len(lues) != 2 || truncated || lues[1] != "INCR|n" {
		t.Fatalf("relu %q (coupé : %v), attendu 2 fois INCR|n", lues, truncated)
	}
}

// TestFsyncRateDefinitif : après un fsync raté, plus rien n'est accepté, même si le disque a l'air de
// remarcher : des octets annoncés comme écrits sont peut-être déjà perdus.
func TestFsyncRateDefinitif(t *testing.T) {
	a, err := Open(filepath.Join(t.TempDir(), "appendonly.aof"), Always)
	if err != nil {
		t.Fatal(err)
	}
	// Un tube accepte l'écriture mais refuse vraiment fsync.
	bon := a.f
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	a.f = w
	if err := a.Append(args("INCR", "n")); err == nil {
		t.Fatal("fsync raté : Append ne rend aucune erreur")
	}
	w.Close()
	a.f = bon
	if err := a.Append(args("INCR", "n")); err == nil {
		t.Fatal("Append accepté après un fsync raté")
	}
	if failed, _ := a.State(); !failed {
		t.Error("State ne signale pas un fsync raté")
	}
	if err := a.Close(); err == nil {
		t.Fatal("Close ne rend pas l'erreur du fsync raté")
	}
}
