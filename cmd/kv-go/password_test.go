// Test de readPassword : ce qui est accepté, et ce qui est refusé sans citer le contenu.
package main

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestReadPassword(t *testing.T) {
	f := filepath.Join(t.TempDir(), "mdp")
	lire := func(contenu string) (string, error) {
		if err := os.WriteFile(f, []byte(contenu), 0o600); err != nil {
			t.Fatal(err)
		}
		return readPassword(f)
	}
	for _, c := range []string{"douze-signes", "douze-signes\n", "douze-signes\r\n"} {
		if got, err := lire(c); err != nil || got != "douze-signes" {
			t.Errorf("%q : %q, %v", c, got, err)
		}
	}
	if got, err := lire(" espaces gardés \n"); err != nil || got != " espaces gardés " {
		t.Errorf("espaces : %q, %v", got, err)
	}
	for _, c := range []string{"", "\n", "onze-signes", "éééééé", "douze-signes\nencore", strings.Repeat("a", 1025)} {
		if _, err := lire(c); err == nil || (len(c) > 1 && strings.Contains(err.Error(), c[:5])) {
			t.Errorf("%.20q : %v, attendu un refus qui ne cite pas le contenu", c, err)
		}
	}
	if _, err := readPassword(f + "-absent"); err == nil {
		t.Error("fichier absent accepté : kv-go démarrerait sans mot de passe")
	}
	if runtime.GOOS != "windows" {
		lire("douze-signes")
		os.Chmod(f, 0o622)
		if _, err := readPassword(f); err == nil {
			t.Error("fichier modifiable par d'autres accepté")
		}
	}
}
