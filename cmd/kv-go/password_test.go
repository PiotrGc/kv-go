// Test de readPassword : ce qui est accepté, et ce qui est refusé sans citer le contenu.
package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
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

// TestMotDePasseJamaisIgnore : une option mal écrite ne doit jamais faire démarrer kv-go sans la protection
// demandée. Le vrai main tourne dans un autre processus (ce même binaire de test, avec KVGO_MAIN), car
// log.Fatal arrêterait le test.
func TestMotDePasseJamaisIgnore(t *testing.T) {
	if os.Getenv("KVGO_MAIN") != "" {
		os.Args = append(os.Args[:1], strings.Split(os.Getenv("KVGO_MAIN"), " ")...)
		main()
		return
	}
	for _, options := range []string{
		"-password-file=",                         // une variable vide dans un fichier Compose
		"-appendonly false -password-file absent", // Go arrête de lire les options à « false »
		"-password-file absent",
		"-cluster-nodes a:1,b:1,c:1 -cluster-id 1", // un cluster sans mot de passe
	} {
		ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
		// Le programme lancé est ce test lui-même, jamais une entrée extérieure.
		// nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMotDePasseJamaisIgnore$")
		cmd.Dir = t.TempDir() // le journal éventuel va là
		cmd.Env = append(os.Environ(), "KVGO_MAIN=-port 16479 "+options)
		out, err := cmd.CombinedOutput()
		if err == nil || strings.Contains(string(out), "écoute sur") {
			t.Errorf("%s : kv-go a démarré sans mot de passe (%v)\n%s", options, err, out)
		}
		stop()
	}
}
