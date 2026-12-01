// Test de listenAddr : l'adresse d'écoute de -bind.
package main

import "testing"

// TestAdresseEcoute : -bind accepte une adresse IP (v4 ou v6), et rien d'autre. Un nom comme
// « localhost » est refusé : selon la machine, il peut désigner une autre adresse que celle qu'on croit.
func TestAdresseEcoute(t *testing.T) {
	bons := map[string]string{
		"127.0.0.1": "127.0.0.1:6380", // le défaut : ce PC seulement
		"0.0.0.0":   "0.0.0.0:6380",   // toutes les interfaces : dans un conteneur
		"::1":       "[::1]:6380",     // IPv6 entre crochets, sinon on confond les « : »
	}
	for bind, attendu := range bons {
		if got, err := listenAddr(bind, 6380); err != nil || got != attendu {
			t.Errorf("listenAddr(%q) = %q, %v ; attendu %q", bind, got, err, attendu)
		}
	}
	for _, bind := range []string{"", "localhost", "127.0.0.1:6380", "256.0.0.1", " 127.0.0.1"} {
		if got, err := listenAddr(bind, 6380); err == nil {
			t.Errorf("listenAddr(%q) accepté : %q", bind, got)
		}
	}
}
