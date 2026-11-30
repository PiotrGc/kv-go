// Test de parseSize : les tailles de -maxmemory, avec les unités de Redis.
package main

import "testing"

func TestParseSize(t *testing.T) {
	bons := map[string]int64{
		"0":     0,
		"1000":  1000,
		"1k":    1000, // comme Redis : k = 1000, kb = 1024
		"1kb":   1024,
		"256mb": 256 << 20,
		"2m":    2_000_000,
		"1GB":   1 << 30, // les unités ne tiennent pas compte de la casse
		"3g":    3_000_000_000,
	}
	for s, want := range bons {
		if got, err := parseSize(s); err != nil || got != want {
			t.Errorf("parseSize(%q) = %d, %v ; attendu %d", s, got, err, want)
		}
	}
	for _, s := range []string{"", "mb", "-1mb", "1.5gb", "1tb", "10 mb", "99999999999gb"} {
		if _, err := parseSize(s); err == nil {
			t.Errorf("parseSize(%q) accepté, attendu une erreur", s)
		}
	}
}
