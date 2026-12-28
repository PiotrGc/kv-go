// Lecture du mot de passe dans un fichier (option -password-file). Jamais en argument : la liste des
// processus (ps) montre les arguments à tous les comptes de la machine.
package main

import (
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"unicode/utf8"
)

const (
	minPassword     = 12   // caractères : rien ne ralentit les essais, un mot de passe court serait trouvé
	maxPasswordFile = 1024 // au-delà, c'est le mauvais fichier
)

// readPassword lit le mot de passe : une seule ligne, sans le saut de ligne final (LF ou CRLF). Même règles
// que serveur-http : refuse un fichier modifiable par d'autres, vide, trop court ou de plusieurs lignes.
func readPassword(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	info, err := f.Stat() // le fichier déjà ouvert, pas le chemin : c'est bien lui qu'on va lire
	if err != nil {
		return "", err
	}
	// Qui peut écrire dans ce fichier choisit le mot de passe. La lecture par d'autres reste permise : dans un
	// conteneur, kv-go n'est pas le propriétaire du fichier. Windows n'a pas ces droits (toujours 0666).
	if runtime.GOOS != "windows" && info.Mode().Perm()&0o022 != 0 {
		return "", fmt.Errorf("%s est modifiable par d'autres comptes : chmod go-w", path)
	}
	b, err := io.ReadAll(io.LimitReader(f, maxPasswordFile+1))
	if err != nil {
		return "", err
	}
	password := strings.TrimSuffix(strings.TrimSuffix(string(b), "\n"), "\r")
	// Aucun de ces messages ne cite le contenu : ils finissent dans les logs.
	switch {
	case len(b) > maxPasswordFile || strings.ContainsAny(password, "\r\n"):
		return "", fmt.Errorf("%s doit contenir une seule ligne, de %d octets au plus", path, maxPasswordFile)
	case utf8.RuneCountInString(password) < minPassword:
		return "", fmt.Errorf("le mot de passe de %s doit faire au moins %d caractères", path, minPassword)
	}
	return password, nil
}
