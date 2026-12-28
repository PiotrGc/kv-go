// Le mot de passe (V1.8) : la commande AUTH, et le refus de tout le reste tant qu'elle n'a pas réussi.
// Utilisé par : server.go (handleConn), qui garde pour chaque connexion si elle est authentifiée.
//
// Ce que ça protège : un autre programme de la machine ou du réseau Docker ne lit pas les données. Ce que
// ça ne protège pas : le protocole n'est pas chiffré, le mot de passe passe en clair sur la socket. kv-go
// ne doit donc toujours pas être ouvert à un vrai réseau.
package server

import (
	"bufio"
	"crypto/sha256"
	"crypto/subtle"

	"github.com/PiotrGc/kv-go/internal/resp"
	"github.com/PiotrGc/kv-go/internal/store"
)

// Les réponses de Redis, mot pour mot : les bibliothèques clientes reconnaissent le préfixe.
const (
	errNoAuth    = "NOAUTH Authentication required."
	errWrongPass = "WRONGPASS invalid username-password pair or user is disabled."
)

// auth traite « AUTH motdepasse » ou « AUTH default motdepasse » (la forme de Redis 6, où « default » est le
// seul utilisateur de kv-go). Il répond au client, et dit si le mot de passe est bon.
func (s *Server) auth(w *bufio.Writer, args [][]byte) bool {
	if len(args) != 2 && len(args) != 3 {
		resp.WriteError(w, wrongArgs("auth"))
		return false
	}
	// Comparer les empreintes en temps constant : s'arrêter au premier octet différent laisserait deviner le
	// mot de passe octet par octet en mesurant le temps, et comparer les textes donnerait sa longueur.
	got, want := sha256.Sum256(args[len(args)-1]), sha256.Sum256([]byte(s.Password))
	if subtle.ConstantTimeCompare(got[:], want[:]) != 1 || (len(args) == 3 && string(args[1]) != "default") {
		s.Metrics.authRatee()
		resp.WriteError(w, errWrongPass)
		return false
	}
	resp.WriteSimple(w, "OK")
	return true
}

// authUnused : AUTH quand kv-go n'a pas de mot de passe. Une erreur, comme Redis : un client qui croit être
// protégé doit apprendre qu'il ne l'est pas. Avec un mot de passe, handleConn appelle auth à la place.
func authUnused(_ *store.Store, w *bufio.Writer, _ [][]byte) {
	resp.WriteError(w, "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?")
}
