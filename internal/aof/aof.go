// Package aof : le journal des écritures (Append Only File), pour retrouver les données après un
// redémarrage.
// Utilisé par : cmd/kv-go (ouverture, fermeture, rejeu au démarrage) et le store (OnWrite).
//
// Principe : chaque écriture qui a changé quelque chose est ajoutée à la fin du fichier, au format
// RESP, comme si un client l'avait envoyée. Au démarrage, on relit le fichier et on rejoue tout dans
// l'ordre. On n'écrit jamais au milieu du fichier : un crash ne peut abîmer que la toute fin.
// Doc : https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/
package aof

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/PiotrGc/kv-go/internal/resp"
)

// Policy : quand demander au système d'écrire vraiment sur le disque (fsync).
//
// Écrire dans un fichier ne met les octets que dans la mémoire du système : si kv-go plante, ils
// seront quand même écrits. Mais si le PC s'éteint d'un coup (coupure de courant), ils sont perdus.
// fsync force l'écriture sur le disque, et c'est lent (plusieurs millisecondes sur certains disques).
type Policy int

const (
	Always   Policy = iota // fsync après chaque écriture : rien n'est perdu, mais c'est lent
	EverySec               // fsync une fois par seconde : au plus 1 s perdue si le PC s'éteint (défaut de Redis)
	No                     // jamais de fsync : le système écrit quand il veut (souvent toutes les 30 s)
)

// ParsePolicy lit « always », « everysec » ou « no », comme l'option appendfsync de Redis.
func ParsePolicy(s string) (Policy, error) {
	switch strings.ToLower(s) {
	case "always":
		return Always, nil
	case "everysec":
		return EverySec, nil
	case "no":
		return No, nil
	}
	return 0, fmt.Errorf("appendfsync invalide %q (always, everysec ou no)", s)
}

// AOF : un journal ouvert en écriture. Append peut être appelé depuis plusieurs goroutines.
type AOF struct {
	mu     sync.Mutex
	f      *os.File
	policy Policy
	buf    []byte // réutilisé à chaque Append, pour ne pas allouer une tranche par commande
	err    error  // la première erreur d'écriture : ensuite, plus rien n'est écrit
	stop   chan struct{}
	done   chan struct{}
}

// Open ouvre (ou crée) le journal path pour y ajouter des commandes.
// O_APPEND : chaque écriture va à la fin du fichier, jamais ailleurs. 0600 : lisible par moi seul.
func Open(path string, p Policy) (*AOF, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	a := &AOF{f: f, policy: p, stop: make(chan struct{}), done: make(chan struct{})}
	if p == EverySec {
		go a.syncEverySecond()
	} else {
		close(a.done)
	}
	return a, nil
}

// Append ajoute une commande à la fin du journal.
// Elle est appelée par le store SOUS SON VERROU : le journal reçoit donc les écritures dans l'ordre
// exact où elles ont été appliquées, même avec 100 clients en même temps.
// shortcut: une erreur d'écriture (disque plein…) est gardée et affichée à la fermeture, mais le
// serveur continue d'accepter les écritures (Redis, lui, les refuse avec MISCONF). À faire avant
// tout usage où les données comptent vraiment.
func (a *AOF) Append(args [][]byte) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err != nil {
		return
	}
	a.buf = resp.AppendCommand(a.buf[:0], args)
	if _, err := a.f.Write(a.buf); err != nil {
		a.err = err
		return
	}
	if a.policy == Always {
		a.err = a.f.Sync()
	}
}

// syncEverySecond fait un fsync par seconde jusqu'à Close (politique everysec).
func (a *AOF) syncEverySecond() {
	defer close(a.done)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-a.stop:
			return
		case <-t.C:
			a.mu.Lock()
			if a.err == nil {
				a.err = a.f.Sync()
			}
			a.mu.Unlock()
		}
	}
}

// Close arrête le fsync périodique, fait un dernier fsync et ferme le fichier. Rend la première
// erreur rencontrée depuis l'ouverture.
func (a *AOF) Close() error {
	close(a.stop)
	<-a.done
	a.mu.Lock()
	defer a.mu.Unlock()
	// errors.Join regroupe plusieurs erreurs en une (les nil sont ignorées).
	return errors.Join(a.err, a.f.Sync(), a.f.Close())
}

// Load relit le journal path et appelle apply pour chaque commande, dans l'ordre. Rend le nombre de
// commandes rejouées. Un fichier absent n'est pas une erreur (premier lancement).
//
// Si la dernière commande est coupée (crash pendant son écriture), on rejoue tout le reste, on
// raccourcit le fichier juste avant elle, et on rend truncated = true, comme aof-load-truncated de
// Redis. Des octets invalides au milieu du fichier sont une vraie erreur : on refuse sans rien toucher.
func Load(path string, apply func(args [][]byte)) (n int, truncated bool, err error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	defer f.Close()

	cr := &countingReader{r: f}
	br := resp.NewReader(cr)
	for {
		// Octets consommés par le parser jusqu'ici = la fin de la dernière commande complète.
		// (Le lecteur avec tampon a lu plus loin dans le fichier : on retire ce qu'il garde en réserve.)
		good := cr.n - int64(br.Buffered())
		args, err := resp.ReadCommand(br)
		switch {
		case err == io.EOF:
			return n, false, nil
		case err == io.ErrUnexpectedEOF:
			return n, true, f.Truncate(good)
		case err != nil:
			return n, false, fmt.Errorf("journal %s abîmé après %d octets : %w", path, good, err)
		}
		apply(args)
		n++
	}
}

// countingReader compte les octets lus, pour savoir où couper le fichier.
type countingReader struct {
	r io.Reader
	n int64
}

// Read lit dans le fichier et ajoute le nombre d'octets lus au compteur.
func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}
