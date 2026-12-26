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
	"iter"
	"log"
	"os"
	"path/filepath"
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
	// Snapshot rend les commandes qui recréent toutes les données, et appelle begin pendant qu'aucune
	// écriture n'est possible (store.Snapshot, V1.5). nil = pas de réécriture. À régler avant toute utilisation.
	Snapshot func(begin func()) iter.Seq[[][]byte]

	mu     sync.Mutex
	path   string
	f      *os.File
	policy Policy
	buf    []byte // réutilisé à chaque Append, pour ne pas allouer une tranche par commande
	size   int64  // la fin de la dernière écriture réussie : c'est là qu'on coupe après une écriture ratée
	torn   bool   // il reste peut-être un morceau de commande après size (la coupe a raté aussi)
	failed bool   // la dernière écriture a raté : sert à ne journaliser que les changements d'état
	err    error  // un fsync a raté : définitif jusqu'au redémarrage (voir sync)
	stop   chan struct{}
	done   chan struct{}

	// La réécriture (rewrite.go).
	rewriting bool           // une réécriture tourne : jamais deux à la fois
	rewrites  sync.WaitGroup // pour que Close attende sa fin
	base      int64          // taille du journal après la dernière réécriture, 0 au démarrage
	autoMin   int64          // en dessous, pas de réécriture automatique
}

// Open ouvre (ou crée) le journal path pour y ajouter des commandes.
// O_APPEND : chaque écriture va à la fin du fichier, jamais ailleurs. 0600 : lisible par moi seul.
// O_RDWR : la réécriture relit la fin du journal.
func Open(path string, p Policy) (*AOF, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	// Si path est un lien symbolique, la réécriture doit remplacer le vrai fichier, pas le lien.
	if path, err = filepath.EvalSymlinks(path); err != nil {
		f.Close()
		return nil, err
	}
	// Une réécriture interrompue par un crash : son fichier est incomplet et ne sert plus à rien.
	if err := os.Remove(path + tmpSuffix); err != nil && !errors.Is(err, fs.ErrNotExist) {
		log.Printf("journal : fichier temporaire impossible à supprimer : %v", err)
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	a := &AOF{path: path, f: f, size: fi.Size(), policy: p, autoMin: defaultAutoMin, stop: make(chan struct{}), done: make(chan struct{})}
	if p == EverySec {
		go a.syncEverySecond()
	} else {
		close(a.done)
	}
	return a, nil
}

// Append ajoute des commandes à la fin du journal : toutes, ou aucune si elle rend une erreur.
// Elle est appelée par le store SOUS SON VERROU et AVANT de modifier les données : le journal reçoit
// donc les écritures dans l'ordre exact où elles sont appliquées, même avec 100 clients en même temps,
// et une écriture refusée ne laisse de trace ni dans le journal, ni en mémoire.
//
// Après une écriture ratée (disque plein…), chaque appel réessaie : dès que le disque remarche, les
// écritures repartent toutes seules. La panne et le retour sont journalisés une fois chacun.
//
// Quand le journal dépasse autoMin et a doublé depuis la dernière réécriture, elle en lance une.
func (a *AOF) Append(cmds ...[][]byte) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err != nil {
		return a.err
	}
	err := a.write(cmds)
	if a.err == nil && (err != nil) != a.failed { // l'état vient de changer (un fsync raté est déjà journalisé)
		a.failed = err != nil
		if a.failed {
			log.Printf("journal : écriture impossible, les commandes d'écriture sont refusées (MISCONF) tant que ça dure : %v", err)
		} else {
			log.Print("journal : l'écriture remarche, les commandes d'écriture sont de nouveau acceptées")
		}
	}
	if a.Snapshot != nil && a.size >= a.autoMin && a.size >= 2*a.base {
		a.startRewrite() // une erreur est normale ici : une réécriture tourne peut-être déjà
	}
	return err
}

// write écrit les commandes en un seul appel système. Si ça rate, elle remet le journal comme avant :
// un disque plein peut couper une commande au milieu, et la suivante, écrite derrière ce morceau,
// rendrait le journal illisible au prochain démarrage. Demande le verrou.
func (a *AOF) write(cmds [][][]byte) error {
	if a.torn {
		if err := a.cut(); err != nil {
			return err
		}
	}
	a.buf = a.buf[:0]
	for _, args := range cmds {
		a.buf = resp.AppendCommand(a.buf, args)
	}
	_, err := a.f.Write(a.buf)
	if err == nil && a.policy == Always {
		err = a.sync()
	}
	if err != nil {
		a.cut() // si la coupe rate aussi, torn la fera refaire avant la prochaine écriture
		return err
	}
	a.size += int64(len(a.buf))
	return nil
}

// cut raccourcit le journal à la fin de la dernière écriture réussie. Demande le verrou.
func (a *AOF) cut() error {
	err := a.f.Truncate(a.size)
	a.torn = err != nil
	return err
}

// sync demande un fsync. Un échec est définitif : après un fsync raté, Linux peut oublier les octets
// en attente, et le fsync suivant dirait « OK » alors qu'ils sont perdus. Plus rien n'est donc écrit
// jusqu'au redémarrage, qui repart de ce que le disque contient vraiment. Demande le verrou.
// Doc : https://wiki.postgresql.org/wiki/Fsync_Errors
func (a *AOF) sync() error {
	if a.err = a.f.Sync(); a.err != nil {
		log.Printf("journal : fsync raté, les commandes d'écriture sont refusées (MISCONF) jusqu'au redémarrage : %v", a.err)
	}
	return a.err
}

// State dit si la dernière écriture a raté (ou un fsync, sans retour avant le redémarrage), et la taille du
// journal en octets. Utilisée par les métriques. Sans client qui écrit, rien n'est essayé : l'état reste
// celui de la dernière tentative.
func (a *AOF) State() (failed bool, size int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.failed || a.err != nil, a.size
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
				a.sync()
			}
			a.mu.Unlock()
		}
	}
}

// Close arrête le fsync périodique, abandonne une réécriture en cours (l'ancien journal est complet), fait un dernier fsync et ferme le fichier. Rend aussi
// l'erreur d'un fsync raté avant la fermeture.
func (a *AOF) Close() error {
	a.mu.Lock() // startRewrite regarde stop sous ce verrou : aucune réécriture ne démarre après
	close(a.stop)
	a.mu.Unlock()
	<-a.done
	a.rewrites.Wait()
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
