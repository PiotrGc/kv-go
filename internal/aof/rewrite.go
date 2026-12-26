// La réécriture du journal (V1.5, BGREWRITEAOF) : 1000 INCR sur une clé deviennent un seul SET.
// Utilisé par : la commande BGREWRITEAOF (internal/server), et Append quand le journal a trop grossi.
//
// Le principe, sans jamais bloquer les clients plus de quelques millisecondes :
//  1. on prend une photo des données et on note la taille du journal au même instant ;
//  2. on écrit la photo dans un fichier temporaire, à côté du journal. Pendant ce temps, les écritures
//     des clients continuent d'aller dans l'ANCIEN journal, comme d'habitude ;
//  3. on recopie dans le nouveau ce qui a été ajouté à l'ancien depuis la photo ;
//  4. fsync du nouveau, puis renommage par-dessus l'ancien, puis fsync du dossier.
//
// Le renommage est atomique : après une coupure, le nom désigne soit l'ancien journal entier, soit le
// nouveau entier. Avant lui, l'ancien n'a pas été touché : un échec ne coûte donc que le temporaire.
// Doc : https://man7.org/linux/man-pages/man2/rename.2.html
package aof

import (
	"bufio"
	"errors"
	"io"
	"iter"
	"log"
	"os"
	"path/filepath"

	"github.com/PiotrGc/kv-go/internal/resp"
)

const (
	tmpSuffix = ".rewrite" // ajouté au nom du journal : même dossier, car on ne renomme pas d'un disque à l'autre
	// La réécriture automatique part à partir de 64 Mio, comme Redis (auto-aof-rewrite-min-size).
	defaultAutoMin = 64 << 20
)

// ErrRewriting : une réécriture tourne déjà. Le message est celui de Redis, mot pour mot.
var ErrRewriting = errors.New("Background append only file rewriting already in progress")

// errClosing : le journal se ferme, la réécriture est abandonnée.
var errClosing = errors.New("arrêt du serveur")

// rewrite : une réécriture en cours.
type rewrite struct {
	tmp  *os.File
	cmds iter.Seq[[][]byte] // la photo des données
	pos  int64              // l'ancien journal est recopié jusqu'ici (au départ : sa taille à la photo)
}

// Rewrite lance la réécriture en arrière-plan et rend la main tout de suite. Rend ErrRewriting si une
// autre tourne déjà. La fin, réussie ou non, est affichée dans les logs.
func (a *AOF) Rewrite() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.startRewrite()
}

// startRewrite fait le travail de Rewrite. Demande le verrou.
func (a *AOF) startRewrite() error {
	switch {
	case isClosed(a.stop):
		return errClosing
	case a.err != nil: // un fsync a raté : on ne sait plus ce que l'ancien journal contient vraiment
		return a.err
	case a.rewriting:
		return ErrRewriting
	}
	a.rewriting = true
	before := a.size
	// WaitGroup.Go lance la fonction dans une goroutine ; Close attend qu'elle ait fini (Wait).
	a.rewrites.Go(func() {
		err := a.rewrite()
		a.mu.Lock()
		defer a.mu.Unlock()
		a.rewriting = false
		// Même après un échec : sinon, la réécriture automatique repartirait à chaque commande.
		a.base = a.size
		if err != nil {
			log.Printf("réécriture du journal ratée, l'ancien est gardé : %v", err)
			return
		}
		log.Printf("journal réécrit : %d → %d octets", before, a.size)
	})
	return nil
}

// rewrite enchaîne les étapes. En cas d'erreur, l'ancien journal reste en service.
func (a *AOF) rewrite() error {
	r, err := a.begin()
	if err != nil {
		return err
	}
	if err = r.dump(a.stop); err == nil {
		err = a.follow(r)
	}
	if err == nil {
		err = a.swap(r)
	}
	if err != nil {
		r.discard()
	}
	return err
}

// begin crée le fichier temporaire et prend la photo. Snapshot appelle la fonction reçue pendant qu'aucune
// écriture n'est possible : la photo contient donc exactement les pos premiers octets du journal.
func (a *AOF) begin() (*rewrite, error) {
	// O_TRUNC : un reste d'une réécriture précédente est écrasé.
	tmp, err := os.OpenFile(a.path+tmpSuffix, os.O_CREATE|os.O_RDWR|os.O_TRUNC|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	r := &rewrite{tmp: tmp}
	r.cmds = a.Snapshot(func() { _, r.pos = a.State() })
	return r, nil
}

// dump écrit la photo dans le fichier temporaire. S'arrête dès que stop est fermé.
func (r *rewrite) dump(stop <-chan struct{}) error {
	// Le tampon regroupe les commandes : un appel système tous les 64 Kio au lieu d'un par clé.
	w := bufio.NewWriterSize(r.tmp, 64<<10)
	var buf []byte
	for args := range r.cmds {
		if isClosed(stop) {
			return errClosing
		}
		buf = resp.AppendCommand(buf[:0], args)
		if _, err := w.Write(buf); err != nil {
			return err
		}
	}
	return w.Flush()
}

// catchUp recopie dans le nouveau journal ce que l'ancien a reçu entre r.pos et end. end vient de a.size,
// jamais de la taille du fichier : un morceau de commande laissé par un disque plein n'est pas recopié.
func (a *AOF) catchUp(r *rewrite, end int64) error {
	n, err := io.CopyN(r.tmp, io.NewSectionReader(a.f, r.pos, end-r.pos), end-r.pos)
	r.pos += n
	return err
}

// follow fait l'essentiel de la recopie et du fsync sans bloquer personne : il n'en reste presque plus à
// faire à swap, qui bloque les écritures.
func (a *AOF) follow(r *rewrite) error {
	_, end := a.State()
	if err := a.catchUp(r, end); err != nil {
		return err
	}
	return r.tmp.Sync()
}

// swap recopie les dernières commandes et met le nouveau journal à la place de l'ancien. Elle garde le
// verrou jusqu'au bout : aucune écriture ne peut tomber entre la recopie et l'échange.
func (a *AOF) swap(r *rewrite) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if isClosed(a.stop) {
		return errClosing
	}
	if a.err != nil {
		return a.err
	}
	if err := a.catchUp(r, a.size); err != nil {
		return err
	}
	// Le fsync AVANT le renommage : sinon, une coupure de courant pourrait laisser le nouveau nom sur un
	// fichier encore vide.
	if err := r.tmp.Sync(); err != nil {
		return err
	}
	fi, err := r.tmp.Stat()
	if err != nil {
		return err
	}
	if err := os.Rename(r.tmp.Name(), a.path); err != nil {
		return err
	}
	// Le nouveau journal est en place : à partir d'ici, on ne revient plus en arrière.
	old := a.f
	a.f, a.size = r.tmp, fi.Size()
	old.Close() // tout ce qu'il contenait est dans le nouveau
	if a.failed {
		a.failed = false
		log.Print("journal : l'écriture remarche, les commandes d'écriture sont de nouveau acceptées")
	}
	// Le renommage est noté dans le dossier : sans ce fsync, une coupure pourrait faire revenir l'ancien
	// journal, sans les écritures acceptées depuis. S'il rate, on refuse donc toute nouvelle écriture.
	if a.err = syncDir(filepath.Dir(a.path)); a.err != nil {
		log.Printf("journal : fsync du dossier raté, les commandes d'écriture sont refusées (MISCONF) jusqu'au redémarrage : %v", a.err)
	}
	return nil
}

// discard abandonne la réécriture : le fichier temporaire est fermé et supprimé.
func (r *rewrite) discard() {
	r.tmp.Close()
	os.Remove(r.tmp.Name())
}

// syncDir demande un fsync du dossier dir.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// isClosed dit si le channel c est fermé, sans attendre.
func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}
