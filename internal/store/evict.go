// L'éviction (V1.7) : quand la mémoire est pleine, effacer les clés les moins récemment utilisées pour
// faire de la place, au lieu de refuser l'écriture. C'est la politique « allkeys-lru » de Redis.
// Utilisé par : store.go (put, qui est le seul à faire grossir la mémoire).
//
// À n'activer que pour un CACHE, dont chaque valeur se recalcule : une clé effacée est perdue pour de bon,
// son DEL est aussi dans le journal.
//
// LRU (Least Recently Used) approché, comme Redis : un LRU exact range toutes les clés par date dans une
// liste, qu'il faut modifier à chaque lecture, donc sous le verrou exclusif : les GET ne passeraient plus
// en parallèle. Ici, chaque clé a seulement son heure de dernière utilisation, et on efface la plus
// ancienne parmi quelques clés prises au hasard.
// Doc : https://redis.io/docs/latest/develop/reference/eviction/
package store

import (
	"maps"
	"slices"
	"sync/atomic"
)

// evictSample : le nombre de clés comparées pour en effacer une. Redis en prend 5 par défaut, et sa
// documentation dit que 10 est très proche d'un vrai LRU, pour un peu plus de calcul.
const evictSample = 10

// Un lot de clés effacées fait un seul DEL dans le journal, donc un seul fsync avec « always » : une grosse
// écriture peut en effacer des dizaines de milliers, verrou tenu. Ces limites gardent ce DEL sous celles du
// parser (1024 arguments, 16 Mio), sinon le journal serait illisible au redémarrage.
const (
	evictBatch = 1000
	evictBytes = 4 << 20 // le lot s'arrête après la clé qui dépasse : 4 + 8 Mio au pire
)

// makeRoom vérifie que remplacer une entrée de oldSize octets par une de newSize tient sous la limite. Avec
// EvictLRU, il efface d'autres clés que key jusqu'à ce que ça tienne. Rend ErrOOM si c'est impossible, ou
// l'erreur du journal. Demande le verrou d'écriture.
func (s *Store) makeRoom(key string, oldSize, newSize int64) error {
	for !s.fits(oldSize, newSize) {
		// Une valeur plus grande que toute la limite ne tiendra jamais : refusée AVANT d'effacer quoi que ce
		// soit, sinon un seul SET géant viderait la base pour rien.
		if !s.EvictLRU || newSize > s.MaxMemory {
			s.OOMRejections.Inc()
			return ErrOOM
		}
		// Une clé choisie quitte lastUse tout de suite, pour ne pas être choisie deux fois.
		victims := map[string]*atomic.Int64{}
		for freed := int64(0); len(victims) < evictBatch && freed < evictBytes && !s.fits(oldSize+freed, newSize); {
			k := s.leastUsed(key)
			victims[k] = s.lastUse[k]
			delete(s.lastUse, k)
			freed += s.sizeOf(k)
		}
		// Le DEL va dans le journal comme pour toute suppression : sans lui, les clés reviendraient au
		// redémarrage. S'il rate, elles restent, avec leur heure.
		if err := s.remove(slices.Collect(maps.Keys(victims))...); err != nil {
			maps.Copy(s.lastUse, victims)
			return err
		}
		s.Evicted.Add(uint64(len(victims)))
	}
	return nil
}

// leastUsed rend la clé la moins récemment utilisée parmi evictSample clés prises au hasard, sauf keep (la
// clé qu'on est en train d'écrire). Il en existe toujours une quand makeRoom l'appelle : si keep était
// seule, sa nouvelle valeur tiendrait. Demande le verrou d'écriture.
func (s *Store) leastUsed(keep string) string {
	victim, oldest, seen := "", int64(0), 0
	// Même principe que le ménage actif (expire.go) : le parcours d'une map commence au hasard.
	for k, at := range s.lastUse {
		if k == keep {
			continue
		}
		if t := at.Load(); seen == 0 || t < oldest {
			victim, oldest = k, t
		}
		if seen++; seen == evictSample {
			break
		}
	}
	return victim
}

// touch note que key vient d'être écrite. Demande le verrou d'écriture, car il peut ajouter la clé à la map.
func (s *Store) touch(key string) {
	if !s.EvictLRU {
		return
	}
	if _, ok := s.lastUse[key]; !ok {
		s.lastUse[key] = new(atomic.Int64)
	}
	s.markUsed(key)
}

// markUsed note que key vient de servir. Utilisable sous RLock : la map n'est pas modifiée, et plusieurs
// lecteurs peuvent écrire l'heure en même temps parce qu'elle est atomique. Sans EvictLRU, la map est vide
// et il ne fait rien.
func (s *Store) markUsed(key string) {
	if at, ok := s.lastUse[key]; ok {
		at.Store(s.nowMs())
	}
}
