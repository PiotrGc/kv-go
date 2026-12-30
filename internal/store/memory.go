// La limite de mémoire (V0.4) : un compteur approximatif des octets stockés, et le refus des
// écritures qui le feraient dépasser MaxMemory.
// Utilisé par : store.go (SetOpt, IncrBy, remove), et le serveur pour la commande INFO.
//
// Pourquoi : un serveur en mémoire peut être rempli jusqu'à ce que le PC n'ait plus de RAM. Il
// devient alors très lent (le système écrit la RAM sur le disque), puis le programme est tué.
// Comme la politique « noeviction » de Redis : au-delà de la limite, les écritures sont refusées,
// et les lectures et suppressions continuent. Effacer d'autres clés à la place est un choix à faire
// exprès (EvictLRU, dans evict.go).
package store

import "errors"

// ErrOOM : l'écriture ferait dépasser MaxMemory. Le message est celui de Redis, mot pour mot.
var ErrOOM = errors.New("command not allowed when used memory > 'maxmemory'.")

// entryOverhead : une estimation de ce que coûte une clé en plus de ses octets. Mesuré en V1.6 : de 74 à
// 113 octets (l'entrée de la map, plus ou moins pleine selon le moment, et les arrondis de Go), et 40 à
// 60 de plus pour une clé avec échéance, qui est aussi dans la map expires.
// shortcut: une seule valeur pour toutes les clés, entre les deux cas. L'écart avec le réel est de −40 %
// à +35 % pour de toutes petites valeurs, et de moins de 10 % à partir de 600 octets. Compter les
// échéances à part si cette précision ne suffit plus. Vérifié par TestMemoireCompteeProcheDuReel.
const entryOverhead = 128

// lruOverhead : ce que coûte en plus l'heure de dernière utilisation d'une clé, avec EvictLRU (evict.go).
// Mesuré : 36 à 65 octets. Un cache est toujours plein : sans la compter, il dépasserait la mémoire prévue.
const lruOverhead = 64

// entrySize : la taille comptée pour une clé et sa valeur.
func (s *Store) entrySize(key string, value []byte) int64 {
	n := int64(len(key)+len(value)) + entryOverhead
	if s.EvictLRU {
		n += lruOverhead
	}
	return n
}

// fits dit si remplacer une entrée de oldSize octets (0 si la clé n'existait pas) par une entrée de
// newSize octets reste sous la limite. Demande le verrou. MaxMemory = 0 : pas de limite.
// Différence avec Redis : Redis regarde seulement si la mémoire a DÉJÀ dépassé la limite avant la
// commande. Ici, on refuse l'écriture qui la ferait dépasser : un seul SET de 8 Mio ne peut pas
// passer au-dessus de la limite.
func (s *Store) fits(oldSize, newSize int64) bool {
	return s.MaxMemory == 0 || s.used-oldSize+newSize <= s.MaxMemory
}

// Limit rend MaxMemory, et SetMaxMemory la change pendant que le serveur tourne : en cluster, chaque écriture est
// exécutée avec la limite du chef (V2.3).
func (s *Store) Limit() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.MaxMemory
}

// SetMaxMemory : voir Limit.
func (s *Store) SetMaxMemory(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.MaxMemory = n
}

// sizeOf : la taille comptée pour key telle qu'elle est stockée, 0 si elle n'existe pas.
// Demande le verrou.
func (s *Store) sizeOf(key string) int64 {
	v, ok := s.data[key]
	if !ok {
		return 0
	}
	return s.entrySize(key, v)
}

// Used rend le nombre d'octets comptés (used_memory dans INFO).
func (s *Store) Used() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.used
}
