// La limite de mémoire (V0.4) : un compteur approximatif des octets stockés, et le refus des
// écritures qui le feraient dépasser MaxMemory.
// Utilisé par : store.go (SetOpt, IncrBy, remove), et le serveur pour la commande INFO.
//
// Pourquoi : un serveur en mémoire peut être rempli jusqu'à ce que le PC n'ait plus de RAM. Il
// devient alors très lent (le système écrit la RAM sur le disque), puis le programme est tué.
// Comme la politique « noeviction » de Redis : au-delà de la limite, les écritures sont refusées,
// et les lectures et suppressions continuent. On ne choisit jamais de clé à effacer à la place.
package store

import "errors"

// ErrOOM : l'écriture ferait dépasser MaxMemory. Le message est celui de Redis, mot pour mot.
var ErrOOM = errors.New("command not allowed when used memory > 'maxmemory'.")

// entryOverhead : une estimation de ce que coûte une clé en plus de ses octets (l'entrée de la map,
// les en-têtes de la chaîne et de la tranche). Le compte reste approximatif : Go ne dit pas
// exactement combien de mémoire occupe une entrée de map.
const entryOverhead = 64

// entrySize : la taille comptée pour une clé et sa valeur.
func entrySize(key string, value []byte) int64 {
	return int64(len(key)+len(value)) + entryOverhead
}

// fits dit si remplacer une entrée de oldSize octets (0 si la clé n'existait pas) par une entrée de
// newSize octets reste sous la limite. Demande le verrou. MaxMemory = 0 : pas de limite.
// Différence avec Redis : Redis regarde seulement si la mémoire a DÉJÀ dépassé la limite avant la
// commande. Ici, on refuse l'écriture qui la ferait dépasser : un seul SET de 8 Mio ne peut pas
// passer au-dessus de la limite.
func (s *Store) fits(oldSize, newSize int64) bool {
	return s.MaxMemory == 0 || s.used-oldSize+newSize <= s.MaxMemory
}

// sizeOf : la taille comptée pour key telle qu'elle est stockée, 0 si elle n'existe pas.
// Demande le verrou.
func (s *Store) sizeOf(key string) int64 {
	v, ok := s.data[key]
	if !ok {
		return 0
	}
	return entrySize(key, v)
}

// Used rend le nombre d'octets comptés (used_memory dans INFO).
func (s *Store) Used() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.used
}
