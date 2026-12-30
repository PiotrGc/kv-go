// Le ménage actif : supprimer les clés expirées que personne ne relit.
// Utilisé par : internal/server, qui lance RunExpirer au démarrage et l'arrête avec Shutdown.
//
// Sans lui, une clé posée avec « EX 10 » puis jamais relue resterait en mémoire pour toujours :
// l'expiration paresseuse (store.go) ne la supprime que si quelqu'un y touche.
//
// Algorithme de Redis (activeExpireCycle) : 10 fois par seconde, on regarde 20 clés qui ont une
// échéance et on supprime celles qui ont expiré. Si plus d'un quart des clés regardées avaient expiré,
// il y en a sûrement beaucoup d'autres : on recommence aussitôt, dans la limite d'un budget de temps.
// Doc : https://redis.io/docs/latest/commands/expire/ (« How Redis expires keys »)
package store

import "time"

const (
	expireHz      = 10                    // cycles par seconde
	expireSample  = 20                    // clés regardées par tour
	expireBudget  = 25 * time.Millisecond // temps maximum d'un cycle, pour ne pas bloquer les clients
	expireRestart = 4                     // on recommence si plus de 1/4 des clés regardées ont expiré
)

// RunExpirer fait tourner le ménage actif jusqu'à ce que stop soit fermé.
func (s *Store) RunExpirer(stop <-chan struct{}) {
	// time.Ticker envoie un signal sur son channel à intervalle régulier (ici toutes les 100 ms).
	t := time.NewTicker(time.Second / expireHz)
	defer t.Stop()
	for {
		// select attend le premier des deux événements : l'arrêt, ou le prochain « tic ».
		select {
		case <-stop:
			return
		case <-t.C:
			s.expireCycle()
		}
	}
}

// Overdue rend les clés expirées encore en mémoire. En cluster, il remplace le ménage actif, qui choisit des clés
// au hasard (V2.3) : à la même heure, tous les nœuds trouvent les mêmes.
// shortcut: parcourt toutes les clés qui ont une échéance, verrou de lecture tenu. À revoir au-delà du million.
func (s *Store) Overdue() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := s.nowMs()
	var keys []string
	for k, at := range s.expires {
		if at <= now {
			keys = append(keys, k)
		}
	}
	return keys
}

// expireCycle fait un cycle de ménage : des tours de 20 clés, tant que plus d'un quart a expiré et
// que le budget de temps n'est pas épuisé.
// Le verrou est pris et rendu à chaque tour : entre deux tours, les clients peuvent passer.
func (s *Store) expireCycle() {
	limit := time.Now().Add(expireBudget) // vraie horloge : c'est un budget de temps de calcul
	for {
		s.mu.Lock()
		now := s.nowMs()
		checked, expired := 0, 0
		// Parcourir une map en Go commence à un endroit tiré au hasard : les 20 premières clés vues
		// forment donc un échantillon, sans avoir besoin de tirer des clés nous-mêmes.
		// Supprimer pendant le parcours est permis en Go.
		for k, at := range s.expires {
			if checked == expireSample {
				break
			}
			checked++
			if at <= now {
				if s.remove(k) != nil {
					// Le journal ne s'écrit plus : la clé reste en mémoire, invisible pour les clients, et
					// le prochain cycle réessaiera (l'erreur est déjà journalisée par internal/aof).
					s.mu.Unlock()
					return
				}
				s.Expired.Inc()
				expired++
			}
		}
		s.mu.Unlock()
		if checked == 0 || expired*expireRestart <= checked || time.Now().After(limit) {
			return
		}
	}
}
