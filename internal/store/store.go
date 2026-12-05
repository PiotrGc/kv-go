// Package store garde les données en mémoire : une table clé → valeur, partagée par tous les clients.
// Utilisé par : internal/server (les commandes SET, GET, INCR, EXPIRE…).
// V0.2 : des chaînes. V0.3 : l'expiration (expire.go pour le ménage actif). V0.4 : la limite de mémoire.
package store

import (
	"errors"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/PiotrGc/kv-go/internal/metrics"
)

// Les erreurs de IncrBy. Le serveur les traduit en messages de Redis.
var (
	ErrNotInteger = errors.New("value is not an integer or out of range")
	ErrOverflow   = errors.New("increment or decrement would overflow")
)

// Valeurs spéciales rendues par TTL, les mêmes que Redis.
const (
	TTLMissing = -2 // la clé n'existe pas
	TTLNone    = -1 // la clé existe, sans échéance
)

// Store : la table des données. Toutes les méthodes peuvent être appelées depuis plusieurs
// goroutines en même temps (une par client, plus le ménage actif).
//
// Règle importante : une valeur stockée n'est JAMAIS modifiée sur place. SET et INCR mettent une
// nouvelle tranche à la place de l'ancienne. Un GET peut donc rendre la tranche et l'écrire au client
// après avoir rendu le verrou, sans risque qu'un autre client la change pendant l'envoi.
//
// Expiration : une clé dont l'heure d'échéance est passée n'existe plus pour personne, même si elle
// est encore en mémoire. Elle est vraiment supprimée par la prochaine écriture qui la touche, ou par
// le ménage actif (expire.go). Les lectures (RLock) ne peuvent pas supprimer : elles font comme si
// la clé n'existait pas.
type Store struct {
	// Now donne l'heure. Les tests y mettent une fausse horloge. À régler avant toute utilisation.
	Now func() time.Time
	// MaxMemory : la limite en octets (voir memory.go). 0 = pas de limite. À régler avant toute utilisation.
	MaxMemory int64
	// OnWrite reçoit chaque écriture qui a changé quelque chose, sous une forme rejouable (V0.5) :
	// SET, PEXPIREAT (échéance absolue), INCRBY, PERSIST, DEL. Il est appelé SOUS LE VERROU, donc dans
	// l'ordre exact des écritures. nil = pas de journal. À régler avant toute utilisation.
	OnWrite func(args [][]byte)
	// Expired et OOMRejections : les compteurs des clés expirées supprimées et des écritures refusées
	// (V1.2). nil = aucune mesure. À régler avant toute utilisation.
	Expired       *metrics.Counter
	OOMRejections *metrics.Counter

	// sync.RWMutex : plusieurs lecteurs à la fois (RLock), ou un seul écrivain (Lock).
	mu      sync.RWMutex
	data    map[string][]byte
	expires map[string]int64 // échéance en millisecondes depuis 1970 (UnixMilli), seulement pour les clés qui en ont une
	used    int64            // octets comptés (entrySize de chaque clé), tenu à jour à chaque écriture
}

// SetOptions : les options de SET. ExpireAt = 0 : pas d'échéance (et une échéance existante est
// retirée). NX : seulement si la clé n'existe pas. XX : seulement si elle existe.
type SetOptions struct {
	ExpireAt int64
	NX, XX   bool
}

// New crée un store vide, sur la vraie horloge.
func New() *Store {
	return &Store{Now: time.Now, data: map[string][]byte{}, expires: map[string]int64{}}
}

// nowMs : l'heure actuelle en millisecondes, l'unité de Redis.
func (s *Store) nowMs() int64 { return s.Now().UnixMilli() }

// alive dit si key existe et n'a pas expiré. Lecture seule : utilisable sous RLock.
func (s *Store) alive(key string, now int64) bool {
	if _, ok := s.data[key]; !ok {
		return false
	}
	at, has := s.expires[key]
	return !has || at > now // Redis : expirée dès que l'échéance est atteinte (≤ maintenant)
}

// purge supprime key si elle a expiré, et dit si elle existe encore. Demande le verrou d'écriture.
func (s *Store) purge(key string, now int64) bool {
	if s.alive(key, now) {
		return true
	}
	if _, ok := s.data[key]; ok {
		s.Expired.Inc() // la clé existait : elle vient d'expirer
	}
	s.remove(key)
	return false
}

// remove supprime key et son échéance, rend ses octets au compteur, et écrit un DEL dans le journal.
// C'est aussi le cas d'une clé effacée parce qu'elle a expiré (comme Redis) : sans ce DEL, un INCR
// qui recrée la clé après son expiration serait mal rejoué. Demande le verrou d'écriture.
func (s *Store) remove(key string) {
	if _, ok := s.data[key]; !ok {
		return
	}
	s.used -= s.sizeOf(key)
	delete(s.data, key)
	delete(s.expires, key)
	s.log([]byte("DEL"), []byte(key))
}

// log transmet une écriture à OnWrite, s'il y en a un. Demande le verrou d'écriture.
func (s *Store) log(args ...[]byte) {
	if s.OnWrite != nil {
		s.OnWrite(args)
	}
}

// put stocke value sous key en tenant le compteur à jour, ou rend ErrOOM si ça dépasse la limite.
// Demande le verrou d'écriture. C'est le seul endroit qui écrit dans s.data.
func (s *Store) put(key string, value []byte) error {
	oldSize, newSize := s.sizeOf(key), entrySize(key, value)
	if !s.fits(oldSize, newSize) {
		s.OOMRejections.Inc()
		return ErrOOM
	}
	s.used += newSize - oldSize
	s.data[key] = value
	return nil
}

// Get rend la valeur de key, et false si elle n'existe pas (ou a expiré).
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.alive(key, s.nowMs()) {
		return nil, false
	}
	return s.data[key], true
}

// Set pose la valeur de key, sans échéance (une échéance existante est retirée, comme Redis).
// Rend ErrOOM si la limite de mémoire serait dépassée.
func (s *Store) Set(key string, value []byte) error {
	_, err := s.SetOpt(key, value, SetOptions{})
	return err
}

// SetOpt pose la valeur de key avec des options, et dit si elle a été posée (NX ou XX peuvent
// l'empêcher). Rend ErrOOM si la limite de mémoire serait dépassée : rien n'est alors modifié.
// value ne doit plus être modifiée par l'appelant.
func (s *Store) SetOpt(key string, value []byte, opt SetOptions) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	exists := s.purge(key, s.nowMs())
	if (opt.NX && exists) || (opt.XX && !exists) {
		return false, nil
	}
	if err := s.put(key, value); err != nil {
		return false, err
	}
	s.log([]byte("SET"), []byte(key), value)
	if opt.ExpireAt != 0 {
		s.expires[key] = opt.ExpireAt
		// L'échéance est écrite en heure absolue : « EX 10 » rejoué une heure plus tard ne doit pas
		// repartir pour 10 secondes.
		s.log([]byte("PEXPIREAT"), []byte(key), strconv.AppendInt(nil, opt.ExpireAt, 10))
	} else {
		delete(s.expires, key)
	}
	return true, nil
}

// Del supprime les clés et rend le nombre de clés qui existaient vraiment (non expirées).
func (s *Store) Del(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, n := s.nowMs(), 0
	for _, k := range keys {
		if s.purge(k, now) {
			s.remove(k)
			n++
		}
	}
	return n
}

// Exists compte les clés qui existent. Comme Redis, une clé citée deux fois compte deux fois.
func (s *Store) Exists(keys ...string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now, n := s.nowMs(), 0
	for _, k := range keys {
		if s.alive(k, now) {
			n++
		}
	}
	return n
}

// IncrBy ajoute delta à la valeur entière de key (0 si key n'existe pas) et rend le résultat.
// Lire, ajouter et écrire se font sous le même verrou : sans ça, deux INCR simultanés pourraient
// lire la même valeur, et un des deux incréments serait perdu. L'échéance est gardée, comme Redis.
func (s *Store) IncrBy(key string, delta int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var cur int64
	if s.purge(key, s.nowMs()) {
		n, ok := ParseInt(s.data[key])
		if !ok {
			return 0, ErrNotInteger
		}
		cur = n
	}
	// Débordement : un int64 ne dépasse pas MaxInt64. On vérifie AVANT d'additionner, car en Go
	// MaxInt64 + 1 « fait le tour » et devient MinInt64 sans aucune erreur.
	if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
		return 0, ErrOverflow
	}
	cur += delta
	// 9 → 10 prend un octet de plus : même un INCR peut dépasser la limite.
	if err := s.put(key, strconv.AppendInt(nil, cur, 10)); err != nil {
		return 0, err
	}
	s.log([]byte("INCRBY"), []byte(key), strconv.AppendInt(nil, delta, 10))
	return cur, nil
}

// Expire donne à key l'échéance at (UnixMilli). Rend false si key n'existe pas. Une échéance déjà
// passée supprime la clé tout de suite, comme EXPIRE avec un nombre négatif chez Redis.
func (s *Store) Expire(key string, at int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowMs()
	if !s.purge(key, now) {
		return false
	}
	if at <= now {
		s.remove(key) // écrit un DEL dans le journal
	} else {
		s.expires[key] = at
		s.log([]byte("PEXPIREAT"), []byte(key), strconv.AppendInt(nil, at, 10))
	}
	return true
}

// TTL rend le temps qui reste à key, en millisecondes, ou TTLMissing / TTLNone.
func (s *Store) TTL(key string) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := s.nowMs()
	if !s.alive(key, now) {
		return TTLMissing
	}
	at, has := s.expires[key]
	if !has {
		return TTLNone
	}
	return at - now
}

// Persist retire l'échéance de key. Rend true s'il y en avait une.
func (s *Store) Persist(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.purge(key, s.nowMs()) {
		return false
	}
	if _, has := s.expires[key]; !has {
		return false
	}
	delete(s.expires, key)
	s.log([]byte("PERSIST"), []byte(key))
	return true
}

// Len rend le nombre de clés en mémoire, y compris celles qui ont expiré sans être encore
// supprimées (comme DBSIZE chez Redis).
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Keys rend les clés vivantes qui correspondent au motif (voir Match). L'ordre n'est pas garanti.
// Comme chez Redis, c'est lent sur une grosse base : toutes les clés sont parcourues, verrou tenu.
func (s *Store) Keys(pattern string) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := s.nowMs()
	var keys []string
	for k := range s.data {
		if s.alive(k, now) && Match(pattern, k) {
			keys = append(keys, k)
		}
	}
	return keys
}

// ParseInt lit un entier avec les règles strictes de Redis (string2ll) : un « - » facultatif, puis
// des chiffres, sans espace, sans « + », sans zéro en tête (« 0 » seul est permis, « -0 » non).
// strconv.ParseInt seul accepterait « +1 » et « 007 ».
func ParseInt(b []byte) (int64, bool) {
	s := string(b)
	digits := s
	if len(s) > 0 && s[0] == '-' {
		digits = s[1:]
	}
	if digits == "" || (digits[0] == '0' && s != "0") {
		return 0, false
	}
	for i := range len(digits) {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(s, 10, 64) // refuse aussi ce qui ne tient pas dans un int64
	return n, err == nil
}
