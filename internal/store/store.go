// Package store garde les données en mémoire : une table clé → valeur, partagée par tous les clients.
// Utilisé par : internal/server (les commandes SET, GET, INCR…).
// V0.2 : des chaînes seulement. L'expiration arrive en V0.3, la limite de mémoire en V0.4.
package store

import (
	"errors"
	"math"
	"strconv"
	"sync"
)

// Les erreurs de IncrBy. Le serveur les traduit en messages de Redis.
var (
	ErrNotInteger = errors.New("value is not an integer or out of range")
	ErrOverflow   = errors.New("increment or decrement would overflow")
)

// Store : la table des données. Toutes les méthodes peuvent être appelées depuis plusieurs
// goroutines en même temps (une par client).
//
// Règle importante : une valeur stockée n'est JAMAIS modifiée sur place. SET et INCR mettent une
// nouvelle tranche à la place de l'ancienne. Un GET peut donc rendre la tranche et l'écrire au client
// après avoir rendu le verrou, sans risque qu'un autre client la change pendant l'envoi.
type Store struct {
	// sync.RWMutex : plusieurs lecteurs à la fois (RLock), ou un seul écrivain (Lock). Les GET, très
	// fréquents, ne se bloquent pas entre eux.
	mu   sync.RWMutex
	data map[string][]byte
}

// New crée un store vide.
func New() *Store {
	return &Store{data: map[string][]byte{}}
}

// Get rend la valeur de key, et false si elle n'existe pas.
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// Set pose (ou remplace) la valeur de key. value ne doit plus être modifiée par l'appelant.
func (s *Store) Set(key string, value []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = value
}

// Del supprime les clés et rend le nombre de clés qui existaient vraiment.
func (s *Store) Del(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, k := range keys {
		if _, ok := s.data[k]; ok {
			delete(s.data, k)
			n++
		}
	}
	return n
}

// Exists compte les clés qui existent. Comme Redis, une clé citée deux fois compte deux fois.
func (s *Store) Exists(keys ...string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for _, k := range keys {
		if _, ok := s.data[k]; ok {
			n++
		}
	}
	return n
}

// IncrBy ajoute delta à la valeur entière de key (0 si key n'existe pas) et rend le résultat.
// Lire, ajouter et écrire se font sous le même verrou : sans ça, deux INCR simultanés pourraient
// lire la même valeur, et un des deux incréments serait perdu.
func (s *Store) IncrBy(key string, delta int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var cur int64
	if v, ok := s.data[key]; ok {
		n, ok := ParseInt(v)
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
	s.data[key] = strconv.AppendInt(nil, cur, 10)
	return cur, nil
}

// Keys rend les clés qui correspondent au motif (voir Match). L'ordre n'est pas garanti.
// Comme chez Redis, c'est lent sur une grosse base : toutes les clés sont parcourues, verrou tenu.
func (s *Store) Keys(pattern string) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var keys []string
	for k := range s.data {
		if Match(pattern, k) {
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
