// Le motif de la commande KEYS, avec les règles de Redis (fonction stringmatchlen de util.c) :
//
//   - « * » : n'importe quelle suite d'octets, même vide (« / » compris, contrairement à path.Match) ;
//   - « ? » : exactement un octet ;
//   - « [ae] » : un octet parmi a et e ; « [^e] » : tout sauf e ; « [a-c] » : de a à c ;
//   - « \x » : l'octet x tel quel (« \* » = une vraie étoile).
//
// Comme Redis, on compare des octets, pas des lettres : « ? » ne prend qu'un octet de « é ».
package store

// Match dit si s correspond au motif pattern.
//
// Algorithme : on avance dans le motif et dans s en même temps. À chaque « * », on note où on en
// est (star, retry). Si plus loin un octet ne correspond pas, on revient juste après l'étoile et on
// lui fait « avaler » un octet de plus. Pas de récursion : un motif comme « a*a*a*a*b » ne peut pas
// faire exploser le temps de calcul (la version récursive naïve est exponentielle).
func Match(pattern, s string) bool {
	p, i := 0, 0
	star, retry := -1, 0
	for i < len(s) {
		if p < len(pattern) && pattern[p] == '*' {
			star, retry = p, i // on essaie d'abord avec une étoile vide
			p++
			continue
		}
		if p < len(pattern) {
			if next, ok := matchOne(pattern, p, s[i]); ok {
				p, i = next, i+1
				continue
			}
		}
		if star < 0 {
			return false // pas d'étoile sur laquelle revenir
		}
		retry++ // l'étoile avale un octet de plus, et on reprend juste après elle
		p, i = star+1, retry
	}
	// s est fini : il ne doit rester que des étoiles dans le motif.
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}

// matchOne compare un seul élément du motif (qui commence à p et n'est pas « * ») avec l'octet c.
// Rend la position juste après cet élément, et s'il correspond.
func matchOne(pattern string, p int, c byte) (int, bool) {
	switch pattern[p] {
	case '?':
		return p + 1, true
	case '\\':
		if p+1 < len(pattern) {
			return p + 2, pattern[p+1] == c
		}
		return p + 1, c == '\\' // « \ » en fin de motif : un vrai antislash
	case '[':
		return matchClass(pattern, p+1, c)
	default:
		return p + 1, pattern[p] == c
	}
}

// matchClass lit une classe « [...] » qui commence à p (juste après le « [ ») et dit si c en fait
// partie. Une classe jamais fermée va jusqu'au bout du motif, comme chez Redis.
func matchClass(pattern string, p int, c byte) (int, bool) {
	not := p < len(pattern) && pattern[p] == '^'
	if not {
		p++
	}
	found := false
	for p < len(pattern) && pattern[p] != ']' {
		switch {
		case pattern[p] == '\\' && p+1 < len(pattern):
			found = found || pattern[p+1] == c
			p += 2
		case p+2 < len(pattern) && pattern[p+1] == '-' && pattern[p+2] != ']':
			lo, hi := pattern[p], pattern[p+2]
			if lo > hi {
				lo, hi = hi, lo // Redis accepte une plage à l'envers : [c-a] = [a-c]
			}
			found = found || (lo <= c && c <= hi)
			p += 3
		default:
			found = found || pattern[p] == c
			p++
		}
	}
	if p < len(pattern) {
		p++ // le « ] » final
	}
	return p, found != not
}
