package storage

import "math/bits"

// candidateSet is the record's chunk candidate set of one cut interval:
// one bit per chunk, and a summary of one bit per 64-chunk word
// that has any bit set. Setting a bit is O(1); walking the set is O(C + S/4096)
// (the summary's words, then only the words it names); clearing it is O(C).
// It is a superset: a bit stays set when the chunk later leaves the candidate
// kinds (committed, evicted), and the reader keeps only the chunks whose kind
// is still a candidate.
type candidateSet struct {
	words   []uint64
	summary []uint64
	n       int // bits set (a chunk counted once)
}

func newCandidateSet(chunks uint64) *candidateSet {
	w := (chunks + 63) / 64
	return &candidateSet{words: make([]uint64, w), summary: make([]uint64, (w+63)/64)}
}

func (s *candidateSet) set(chunk uint64) {
	w, b := chunk/64, uint64(1)<<(chunk%64)
	if s.words[w]&b != 0 {
		return
	}
	s.words[w] |= b
	s.summary[w/64] |= 1 << (w % 64)
	s.n++
}

func (s *candidateSet) has(chunk uint64) bool { return s.words[chunk/64]&(1<<(chunk%64)) != 0 }

// each calls f for every chunk in the set, in chunk order.
func (s *candidateSet) each(f func(chunk uint64)) {
	for si, sw := range s.summary {
		for sw != 0 {
			w := uint64(si)*64 + uint64(bits.TrailingZeros64(sw))
			sw &= sw - 1
			for word := s.words[w]; word != 0; word &= word - 1 {
				f(w*64 + uint64(bits.TrailingZeros64(word)))
			}
		}
	}
}

// wordAt is one non-empty word of a set: its index and its bits.
type wordAt struct{ w, bits uint64 }

// nonEmptyWords copies the set's non-empty words: O(summary + members/64),
// for a reader that lists the chunks after releasing the set's lock.
func (s *candidateSet) nonEmptyWords() []wordAt {
	var out []wordAt
	for si, sw := range s.summary {
		for sw != 0 {
			w := uint64(si)*64 + uint64(bits.TrailingZeros64(sw))
			sw &= sw - 1
			if word := s.words[w]; word != 0 {
				out = append(out, wordAt{w, word})
			}
		}
	}
	return out
}

// chunksOfWords lists the chunks of copied words, in chunk order.
func chunksOfWords(words []wordAt) []uint64 {
	var out []uint64
	for _, wa := range words {
		for word := wa.bits; word != 0; word &= word - 1 {
			out = append(out, wa.w*64+uint64(bits.TrailingZeros64(word)))
		}
	}
	return out
}

// or adds every chunk of o (same shape).
func (s *candidateSet) or(o *candidateSet) {
	o.each(s.set)
}

// clear empties the set, touching only the words it names.
func (s *candidateSet) clear() {
	for si, sw := range s.summary {
		for sw != 0 {
			w := uint64(si)*64 + uint64(bits.TrailingZeros64(sw))
			sw &= sw - 1
			s.words[w] = 0
		}
		s.summary[si] = 0
	}
	s.n = 0
}

// Len is the number of chunks in the set.
func (s *candidateSet) Len() int { return s.n }
