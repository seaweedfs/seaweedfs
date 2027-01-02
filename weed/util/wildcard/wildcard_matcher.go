package wildcard

import (
	"regexp"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// WildcardMatcher provides unified wildcard matching functionality.
type WildcardMatcher struct {
	useRegex bool
	regex    *regexp.Regexp
	pattern  string
}

// WildcardMatcherCache provides caching for WildcardMatcher instances.
type WildcardMatcherCache struct {
	mu          sync.RWMutex
	matchers    map[string]*WildcardMatcher
	maxSize     int
	accessOrder []string
}

// NewWildcardMatcherCache creates a new WildcardMatcherCache with a configurable maxSize.
func NewWildcardMatcherCache(maxSize int) *WildcardMatcherCache {
	if maxSize <= 0 {
		maxSize = 1000
	}
	return &WildcardMatcherCache{
		matchers: make(map[string]*WildcardMatcher),
		maxSize:  maxSize,
	}
}

var wildcardMatcherCache = NewWildcardMatcherCache(1000)

// GetCachedWildcardMatcher gets or creates a cached WildcardMatcher for the given pattern.
func GetCachedWildcardMatcher(pattern string) (*WildcardMatcher, error) {
	wildcardMatcherCache.mu.RLock()
	if matcher, exists := wildcardMatcherCache.matchers[pattern]; exists {
		wildcardMatcherCache.mu.RUnlock()
		wildcardMatcherCache.updateAccessOrder(pattern)
		return matcher, nil
	}
	wildcardMatcherCache.mu.RUnlock()

	wildcardMatcherCache.mu.Lock()
	defer wildcardMatcherCache.mu.Unlock()

	if matcher, exists := wildcardMatcherCache.matchers[pattern]; exists {
		wildcardMatcherCache.updateAccessOrderLocked(pattern)
		return matcher, nil
	}

	matcher, err := NewWildcardMatcher(pattern)
	if err != nil {
		return nil, err
	}

	if len(wildcardMatcherCache.matchers) >= wildcardMatcherCache.maxSize {
		wildcardMatcherCache.evictLeastRecentlyUsed()
	}

	wildcardMatcherCache.matchers[pattern] = matcher
	wildcardMatcherCache.accessOrder = append(wildcardMatcherCache.accessOrder, pattern)
	return matcher, nil
}

func (c *WildcardMatcherCache) updateAccessOrder(pattern string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.updateAccessOrderLocked(pattern)
}

func (c *WildcardMatcherCache) updateAccessOrderLocked(pattern string) {
	for i, p := range c.accessOrder {
		if p == pattern {
			c.accessOrder = append(c.accessOrder[:i], c.accessOrder[i+1:]...)
			break
		}
	}
	c.accessOrder = append(c.accessOrder, pattern)
}

func (c *WildcardMatcherCache) evictLeastRecentlyUsed() {
	if len(c.accessOrder) == 0 {
		return
	}
	lruPattern := c.accessOrder[0]
	c.accessOrder = c.accessOrder[1:]
	delete(c.matchers, lruPattern)
}

func (c *WildcardMatcherCache) ClearCache() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.matchers = make(map[string]*WildcardMatcher)
	c.accessOrder = c.accessOrder[:0]
}

func (c *WildcardMatcherCache) GetCacheStats() (size int, maxSize int) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.matchers), c.maxSize
}

// NewWildcardMatcher creates a new wildcard matcher for the given pattern.
func NewWildcardMatcher(pattern string) (*WildcardMatcher, error) {
	matcher := &WildcardMatcher{pattern: pattern, useRegex: false}
	return matcher, nil
}

// Match checks if a string matches the wildcard pattern.
func (m *WildcardMatcher) Match(str string) bool {
	if m.useRegex {
		return m.regex.MatchString(str)
	}
	return matchWildcardString(m.pattern, nil, str)
}

// MatchesWildcard provides a simple function interface for wildcard matching.
func MatchesWildcard(pattern, str string) bool {
	return matchWildcardString(pattern, nil, str)
}

// MatchesExpandedWildcard matches str against pattern after replacing each
// match of vars with expand(match). The replacement text is matched literally,
// so only '*' and '?' written in pattern itself act as wildcards. A pattern with
// one that expand returns unchanged, as it has no value, matches nothing. It runs for
// every value of a request: expand should return a stored string, not a copy.
func MatchesExpandedWildcard(pattern string, vars *regexp.Regexp, expand func(string) string, str string, ignoreCase bool) bool {
	if ignoreCase {
		str = strings.ToLower(str)
	}
	locs := vars.FindAllStringIndex(pattern, -1)
	if len(locs) == 0 {
		if ignoreCase {
			pattern = strings.ToLower(pattern)
		}
		return matchWildcardString(pattern, nil, str)
	}
	var expanded strings.Builder
	var literal []bool
	add := func(s string, isLiteral bool) {
		if ignoreCase {
			s = strings.ToLower(s)
		}
		expanded.WriteString(s)
		for range len(s) {
			literal = append(literal, isLiteral)
		}
	}
	prev, replaced := 0, 0
	for _, loc := range locs {
		value := expand(pattern[loc[0]:loc[1]])
		if value == pattern[loc[0]:loc[1]] {
			return false
		}
		// Text that str has no room for never matches, so do not copy it.
		// Lowercasing leaves at least one byte of each rune.
		if replaced += len(value); replaced > utf8.UTFMax*len(str) {
			return false
		}
		add(pattern[prev:loc[0]], false)
		add(value, true)
		prev = loc[1]
	}
	add(pattern[prev:], false)
	return matchWildcardString(expanded.String(), literal, str)
}

// FastMatchesWildcard uses a cached WildcardMatcher for repeated pattern matching.
func FastMatchesWildcard(pattern, str string) bool {
	matcher, err := GetCachedWildcardMatcher(pattern)
	if err != nil {
		glog.Errorf("Error getting cached WildcardMatcher for pattern %s: %v. Falling back to MatchesWildcard.", pattern, err)
		return MatchesWildcard(pattern, str)
	}
	return matcher.Match(str)
}

// CompileWildcardPattern converts a wildcard pattern to a compiled regex.
func CompileWildcardPattern(pattern string) (*regexp.Regexp, error) {
	return compileWildcardPattern(pattern)
}

// character is a byte, or a rune where a '?' may stand for one of several bytes.
type character interface{ byte | rune }

func isWildcardAt[C character](pattern []C, literal []bool, i int, c C) bool {
	return pattern[i] == c && (literal == nil || !literal[i])
}

func matchWildcardString(pattern string, literal []bool, str string) bool {
	if len(pattern) == 1 && isWildcardAt([]byte(pattern), literal, 0, '*') {
		return true
	}
	if pattern == str {
		return true
	}
	if strings.Contains(pattern, "?") && strings.ContainsFunc(str, func(r rune) bool { return r >= utf8.RuneSelf }) {
		patternRunes, literalRunes := runes(pattern, literal)
		strRunes, _ := runes(str, nil)
		return matchSegments(patternRunes, literalRunes, strRunes)
	}
	return matchSegments([]byte(pattern), literal, []byte(str))
}

// runes returns the characters of s, and which of them are literal. A byte that is not
// UTF-8 is a character of its own, unlike any other.
func runes(s string, literal []bool) (characters []rune, isLiteral []bool) {
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			r = utf8.MaxRune + 1 + rune(s[i])
		}
		characters = append(characters, r)
		if literal != nil {
			isLiteral = append(isLiteral, literal[i])
		}
		i += size
	}
	return characters, isLiteral
}

func matchSegments[C character](pattern []C, literal []bool, str []C) bool {
	// The stars cut the pattern into segments: the first one starts str, the last
	// one ends it, and each one between takes the first place left. Trying the rest
	// of the pattern at every offset would cost pattern times str, and one request
	// can supply both through policy variables.
	pos := 0
	for start := 0; ; {
		end := start
		for end < len(pattern) && !isWildcardAt(pattern, literal, end, '*') {
			end++
		}
		lastPos := len(str) - (end - start)
		switch {
		case lastPos < pos:
			return false
		case end == len(pattern):
			return (start > 0 || lastPos == 0) && segmentMatchesAt(pattern, literal, start, end, str, lastPos)
		case start == 0:
			if !segmentMatchesAt(pattern, literal, start, end, str, 0) {
				return false
			}
		default:
			if pos = findSegment(pattern, literal, start, end, str, pos); pos < 0 {
				return false
			}
		}
		pos += end - start
		start = end + 1
	}
}

func segmentMatchesAt[C character](pattern []C, literal []bool, start, end int, str []C, pos int) bool {
	for i := start; i < end; i++ {
		if pattern[i] != str[pos+i-start] && !isWildcardAt(pattern, literal, i, '?') {
			return false
		}
	}
	return true
}

// findSegment returns the first offset of str from pos on where pattern[start:end],
// which has no star, matches, or -1. The text between two '?' is searched as one
// run, and no run reads a byte of str twice. With many runs, all characters of the
// segment are followed together, 64 to a word.
func findSegment[C character](pattern []C, literal []bool, start, end int, str []C, pos int) int {
	var runs []textRun[C]
	for i := start; i < end; i++ {
		runStart := i
		for i < end && !isWildcardAt(pattern, literal, i, '?') {
			i++
		}
		if i > runStart {
			runs = append(runs, newTextRun(pattern[runStart:i], runStart-start))
		}
	}
	if len(runs) > wordsFor(end-start) {
		return findBitParallel(pattern, literal, start, end, str, pos)
	}
	lastPos := len(str) - (end - start)
	for agreed, i := 0, 0; agreed < len(runs); i = (i + 1) % len(runs) {
		next := runs[i].index(str, pos+runs[i].offset) - runs[i].offset
		if next > lastPos {
			return -1
		}
		if next > pos {
			pos, agreed = next, 0
		}
		agreed++
	}
	return pos
}

func wordsFor(bits int) int { return (bits + 63) / 64 }

// findBitParallel is findSegment with the Shift-And algorithm: bit i of state tells
// that the last i+1 characters of str match the first i+1 of the segment.
func findBitParallel[C character](pattern []C, literal []bool, start, end int, str []C, pos int) int {
	words := wordsFor(end - start)
	wild := make([]uint64, words)
	places := make(map[C][]int)
	for i := start; i < end; i++ {
		if bit := i - start; isWildcardAt(pattern, literal, i, '?') {
			wild[bit/64] |= 1 << (bit % 64)
		} else {
			places[pattern[i]] = append(places[pattern[i]], bit)
		}
	}
	// Only characters with more places than words, at most 64, get a mask of their own,
	// so the masks do not take more room than the segment.
	masks := make(map[C][]uint64)
	for c, bits := range places {
		if len(bits) > words {
			mask := slices.Clone(wild)
			for _, bit := range bits {
				mask[bit/64] |= 1 << (bit % 64)
			}
			masks[c] = mask
			delete(places, c)
		}
	}
	state, shifted := make([]uint64, words), make([]uint64, words)
	lastBit := end - start - 1
	for i := pos; i < len(str); i++ {
		mask, found := masks[str[i]]
		if !found {
			mask = wild
		}
		carry := uint64(1)
		for w, bits := range state {
			shifted[w] = bits<<1 | carry
			carry = bits >> 63
			state[w] = shifted[w] & mask[w]
		}
		for _, bit := range places[str[i]] {
			state[bit/64] |= shifted[bit/64] & (1 << (bit % 64))
		}
		if state[lastBit/64]&(1<<(lastBit%64)) != 0 {
			return i - lastBit
		}
	}
	return -1
}

// textRun finds text with Knuth-Morris-Pratt and keeps its place between calls.
// strings.Index can fall back to a hash of a known base, which a client can
// make collide at every offset.
type textRun[C character] struct {
	text    []C
	offset  int   // of text in its segment
	border  []int // border[i] is the length of the longest proper prefix of text[:i+1] that also ends it
	read    int   // how much of the target is read
	matched int   // how much of text the target has just before read
}

func newTextRun[C character](text []C, offset int) textRun[C] {
	border := make([]int, len(text))
	for i, k := 1, 0; i < len(text); i++ {
		for k > 0 && text[i] != text[k] {
			k = border[k-1]
		}
		if text[i] == text[k] {
			k++
		}
		border[i] = k
	}
	return textRun[C]{text: text, offset: offset, border: border}
}

// index returns where text first occurs in str from from on, or len(str).
// from must not decrease between calls.
func (r *textRun[C]) index(str []C, from int) int {
	if r.read < from {
		r.read, r.matched = from, 0
	}
	for r.read-r.matched < from {
		r.matched = r.border[r.matched-1]
	}
	for ; r.matched < len(r.text); r.read++ {
		if r.read == len(str) {
			return len(str)
		}
		for r.matched > 0 && r.text[r.matched] != str[r.read] {
			r.matched = r.border[r.matched-1]
		}
		if r.text[r.matched] == str[r.read] {
			r.matched++
		}
	}
	return r.read - r.matched
}

func compileWildcardPattern(pattern string) (*regexp.Regexp, error) {
	escaped := regexp.QuoteMeta(pattern)
	escaped = strings.ReplaceAll(escaped, `\*`, `.*`)
	escaped = strings.ReplaceAll(escaped, `\?`, `.`)
	escaped = "(?s)^" + escaped + "$"
	return regexp.Compile(escaped)
}
