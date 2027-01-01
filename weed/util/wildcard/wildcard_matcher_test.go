package wildcard

import (
	"math/rand"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestMatchesWildcard(t *testing.T) {
	tests := []struct {
		name     string
		pattern  string
		str      string
		expected bool
	}{
		{"Exact match", "test", "test", true},
		{"Single wildcard", "*", "anything", true},
		{"Empty string with wildcard", "*", "", true},
		{"Prefix wildcard", "test*", "test123", true},
		{"Suffix wildcard", "*test", "123test", true},
		{"Middle wildcard", "test*123", "testABC123", true},
		{"Multiple wildcards", "test*abc*123", "testXYZabcDEF123", true},
		{"No match", "test*", "other", false},
		{"Single question mark", "test?", "test1", true},
		{"Multiple question marks", "test??", "test12", true},
		{"Question mark no match", "test?", "test12", false},
		{"Mixed wildcards", "test*abc?def", "testXYZabc1def", true},
		{"Empty pattern", "", "", true},
		{"Empty pattern with string", "", "test", false},
		{"Pattern with string empty", "test", "", false},
		{"Pattern with regex special chars", "test[abc]", "test[abc]", true},
		{"Pattern with dots", "test.txt", "test.txt", true},
		{"Pattern with dots and wildcard", "*.txt", "test.txt", true},
		{"Star in target at pattern star offset", "a/*", "a/*b", true},
		{"Star in target equals pattern", "a/*", "a/*", true},
		{"Star in target past pattern star offset", "a/*", "a/x*y", true},
		{"Question mark matches literal star", "a/?c", "a/*c", true},
		{"Star in target is not a wildcard", "ab*", "a*b", false},
		{"ARN pattern with star in key", "arn:aws:s3:::bucket/finance/*", "arn:aws:s3:::bucket/finance/*star.txt", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := MatchesWildcard(tt.pattern, tt.str)
			if got != tt.expected {
				t.Errorf("MatchesWildcard(%q, %q) = %v, want %v", tt.pattern, tt.str, got, tt.expected)
			}
		})
	}
}

func TestWildcardMatcherMatch(t *testing.T) {
	tests := []struct {
		name     string
		pattern  string
		inputs   []string
		expected []bool
	}{
		{"Simple star", "test*", []string{"test", "test123", "testing", "other"}, []bool{true, true, true, false}},
		{"Question mark", "test?", []string{"test1", "test2", "test", "test12"}, []bool{true, true, false, false}},
		{"Extension filter", "*.txt", []string{"file.txt", "test.txt", "file.doc", "txt"}, []bool{true, true, false, false}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, err := NewWildcardMatcher(tt.pattern)
			if err != nil {
				t.Fatalf("NewWildcardMatcher: %v", err)
			}
			for i, s := range tt.inputs {
				got := m.Match(s)
				if got != tt.expected[i] {
					t.Errorf("Match(%q) = %v, want %v", s, got, tt.expected[i])
				}
			}
		})
	}
}

func TestCompileWildcardPattern(t *testing.T) {
	tests := []struct {
		pattern string
		input   string
		want    bool
	}{
		{"s3:Get*", "s3:GetObject", true},
		{"s3:Get?bject", "s3:GetObject", true},
		{"s3:*Object*", "s3:GetObjectAcl", true},
		{"arn:aws:s3:::bucket/*", "arn:aws:s3:::bucket/x\ny.txt", true},
		{"arn:aws:s3:::bucket/secret*", "arn:aws:s3:::bucket/secret\n", true},
		{"arn:aws:s3:::bucket/a?b", "arn:aws:s3:::bucket/a\nb", true},
		{"arn:aws:s3:::bucket/a", "arn:aws:s3:::bucket/a\n", false},
	}
	for _, tt := range tests {
		t.Run(tt.pattern, func(t *testing.T) {
			re, err := CompileWildcardPattern(tt.pattern)
			if err != nil {
				t.Fatalf("CompileWildcardPattern: %v", err)
			}
			if got := re.MatchString(tt.input); got != tt.want {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFastMatchesWildcard(t *testing.T) {
	tests := []struct {
		pattern string
		input   string
		want    bool
	}{
		{"s3:Get*", "s3:GetObject", true},
		{"s3:Put*", "s3:GetObject", false},
		{"arn:aws:s3:::bucket/*", "arn:aws:s3:::bucket/file.txt", true},
		{"user:admin-*", "user:admin-john", true},
		{"user:admin-*", "user:guest-john", false},
	}
	for _, tt := range tests {
		t.Run(tt.pattern+"_"+tt.input, func(t *testing.T) {
			got := FastMatchesWildcard(tt.pattern, tt.input)
			if got != tt.want {
				t.Errorf("FastMatchesWildcard(%q, %q) = %v, want %v", tt.pattern, tt.input, got, tt.want)
			}
		})
	}
}

func TestWildcardMatcherCaching(t *testing.T) {
	m1, err := GetCachedWildcardMatcher("s3:Get*")
	if err != nil {
		t.Fatal(err)
	}
	m2, err := GetCachedWildcardMatcher("s3:Get*")
	if err != nil {
		t.Fatal(err)
	}
	if m1 != m2 {
		t.Error("expected same cached instance")
	}
	if !m1.Match("s3:GetObject") {
		t.Error("expected match")
	}
}

func TestWildcardMatcherCacheBounding(t *testing.T) {
	wildcardMatcherCache.ClearCache()
	orig := wildcardMatcherCache.maxSize
	wildcardMatcherCache.maxSize = 3
	defer func() {
		wildcardMatcherCache.maxSize = orig
		wildcardMatcherCache.ClearCache()
	}()
	for _, p := range []string{"p1", "p2", "p3"} {
		GetCachedWildcardMatcher(p)
	}
	size, maxSize := wildcardMatcherCache.GetCacheStats()
	if size != 3 {
		t.Errorf("expected size 3, got %d", size)
	}
	if maxSize != 3 {
		t.Errorf("expected maxSize 3, got %d", maxSize)
	}
	GetCachedWildcardMatcher("p4")
	size, _ = wildcardMatcherCache.GetCacheStats()
	if size != 3 {
		t.Errorf("expected size 3 after eviction, got %d", size)
	}
	wildcardMatcherCache.mu.RLock()
	defer wildcardMatcherCache.mu.RUnlock()
	if _, ok := wildcardMatcherCache.matchers["p1"]; ok {
		t.Error("p1 should have been evicted (LRU)")
	}
	if _, ok := wildcardMatcherCache.matchers["p4"]; !ok {
		t.Error("p4 should be in cache")
	}
}

func TestWildcardMatcherCacheLRU(t *testing.T) {
	wildcardMatcherCache.ClearCache()
	orig := wildcardMatcherCache.maxSize
	wildcardMatcherCache.maxSize = 3
	defer func() {
		wildcardMatcherCache.maxSize = orig
		wildcardMatcherCache.ClearCache()
	}()
	for _, p := range []string{"p1", "p2", "p3"} {
		GetCachedWildcardMatcher(p)
	}
	GetCachedWildcardMatcher("p1") // access p1 to make it most-recently used
	GetCachedWildcardMatcher("p4") // should evict p2 (now LRU)
	wildcardMatcherCache.mu.RLock()
	defer wildcardMatcherCache.mu.RUnlock()
	if _, ok := wildcardMatcherCache.matchers["p2"]; ok {
		t.Error("p2 should be evicted (least recently used)")
	}
	if _, ok := wildcardMatcherCache.matchers["p1"]; !ok {
		t.Error("p1 should remain (recently accessed)")
	}
	if _, ok := wildcardMatcherCache.matchers["p3"]; !ok {
		t.Error("p3 should remain")
	}
	if _, ok := wildcardMatcherCache.matchers["p4"]; !ok {
		t.Error("p4 should be in cache")
	}
}

func TestWildcardMatcherCacheClear(t *testing.T) {
	GetCachedWildcardMatcher("test")
	wildcardMatcherCache.ClearCache()
	size, _ := wildcardMatcherCache.GetCacheStats()
	if size != 0 {
		t.Errorf("expected 0 after clear, got %d", size)
	}
}

func BenchmarkMatchesWildcard(b *testing.B) {
	for i := 0; i < b.N; i++ {
		MatchesWildcard("s3:Get*", "s3:GetObject")
	}
}

func BenchmarkFastMatchesWildcard(b *testing.B) {
	for i := 0; i < b.N; i++ {
		FastMatchesWildcard("s3:Get*", "s3:GetObject")
	}
}

func TestMatchesExpandedWildcard(t *testing.T) {
	vars := regexp.MustCompile(`\$\{([^}]+)\}`)
	values := map[string]string{"${user}": "", "${star}": "*", "${q}": "?lice", "${mixed}": "Al*"}
	expand := func(v string) string {
		if s, ok := values[v]; ok {
			return s
		}
		return v
	}
	tests := []struct {
		pattern    string
		str        string
		ignoreCase bool
		want       bool
	}{
		{"home/${star}/*", "home/alice/secret", false, false},
		{"home/${star}/*", "home/*/own", false, true},
		{"${star}", "anything", false, false},
		{"${star}", "*", false, true},
		{"home/${q}/*", "home/alice/x", false, false},
		{"home/${q}/*", "home/?lice/x", false, true},
		{"home/${user}*", "home/anyone", false, true},
		{"home/${unset}/*", "home/${unset}/x", false, false},
		{"*${unset}", "home/${unset}", false, false},
		{"home/${unset}/*", "home/alice/x", false, false},
		{"Home/${mixed}/?", "home/al*/x", true, true},
		{"Home/${mixed}/?", "home/alice/x", true, false},
		{"plain*", "plain-text", false, true},
	}
	for _, tt := range tests {
		if got := MatchesExpandedWildcard(tt.pattern, vars, expand, tt.str, tt.ignoreCase); got != tt.want {
			t.Errorf("MatchesExpandedWildcard(%q, %q, ignoreCase=%v) = %v, want %v", tt.pattern, tt.str, tt.ignoreCase, got, tt.want)
		}
	}
}

// matchesBacktracking tries the rest of the pattern at every offset.
func matchesBacktracking(pattern string, literal []bool, str string) bool {
	if pattern == "" {
		return str == ""
	}
	if isWildcardAt([]byte(pattern), literal, 0, '*') {
		for i := 0; i <= len(str); i++ {
			if matchesBacktracking(pattern[1:], literal[1:], str[i:]) {
				return true
			}
		}
		return false
	}
	return str != "" && (isWildcardAt([]byte(pattern), literal, 0, '?') || pattern[0] == str[0]) &&
		matchesBacktracking(pattern[1:], literal[1:], str[1:])
}

func TestMatchWildcardStringAgreesWithBacktracking(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	text := func(alphabet string, maxLen int) string {
		b := make([]byte, rng.Intn(maxLen+1))
		for i := range b {
			b[i] = alphabet[rng.Intn(len(alphabet))]
		}
		return string(b)
	}
	matches := 0
	for range 300000 {
		pattern, str := text("aaabb**?", 9), text("aaaabb*?", 12)
		literal := make([]bool, len(pattern))
		for i := range literal {
			literal[i] = rng.Intn(4) == 0
		}
		want := matchesBacktracking(pattern, literal, str)
		if got := matchWildcardString(pattern, literal, str); got != want {
			t.Fatalf("pattern %q, literal %v, str %q: %v, want %v", pattern, literal, str, got, want)
		}
		if want {
			matches++
		}
	}
	if matches < 10000 {
		t.Errorf("only %d of the cases match", matches)
	}
}

// A request supplies both the value and, through a variable, most of the pattern.
func TestMatchesExpandedWildcardCostIsLinear(t *testing.T) {
	const n = 400000
	vars := regexp.MustCompile(`\$\{([^}]+)\}`)
	as := strings.Repeat("a", n)
	start := time.Now()
	for _, pattern := range []string{"*${v}", "*${v}*", "*?${v}*", "*${v}?${v}*", "*a?${v}*b"} {
		if MatchesExpandedWildcard(pattern, vars, func(string) string { return as[:n/3] + "b" }, as, false) {
			t.Errorf("%s matches", pattern)
		}
	}
	// The expanded text would take 20 GB.
	if MatchesExpandedWildcard(strings.Repeat("${v}", 50000), vars, func(string) string { return as }, as, false) {
		t.Error("a longer text matches")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("took %v", elapsed)
	}
}

// A '?' stands for one character, whatever its number of bytes.
func TestQuestionMarkMatchesOneCharacter(t *testing.T) {
	vars := regexp.MustCompile(`\$\{([^}]+)\}`)
	for _, tt := range []struct {
		pattern, str string
		want         bool
	}{
		{"b/?.txt", "b/\u00e9.txt", true},
		{"b/?.txt", "b/\u65e5.txt", true},
		{"b/?.txt", "b/\U0001f600.txt", true},
		{"b/??.txt", "b/\u00e9.txt", false},
		{"b/?.txt", "b/e\u0301.txt", false}, // two characters
		{"b/?.txt", "b/\n.txt", true},
		{"b/?.txt", "b/\xff.txt", true},
		{"b/?.txt", "b/\xff\xfe.txt", false},
		{"b/?\u00e9*", "b/\u65e5\u00e9x", true},
		{"*/?\u00e9?*", "\u00e9/\u00e9\u00e9/\u65e5\u00e9x", true},
		{"b/?\ufffd", "b/\u00e9\xff", false},
		{"b/?${v}", "b/\u00e9?", true}, // ${v} has the value ?
		{"b/?${v}", "b/\u00e9\u00e9", false},
		{"b/*\u00e9", "b/\u00e9", true},
	} {
		regex, err := CompileWildcardPattern(tt.pattern)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(tt.pattern, "$") {
			if got := MatchesExpandedWildcard(tt.pattern, vars, func(string) string { return "?" }, tt.str, false); got != tt.want {
				t.Errorf("%q on %q: got %v", tt.pattern, tt.str, got)
			}
			continue
		}
		if got := MatchesWildcard(tt.pattern, tt.str); got != tt.want {
			t.Errorf("%q on %q: got %v", tt.pattern, tt.str, got)
		}
		if got := regex.MatchString(tt.str); got != tt.want && !strings.Contains(tt.pattern, "\ufffd") {
			t.Errorf("as a regular expression, %q on %q: got %v", tt.pattern, tt.str, got)
		}
	}
}

// Both searches of findSegment find the first place, also for segments of several words.
func TestFindBitParallelAgreesWithEachOffset(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	found := 0
	for range 20000 {
		alphabet := []rune("ab\u00e9?")[rng.Intn(3):]
		str := make([]rune, 1+rng.Intn(400))
		for i := range str {
			str[i] = alphabet[rng.Intn(len(alphabet))]
		}
		// A piece of str, mostly, with some characters replaced.
		from := rng.Intn(len(str))
		pattern := slices.Clone(str[from : from+1+rng.Intn(len(str)-from)])
		literal := make([]bool, len(pattern))
		for i := range pattern {
			literal[i] = rng.Intn(3) > 0
			if rng.Intn(3) == 0 {
				pattern[i], literal[i] = '?', false
			} else if rng.Intn(300) == 0 {
				pattern[i] = 'a'
			}
		}
		pos := rng.Intn(len(str) - len(pattern) + 1)
		want := -1
		for at := pos; at <= len(str)-len(pattern) && want < 0; at++ {
			if segmentMatchesAt(pattern, literal, 0, len(pattern), str, at) {
				want = at
			}
		}
		if got := findBitParallel(pattern, literal, 0, len(pattern), str, pos); got != want {
			t.Fatalf("findBitParallel(%q, %v, %q, %d) = %d, want %d", string(pattern), literal, string(str), pos, got, want)
		}
		if got := findSegment(pattern, literal, 0, len(pattern), str, pos); got != want {
			t.Fatalf("findSegment(%q, %v, %q, %d) = %d, want %d", string(pattern), literal, string(str), pos, got, want)
		}
		if want >= 0 {
			found++
		}
	}
	if found < 5000 {
		t.Errorf("only %d of the segments are found", found)
	}
}

// Each text between two '?' used to be searched for on its own in the whole value.
func TestManyQuestionMarksOnALongValue(t *testing.T) {
	const n = 4500
	pattern := "*" + strings.Repeat("a?", n) + "b" + strings.Repeat("?a", n) + "*"
	value := strings.Repeat("a", 2*n) + strings.Repeat("ab", 1<<19)
	if MatchesWildcard(pattern, value) {
		t.Error("matches without a b in the middle of the a")
	}
	if !MatchesWildcard(pattern, value+strings.Repeat("a", 2*n)+"b"+strings.Repeat("a", 2*n)) {
		t.Error("does not match at the end")
	}
}
