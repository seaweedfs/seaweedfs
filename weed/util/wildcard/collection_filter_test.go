package wildcard

import (
	"reflect"
	"testing"
)

func TestCompileCollectionMatcher(t *testing.T) {
	cases := []struct {
		filter  string
		matches []string
		misses  []string
	}{
		{filter: "", matches: []string{"", "photos"}},
		{filter: "*", matches: []string{"", "photos"}},
		{filter: string(CollectionFilterAll), matches: []string{"", "photos"}},
		{filter: string(CollectionFilterEach), matches: []string{"", "photos"}},
		{filter: "photos", matches: []string{"photos"}, misses: []string{"", "photos-backup", "myphotos"}},
		{filter: "collection-a,collection-b", matches: []string{"collection-a", "collection-b"}, misses: []string{"collection-c"}},
		{filter: " collection-a , collection-b ,", matches: []string{"collection-a", "collection-b"}, misses: []string{"collection-c"}},
		{filter: "photos*,videos", matches: []string{"photos", "photos-backup", "videos"}, misses: []string{"clips"}},
		{filter: "photo?", matches: []string{"photos"}, misses: []string{"photo", "photos-backup"}},
		// A regex entry matches the whole name unless it anchors itself.
		{filter: "photos|videos", matches: []string{"photos", "videos"}, misses: []string{"photos-backup"}},
		{filter: "^photos", matches: []string{"photos", "photos-backup"}, misses: []string{"videos"}},
		{filter: "photos-.*,videos", matches: []string{"photos-backup", "videos"}, misses: []string{"photos"}},
		// A dot is part of a collection name unless it is quantified.
		{filter: "my.bucket", matches: []string{"my.bucket"}, misses: []string{"my-bucket", "myxbucket"}},
		{filter: "my.bucket,videos", matches: []string{"my.bucket", "videos"}, misses: []string{"my-bucket"}},
		// A name made of regex syntax is still reachable by its own spelling.
		{filter: "logs(2024)", matches: []string{"logs(2024)", "logs2024"}, misses: []string{"logs"}},
		// Escaping reaches a name whose regex syntax does not parse on its own.
		{filter: `logs\(2024`, matches: []string{"logs(2024"}, misses: []string{"logs2024", "logs"}},
		// A comma inside a character class or a repetition count is not a separator.
		{filter: "bucket[0-9]{1,3}", matches: []string{"bucket1", "bucket123"}, misses: []string{"bucket", "bucketx", "bucket1234"}},
		{filter: "[a,b]", matches: []string{"a", "b", ","}, misses: []string{"ab", "c"}},
		{filter: "bucket[0-9]{1,3},videos", matches: []string{"bucket7", "videos"}, misses: []string{"bucketx"}},
		{filter: "bucket(foo,bar)", matches: []string{"bucketfoo,bar", "bucket(foo,bar)"}, misses: []string{"bucketfoo"}},
		{filter: "logs(2024),videos", matches: []string{"logs(2024)", "logs2024", "videos"}, misses: []string{"logs"}},
		{filter: "(a[)],b)", matches: []string{"a),b"}, misses: []string{"a", "b"}},
		{filter: "(a[]),],b)", matches: []string{"a],b", "a),b"}, misses: []string{"a,b"}},
		{filter: "x[[:alpha:],b]y", matches: []string{"xay", "xby", "x,y"}, misses: []string{"xy"}},
		// A comma separates entries unless it is escaped, so a name holding one is
		// reachable as "\(a\,b\)".
		{filter: `\(a\,b\)`, matches: []string{"(a,b)"}, misses: []string{"(a", "b)"}},
		// An unclosed brace is a literal in a name, so the comma after it still separates.
		{filter: "foo{bar,videos", matches: []string{"foo{bar", "videos"}, misses: []string{"foo"}},
		{filter: "foo{2,videos", matches: []string{"foo{2", "videos"}, misses: []string{"foo"}},
		{filter: CollectionDefault, matches: []string{""}, misses: []string{"photos"}},
		{filter: "photos," + CollectionDefault, matches: []string{"photos", ""}, misses: []string{"videos"}},
	}

	for _, c := range cases {
		matcher, err := CompileCollectionMatcher(c.filter)
		if err != nil {
			t.Fatalf("CompileCollectionMatcher(%q): %v", c.filter, err)
		}
		for _, collection := range c.matches {
			if !matcher.Matches(collection) {
				t.Errorf("filter %q should match collection %q", c.filter, collection)
			}
		}
		for _, collection := range c.misses {
			if matcher.Matches(collection) {
				t.Errorf("filter %q should not match collection %q", c.filter, collection)
			}
		}
	}
}

func TestCompileCollectionMatcherInvalidEntry(t *testing.T) {
	for _, filter := range []string{"photos,[invalid", ",", ", ,"} {
		if _, err := CompileCollectionMatcher(filter); err == nil {
			t.Errorf("filter %q should not compile", filter)
		}
	}
}

func TestExpandCollectionFilter(t *testing.T) {
	listed := []string{"photos", "photos-backup", "videos"}
	cases := []struct {
		filter string
		want   []string
	}{
		// Match-all forms return the candidates.
		{"", listed},
		{"*", listed},
		{string(CollectionFilterEach), listed},
		// A literal name passes through even when unlisted — the listing only
		// covers collections with registered volumes.
		{"photos", []string{"photos"}},
		{"archived", []string{"archived"}},
		{CollectionDefault, []string{""}},
		{"photos," + CollectionDefault, []string{"photos", ""}},
		// Patterns resolve only against listed names; a literal in the same
		// list still passes through.
		{"photos*", []string{"photos", "photos-backup"}},
		{"photos*,archived", []string{"archived", "photos", "photos-backup"}},
		{"^videos$", []string{"videos"}},
	}
	for _, c := range cases {
		got, err := ExpandCollectionFilter(c.filter, listed)
		if err != nil {
			t.Fatalf("ExpandCollectionFilter(%q): %v", c.filter, err)
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("ExpandCollectionFilter(%q) = %v, want %v", c.filter, got, c.want)
		}
	}
}

func TestCollectionMatcherNames(t *testing.T) {
	for filter, want := range map[string]bool{
		"_meta":                        true,
		"photos, _meta":                true,
		"":                             false,
		"*":                            false,
		"_m*":                          false,
		"_default":                     false,
		"^(_meta|logs,_meta,archive)$": false,
	} {
		matcher, err := CompileCollectionMatcher(filter)
		if err != nil {
			t.Fatal(err)
		}
		if got := matcher.Names("_meta"); got != want {
			t.Errorf("filter %q names _meta: %v, want %v", filter, got, want)
		}
		if got := matcher.Names(""); got != (filter == "_default") {
			t.Errorf("filter %q names the default collection: %v", filter, got)
		}
	}

	matcher, err := CompileCollectionMatcher("west_logs(2024)")
	if err != nil {
		t.Fatal(err)
	}
	if !matcher.Names("west_logs(2024)") {
		t.Error("a name with regex syntax is not taken as a name")
	}
	if matcher.Names("west_logs2024") {
		t.Error("a match of the regex is taken as its name")
	}

	for filter, want := range map[string]bool{
		`logs\(2024`:            true,
		`photos, ^logs\(2024$`:  true,
		`logs\(2024|logs\(2025`: false,
		`logs\(\d+`:             false,
		`(?i)logs\(2024`:        false,
		`^logs\(2024`:           false,
		`logs\(2024$`:           false,
		`logs\(202`:             false,
	} {
		matcher, err := CompileCollectionMatcher(filter)
		if err != nil {
			t.Fatal(err)
		}
		if got := matcher.Names("logs(2024"); got != want {
			t.Errorf("filter %q names logs(2024: %v, want %v", filter, got, want)
		}
	}
}
