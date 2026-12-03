package timebound

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// The registry's file and its columns.
const (
	registryPath = "docs/time-bounds.tsv"
	tracePath    = ".github/model-code-trace.tsv"
	header       = "path\tfunc\tkind\tn\tline\tclass\tmodel\tnote"
)

// The classes a bound may have.
var classes = map[string]string{
	"per-call":              "one request, RPC, frame, command or chunk",
	"no-progress-window":    "renewed while the work progresses",
	"availability-contract": "a bound promised to a guest, peer or operator",
	"control-timer":         "a schedule, poll, backoff or batching delay",
	"pending-fix":           "a fixed total around sized work; names its fix PR or the measurement owed; none may remain at the v1.1 tag",
	"ruled-total":           "a fixed total accepted for v1.1; cites the release-note line that states it",
}

// unclassified marks a row the update mode added for a new site; it never passes.
const unclassified = "unclassified"

type row struct {
	site
	Class, Model, Note string
	lineNo             int // in the registry file
}

var (
	actionRe   = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$`)
	prRe       = regexp.MustCompile(`#[0-9]+\b`)
	citationRe = regexp.MustCompile(`^(docs/[A-Za-z0-9_./-]+\.md): "([^"]+)"$`)
	spaceRe    = regexp.MustCompile(`\s+`)
)

// parseRegistry reads the registry text: comment lines (#), the header, then one row per site.
func parseRegistry(text string) (comments []string, rows []row, err error) {
	seenHeader := false
	for i, line := range strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n") {
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#") {
			comments = append(comments, line)
			continue
		}
		if !seenHeader {
			if line != header {
				return nil, nil, fmt.Errorf("%s:%d: header %q, want %q", registryPath, i+1, line, header)
			}
			seenHeader = true
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 8 {
			return nil, nil, fmt.Errorf("%s:%d: %d columns, want 8", registryPath, i+1, len(f))
		}
		n, err1 := strconv.Atoi(f[3])
		ln, err2 := strconv.Atoi(f[4])
		if err1 != nil || err2 != nil {
			return nil, nil, fmt.Errorf("%s:%d: n and line must be numbers", registryPath, i+1)
		}
		rows = append(rows, row{site: site{Path: f[0], Func: f[1], Kind: f[2], Ordinal: n, Line: ln},
			Class: f[5], Model: f[6], Note: f[7], lineNo: i + 1})
	}
	if !seenHeader {
		return nil, nil, fmt.Errorf("%s: no header", registryPath)
	}
	return comments, rows, nil
}

// parseTrace reads the model-code trace: path -> its model actions.
func parseTrace(text string) map[string]map[string]bool {
	out := map[string]map[string]bool{}
	for _, line := range strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 2 {
			continue
		}
		if out[f[0]] == nil {
			out[f[0]] = map[string]bool{}
		}
		out[f[0]][f[1]] = true
	}
	return out
}

// check returns every problem with the registry against the scanned sites.
// readDoc returns a repository file's text (for ruled-total citations).
func check(sites []site, rows []row, trace map[string]map[string]bool, readDoc func(string) (string, error)) []string {
	var problems []string
	bad := func(format string, a ...any) { problems = append(problems, fmt.Sprintf(format, a...)) }
	byKey := map[string]row{}
	for _, r := range rows {
		if _, dup := byKey[r.key()]; dup {
			bad("%s:%d: duplicate row for %s", registryPath, r.lineNo, r.key())
		}
		byKey[r.key()] = r
	}
	allActions := map[string]bool{}
	for _, acts := range trace {
		for a := range acts {
			allActions[a] = true
		}
	}
	seen := map[string]bool{}
	for _, s := range sites {
		r, ok := byKey[s.key()]
		if !ok {
			bad("%s:%d: %s in %s is not in %s (add a row naming its class and model row; TIME_BOUNDS_UPDATE=1 adds it as %s)",
				s.Path, s.Line, s.Kind, s.Func, registryPath, unclassified)
			continue
		}
		seen[s.key()] = true
		if r.Line != s.Line {
			bad("%s:%d: %s in %s is listed at line %d (refresh with TIME_BOUNDS_UPDATE=1)", s.Path, s.Line, s.Kind, s.Func, r.Line)
		}
		if r.Class == "per-call" && len(s.Loops) > 0 {
			bad("%s:%d: per-call %s in %s, but its function then loops over chunks or objects (%s): a total around sized work is not per-call",
				s.Path, s.Line, s.Kind, s.Func, strings.Join(s.Loops, "; "))
		}
	}
	for _, r := range rows {
		where := fmt.Sprintf("%s:%d (%s %s in %s)", registryPath, r.lineNo, r.Path, r.Kind, r.Func)
		if !seen[r.key()] {
			bad("%s: no such bound in the code any more; remove the row", where)
		}
		if _, ok := classes[r.Class]; !ok {
			bad("%s: class %q; want one of %s", where, r.Class, strings.Join(sortedKeys(classes), ", "))
		}
		switch r.Class {
		case "pending-fix":
			if !prRe.MatchString(r.Note) && !strings.HasPrefix(r.Note, "unmeasured: ") {
				bad("%s: a pending-fix row names its fix PR (#N), or starts \"unmeasured: \" with the measurement owed", where)
			}
		case "ruled-total":
			m := citationRe.FindStringSubmatch(r.Note)
			if m == nil {
				bad(`%s: a ruled-total row cites the line that states it: docs/<file>.md: "<words in it>"`, where)
				break
			}
			text, err := readDoc(m[1])
			if err != nil {
				bad("%s: cited %s: %v", where, m[1], err)
			} else if !strings.Contains(spaceRe.ReplaceAllString(text, " "), spaceRe.ReplaceAllString(m[2], " ")) {
				bad("%s: %s does not say %q", where, m[1], m[2])
			}
		default:
			if strings.TrimSpace(r.Note) == "" {
				bad("%s: the note says what the bound covers", where)
			}
		}
		problems = append(problems, checkModel(where, r, trace, allActions)...)
	}
	return problems
}

// checkModel: the model cell cites the file's model actions (Module.Action; several joined by "; "), or, for a file
// no model row maps, NONE: <reason>.
func checkModel(where string, r row, trace map[string]map[string]bool, all map[string]bool) []string {
	mapped := trace[r.Path]
	if strings.HasPrefix(r.Model, "NONE:") {
		if mapped != nil {
			return []string{fmt.Sprintf("%s: %s is mapped to model rows (%s); cite one, not NONE", where, r.Path, strings.Join(sortedKeys(mapped), "; "))}
		}
		if len(strings.TrimSpace(strings.TrimPrefix(r.Model, "NONE:"))) < 10 {
			return []string{fmt.Sprintf("%s: NONE needs a reason of at least 10 characters", where)}
		}
		return nil
	}
	var out []string
	cited := false
	for _, a := range strings.Split(r.Model, ";") {
		a = strings.TrimSpace(a)
		switch {
		case !actionRe.MatchString(a):
			out = append(out, fmt.Sprintf("%s: model %q is not Module.Action", where, a))
		case !all[a]:
			out = append(out, fmt.Sprintf("%s: model %q is no row of %s", where, a, tracePath))
		case mapped[a]:
			cited = true
		}
	}
	if mapped != nil && !cited && len(out) == 0 {
		out = append(out, fmt.Sprintf("%s: cite one of %s's model rows (%s)", where, r.Path, strings.Join(sortedKeys(mapped), "; ")))
	}
	return out
}

// update rewrites the registry for the scanned sites: listed rows keep their class, model and note with refreshed
// line numbers, rows for vanished sites are dropped, and new sites are appended as unclassified.
func update(comments []string, sites []site, rows []row, trace map[string]map[string]bool) string {
	byKey := map[string]row{}
	for _, r := range rows {
		byKey[r.key()] = r
	}
	var b strings.Builder
	for _, c := range comments {
		b.WriteString(c + "\n")
	}
	b.WriteString(header + "\n")
	for _, s := range sites {
		r, ok := byKey[s.key()]
		if !ok {
			r = row{Class: unclassified, Model: "NONE: no model row maps this file yet", Note: "classify this new bound"}
			if acts := trace[s.Path]; acts != nil {
				r.Model = strings.Join(sortedKeys(acts), "; ")
			}
		}
		fmt.Fprintf(&b, "%s\t%s\t%s\t%d\t%d\t%s\t%s\t%s\n", s.Path, s.Func, s.Kind, s.Ordinal, s.Line, r.Class, r.Model, r.Note)
	}
	return b.String()
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func readFile(root string) func(string) (string, error) {
	return func(rel string) (string, error) {
		b, err := os.ReadFile(root + "/" + rel)
		return string(b), err
	}
}
