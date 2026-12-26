package volume

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

// These are outcome classes of the typed body, not permission to infer
// non-admission from HTTP 409 alone. Even an attempt refusal can refer to
// an operation whose durable admission or earlier work already exists.
var chunkConflictClasses = map[string]string{
	`"cut_busy"`:                           "attempt_refused",
	`"operation_conflict"`:                 "existing_operation",
	"codeHeadConflict":                     "attempt_refused",
	"codeFenced":                           "attempt_refused",
	`"not_holder"`:                         "attempt_refused",
	`"named_volume_unsupported"`:           "attempt_refused",
	"codeNamedRequestUnchecked":            "attempt_refused",
	"codeNamedIncarnationMismatch":         "attempt_refused",
	"codeInProgress":                       "upgrade_pass_running",
	`"plain_detach_busy"`:                  "attempt_refused",
	`"precopy_unknown"`:                    "work_may_have_run",
	`"precopy_not_converged"`:              "work_may_have_run",
	"codeDetachAborted":                    "abort_confirmed",
	`"snapshot_delete_requires_operation"`: "attempt_refused",
	"chunkstore.CodeGeometryMismatch":      "attempt_refused",
	"chunkstore.CodeSnapshotLimit":         "attempt_refused",
	"chunkstore.CodeSnapshotExists":        "existing_operation",
	`"layout_refused"`:                     "attempt_refused",
	`"format_level_below_head_version"`:    "attempt_refused",
	"codeLSNBehind":                        "attempt_refused",
	"codeAwaitingAssignment":               "attempt_refused",
	"codeNotPrimary":                       "attempt_refused",
	"codeEpochStale":                       "attempt_refused",
	"codeBaseInstalling":                   "attempt_refused",
	"codeReconciling":                      "attempt_refused",
	"codeClosing":                          "attempt_refused",
	`"frozen_detach_unsupported"`:          "attempt_refused",
	`"frozen_tail_too_large"`:              "attempt_refused",
	"chunkstore.CodeQueueFull":             "attempt_refused",
	`"layout_busy"`:                        "attempt_refused",
	"chunkstore.CodeNotChunkVolume":        "attempt_refused",
	// Dynamic bodies must remain authoritative. catalogStatus has an open
	// default-to-409 code space; remembered refusals retain their own status.
	"catalogStatus(ce.Code):ce.Code":    "typed_body_required",
	"remembered.status:remembered.code": "typed_body_required",
}

func unclassifiedChunkConflicts(source []byte) ([]string, error) {
	fs := token.NewFileSet()
	file, err := parser.ParseFile(fs, "chunk_control.go", source, 0)
	if err != nil {
		return nil, err
	}
	render := func(n ast.Node) string {
		var out bytes.Buffer
		_ = format.Node(&out, fs, n)
		return out.String()
	}
	var missing []string
	found := false
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "chunkErrorCode" {
			continue
		}
		found = true
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			ret, ok := n.(*ast.ReturnStmt)
			if !ok {
				return true
			}
			if len(ret.Results) != 3 {
				missing = append(missing, "unreviewed delegated mapper return")
				return true
			}
			status, code := render(ret.Results[0]), render(ret.Results[1])
			key := code
			switch status {
			case "http.StatusConflict":
			case "catalogStatus(ce.Code)", "remembered.status":
				key = status + ":" + code
			default:
				// Only these exact selector ASTs prove a reviewed non-409
				// status. A computed expression with the same textual prefix
				// (including StatusConflict + 0) needs classification.
				allowed := false
				if sel, ok := ret.Results[0].(*ast.SelectorExpr); ok {
					if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "http" {
						switch sel.Sel.Name {
						case "StatusGone", "StatusServiceUnavailable", "StatusNotFound", "StatusBadRequest", "StatusInternalServerError":
							allowed = true
						}
					}
				}
				if !allowed {
					missing = append(missing, "unreviewed status: "+status)
				}
				return true
			}
			class := chunkConflictClasses[key]
			switch class {
			case "attempt_refused", "existing_operation", "upgrade_pass_running", "work_may_have_run", "abort_confirmed", "typed_body_required":
			default:
				missing = append(missing, fmt.Sprintf("%s has no outcome class", key))
			}
			return true
		})
	}
	if !found {
		return nil, fmt.Errorf("chunkErrorCode not found")
	}
	return missing, nil
}

func TestChunkConflictStatusRowsHaveOutcomeClasses(t *testing.T) {
	source, err := os.ReadFile("chunk_control.go")
	if err != nil {
		t.Fatal(err)
	}
	missing, err := unclassifiedChunkConflicts(source)
	if err != nil || len(missing) != 0 {
		t.Fatalf("unclassified 409 rows: %v (%v)", missing, err)
	}
}

func TestChunkConflictCensusRejectsANewUnclassifiedCode(t *testing.T) {
	source, err := os.ReadFile("chunk_control.go")
	if err != nil {
		t.Fatal(err)
	}
	// Negative control: a new mapper row cannot silently inherit an admission
	// claim from its HTTP status. No production source is modified.
	mutated := bytes.Replace(source, []byte(`return http.StatusConflict, "cut_busy", true`), []byte(`return http.StatusConflict, "new_conflict", true`), 1)
	if bytes.Equal(source, mutated) {
		t.Fatal("negative control did not mutate the mapper")
	}
	missing, err := unclassifiedChunkConflicts(mutated)
	if err != nil || len(missing) != 1 || !strings.Contains(missing[0], "new_conflict") {
		t.Fatalf("new code escaped census: %v (%v)", missing, err)
	}
}

func TestChunkConflictCensusRejectsComputedStatus(t *testing.T) {
	source, err := os.ReadFile("chunk_control.go")
	if err != nil {
		t.Fatal(err)
	}
	mutated := bytes.Replace(source, []byte(`return http.StatusConflict, "cut_busy", true`), []byte(`return http.StatusConflict + 0, "cut_busy", true`), 1)
	if bytes.Equal(source, mutated) {
		t.Fatal("computed-status control did not mutate the mapper")
	}
	missing, err := unclassifiedChunkConflicts(mutated)
	if err != nil || len(missing) != 1 || !strings.Contains(missing[0], "unreviewed status") {
		t.Fatalf("computed 409 escaped census: %v (%v)", missing, err)
	}
}
