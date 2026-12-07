package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strconv"
	"testing"
)

// The literal-status census cannot see a helper that returns a bare status.
// Process-owner expression returns must cross a reviewed decision boundary.
func holderExitExpressionProblems(source []byte) ([]token.Position, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "holder.go", source, 0)
	if err != nil {
		return nil, err
	}
	var problems []token.Position
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil || (fn.Name.Name != "runVolume" && fn.Name.Name != "waitFaultedDurableRecovery" && fn.Name.Name != "nvmeTargetStartExit" && fn.Name.Name != "providerStartupFailure" && fn.Name.Name != "storageStartupFailure") {
			continue
		}
		ast.Inspect(fn.Body, func(node ast.Node) bool {
			if _, callback := node.(*ast.FuncLit); callback {
				return false
			}
			ret, ok := node.(*ast.ReturnStmt)
			if !ok {
				return true
			}
			if len(ret.Results) != 1 {
				problems = append(problems, fset.Position(ret.Pos()))
				return true
			}
			if literal, ok := ret.Results[0].(*ast.BasicLit); ok {
				// The older process owners are covered by TestHolderExitCensus.
				// These helper boundaries must carry failures through exits.
				if fn.Name.Name == "providerStartupFailure" || fn.Name.Name == "storageStartupFailure" || fn.Name.Name == "nvmeTargetStartExit" {
					value, err := strconv.Atoi(literal.Value)
					if literal.Kind != token.INT || err != nil || value != 0 {
						problems = append(problems, fset.Position(ret.Pos()))
					}
				}
				return true
			}
			allowed := false
			if call, ok := ret.Results[0].(*ast.CallExpr); ok {
				if selector, ok := call.Fun.(*ast.SelectorExpr); ok {
					owner, _ := selector.X.(*ast.Ident)
					allowed = owner != nil && owner.Name == "exits" &&
						((selector.Sel.Name == "result" && len(call.Args) == 1) ||
							(selector.Sel.Name == "failure" && len(call.Args) == 2) ||
							(selector.Sel.Name == "providerStartupFailure" && len(call.Args) == 2) ||
							(selector.Sel.Name == "storageStartupFailure" && len(call.Args) == 2))
				}
				if name, ok := call.Fun.(*ast.Ident); ok && name.Name == "waitFaultedDurableRecovery" && len(call.Args) == 6 {
					owner, _ := call.Args[5].(*ast.Ident)
					allowed = owner != nil && owner.Name == "exits"
				}
				if name, ok := call.Fun.(*ast.Ident); ok && name.Name == "nvmeTargetStartExit" && len(call.Args) == 3 {
					owner, _ := call.Args[0].(*ast.Ident)
					allowed = owner != nil && owner.Name == "exits"
				}
			}
			if !allowed {
				problems = append(problems, fset.Position(ret.Pos()))
			}
			return true
		})
	}
	return problems, nil
}

func TestHolderExitExpressionCensusRejectsBareComputedStatus(t *testing.T) {
	for _, expression := range []string{"code", "75 + 0", "out.code", "reportDurableStartupFailure(err)", "unreviewedHelper(err)", "nvmeTargetStartExit(other,transport,err)"} {
		problems, err := holderExitExpressionProblems([]byte("package main; func runVolume() int { return " + expression + " }"))
		if err != nil || len(problems) != 1 {
			t.Fatalf("unregistered expression %q escaped: problems=%v error=%v", expression, problems, err)
		}
	}
	for _, expression := range []string{"exits.result(out)", `exits.failure("provider_open_failed", err)`, "waitFaultedDurableRecovery(done,h,status,provider,evidence,exits)", "nvmeTargetStartExit(exits,transport,err)", "exits.providerStartupFailure(err,cleanup)", "exits.storageStartupFailure(err,cleanup)"} {
		problems, err := holderExitExpressionProblems([]byte("package main; func runVolume() int { return " + expression + " }"))
		if err != nil || len(problems) != 0 {
			t.Fatalf("latched expression %q refused: problems=%v error=%v", expression, problems, err)
		}
	}
}

func TestHolderExitExpressionCensusRejectsNamedBareReturn(t *testing.T) {
	source := []byte("package main; func runVolume() (code int) { code = unreviewedHelper(); return }")
	problems, err := holderExitExpressionProblems(source)
	if err != nil || len(problems) != 1 {
		t.Fatalf("named-result bare return escaped: problems=%v err=%v", problems, err)
	}
}

func TestHolderExitExpressionCensusRejectsHelperLiteralStatus(t *testing.T) {
	for _, owner := range []string{"providerStartupFailure", "storageStartupFailure", "nvmeTargetStartExit"} {
		for _, status := range []string{"1", "75", "78"} {
			source := []byte("package main; func " + owner + "() int { return " + status + " }")
			problems, err := holderExitExpressionProblems(source)
			if err != nil || len(problems) != 1 {
				t.Errorf("%s literal %s escaped: problems=%v err=%v", owner, status, problems, err)
			}
		}
		problems, err := holderExitExpressionProblems([]byte("package main; func " + owner + "() int { return 0 }"))
		if err != nil || len(problems) != 0 {
			t.Errorf("%s success refused: problems=%v err=%v", owner, problems, err)
		}
	}
}

func TestHolderExitExpressionCensus(t *testing.T) {
	source, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	problems, err := holderExitExpressionProblems(source)
	if err != nil {
		t.Fatal(err)
	}
	for _, position := range problems {
		t.Errorf("%s: expression return bypasses the typed first-outcome latch", position)
	}
}
