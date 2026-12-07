package answer_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

// Runtime Lookup rejects dynamic unknown codes. This inventory also catches
// a new locally declared/emitted code before a peer can send it to the CLI.
func TestDeclaredDomainCodesHaveRegistryRows(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	fset := token.NewFileSet()
	var files []*ast.File
	constants := map[string]ast.Expr{}
	for _, dir := range []string{"core/frontend/chunkstore", "core/host/volume", "cmd/sw-block"} {
		paths, err := filepath.Glob(filepath.Join(root, filepath.FromSlash(dir), "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range paths {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				t.Fatal(err)
			}
			files = append(files, file)
			for _, decl := range file.Decls {
				group, ok := decl.(*ast.GenDecl)
				if !ok || group.Tok != token.CONST {
					continue
				}
				for _, spec := range group.Specs {
					value := spec.(*ast.ValueSpec)
					for i, name := range value.Names {
						if i < len(value.Values) {
							constants[file.Name.Name+"."+name.Name] = value.Values[i]
						}
					}
				}
			}
		}
	}
	var literal func(string, ast.Expr, int) (string, bool)
	literal = func(pkg string, expr ast.Expr, depth int) (string, bool) {
		if depth > 20 {
			return "", false
		}
		switch x := expr.(type) {
		case *ast.BasicLit:
			if x.Kind == token.STRING {
				s, err := strconv.Unquote(x.Value)
				return s, err == nil
			}
		case *ast.Ident:
			if next := constants[pkg+"."+x.Name]; next != nil {
				return literal(pkg, next, depth+1)
			}
		case *ast.SelectorExpr:
			if owner, ok := x.X.(*ast.Ident); ok {
				if next := constants[owner.Name+"."+x.Sel.Name]; next != nil {
					return literal(owner.Name, next, depth+1)
				}
			}
		}
		return "", false
	}
	seen := map[string]bool{}
	check := func(pkg string, expr ast.Expr) {
		code, ok := literal(pkg, expr, 0)
		if !ok || code == "" || code[0] < 'a' || code[0] > 'z' {
			return
		}
		seen[code] = true
		if _, err := answer.Lookup(answer.PossiblyAdmitted, answer.ForContract(answer.Chunk, answer.Domain(code, false, "declared domain answer"))); err != nil {
			t.Errorf("%s: domain code %q has no registry row: %v", fset.Position(expr.Pos()), code, err)
		}
	}
	for _, file := range files {
		pkg := file.Name.Name
		ast.Inspect(file, func(node ast.Node) bool {
			switch x := node.(type) {
			case *ast.ValueSpec:
				for i, name := range x.Names {
					if i < len(x.Values) && (strings.HasPrefix(name.Name, "Code") || strings.HasPrefix(name.Name, "code")) {
						check(pkg, x.Values[i])
					}
				}
			case *ast.CallExpr:
				if name, ok := x.Fun.(*ast.Ident); ok {
					index := -1
					switch name.Name {
					case "catErr":
						index = 0
					case "writeChunkErr":
						index = 2
					case "chunkFail":
						index = 4
					}
					if index >= 0 && index < len(x.Args) {
						check(pkg, x.Args[index])
					}
				}
			case *ast.CompositeLit:
				name := ""
				switch typ := x.Type.(type) {
				case *ast.Ident:
					name = typ.Name
				case *ast.SelectorExpr:
					name = typ.Sel.Name
				}
				if name == "CatalogError" || name == "chunkErrorBody" || name == "snapshotRefusal" {
					for _, field := range x.Elts {
						if item, ok := field.(*ast.KeyValueExpr); ok {
							if key, ok := item.Key.(*ast.Ident); ok && key.Name == "Code" {
								check(pkg, item.Value)
							}
						}
					}
				}
			}
			return true
		})
		for _, decl := range file.Decls {
			if function, ok := decl.(*ast.FuncDecl); ok && function.Name.Name == "chunkErrorCode" {
				ast.Inspect(function.Body, func(node ast.Node) bool {
					if ret, ok := node.(*ast.ReturnStmt); ok && len(ret.Results) == 3 {
						check(pkg, ret.Results[1])
					}
					return true
				})
			}
		}
	}
	if len(seen) < 50 {
		t.Fatalf("domain census did not reach the expected emitters: %d codes", len(seen))
	}
}
