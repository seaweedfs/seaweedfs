package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// A SITE CENSUS (Block 1.2). An old-birth record is kept out
// of the open-at start BY THE PATH TO IT, not by a guard inside it: the
// opening (layout.StartAt) still accepts a matching old-birth volume object.
// That rests on ONE fact: the open-at start has ONE production caller, the
// named process, which reaches it only after it read the record BY NAME
// (OpenNamed refuses a record with no birth).
//
// So the number of production call sites of each link of that path is pinned
// here. A second caller of any of them meets this red test and a question:
// HOW DOES IT KEEP AN OLD-BIRTH RECORD OUT?
func TestTheOpenAtStartHasOneProductionCaller(t *testing.T) {
	want := map[string]map[string]int{
		// the open-at start itself: (*durable.DurableProvider).OpenAt
		"OpenAt": {"cmd/blockvolume/named_start.go openNamedDurable": 1},
		// its one caller is called once, by the run function, for a named volume
		"openNamedDurable": {"cmd/blockvolume/main.go runVolume": 1},
		// the named volume's start, and its read of the record by name
		"startNamedVolume": {"cmd/blockvolume/main.go runVolume": 1},
		"openNamedVolume":  {"cmd/blockvolume/named_start.go startNamedVolume": 1},
	}
	// OpenNamed has other callers in the tree (the named create and delete);
	// inside this command it has one.
	wantOpenNamedHere := map[string]int{"cmd/blockvolume/named_open.go openNamedVolume": 1}

	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("the module root: %v", err)
	}
	found := map[string]map[string]int{}
	openNamedHere := map[string]int{}
	fset := token.NewFileSet()
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") || strings.HasSuffix(rel, ".pb.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				var name string
				switch x := call.Fun.(type) {
				case *ast.SelectorExpr:
					name = x.Sel.Name
				case *ast.Ident:
					name = x.Name
				}
				site := rel + " " + fn.Name.Name
				if _, tracked := want[name]; tracked {
					if found[name] == nil {
						found[name] = map[string]int{}
					}
					found[name][site]++
				}
				if name == "OpenNamed" && strings.HasPrefix(rel, "cmd/blockvolume/") {
					openNamedHere[site]++
				}
				return true
			})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(found, want) {
		t.Errorf("the production call sites of the open-at start's path changed:\n found %v\n want  %v\nthe opening itself does not refuse an old-birth volume object: a new caller must say how it keeps an old-birth record out", found, want)
	}
	if !reflect.DeepEqual(openNamedHere, wantOpenNamedHere) {
		t.Errorf("the reads of a record by name in this command changed:\n found %v\n want  %v", openNamedHere, wantOpenNamedHere)
	}
}
