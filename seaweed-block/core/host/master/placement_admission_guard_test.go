package master

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// INV-AUTH-DYNAMIC-NEEDS-LOOP-001: the pure guard must not reject a recorded
// retry or run after a new write. The restart RPC test supplies the behavioral
// control; this census pins the two receiving boundaries and their ordering.
func TestAssignmentProducerGuardSitesAndOrder(t *testing.T) {
	sources := map[string][]byte{}
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		sources[path], err = os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := assignmentProducerGuardSites(sources); err != nil {
		t.Fatal(err)
	}

	// Mutate source in memory: neither production code nor its assertions are
	// edited to demonstrate that missing/extra sites and reordered guards fail.
	for name, mutate := range map[string]func(map[string][]byte){
		"missing site": func(s map[string][]byte) {
			s["services.go"] = []byte(strings.Replace(string(s["services.go"]), "s.host.requireAssignmentProducer(spec.VolumeID)", "s.host.otherGuard(spec.VolumeID)", 1))
		},
		"new site": func(s map[string][]byte) {
			s["new.go"] = []byte("package master; func newDoor() { h.requireAssignmentProducer(v) }")
		},
		"guard before record lookup": func(s map[string][]byte) {
			s["services.go"] = []byte(`package master
func (s *services) CreateVolume() {
 if err := s.host.requireAssignmentProducer(spec.VolumeID); err != nil { return }
 if existing, ok := stores.Volumes.GetVolume(spec.VolumeID); ok { use(existing) }
 s.host.createLifecycleVolume(ctx, spec)
}`)
		},
		"create before guard": func(s map[string][]byte) {
			s["services.go"] = []byte(`package master
func (s *services) CreateVolume() {
 s.host.createLifecycleVolume(ctx, spec)
 if existing, ok := stores.Volumes.GetVolume(spec.VolumeID); ok { use(existing) } else if err := s.host.requireAssignmentProducer(spec.VolumeID); err != nil { return }
}`)
		},
		"guard before recorded placement": func(s map[string][]byte) {
			s["workspace_binding.go"] = []byte(`package master
func (s *services) PlaceWorkspace() {
 s.host.Publisher().RecordWorkspacePlacement(ctx, q.GetVolumeId(), func() error {
  if err := s.host.requireAssignmentProducer(q.GetVolumeId()); err != nil { return err }
  if p, ok := s.host.lifecycle.Placements.GetPlacement(q.GetVolumeId()); ok { if identical(p) { return nil }; return conflict }
  s.host.lifecycle.Placements.ApplyPlan(plan)
  return nil
 })
}`)
		},
		"placement before guard": func(s map[string][]byte) {
			s["workspace_binding.go"] = []byte(`package master
func (s *services) PlaceWorkspace() {
 s.host.Publisher().RecordWorkspacePlacement(ctx, q.GetVolumeId(), func() error {
  if p, ok := s.host.lifecycle.Placements.GetPlacement(q.GetVolumeId()); ok { if identical(p) { return nil }; return conflict }
  s.host.lifecycle.Placements.ApplyPlan(plan)
  if err := s.host.requireAssignmentProducer(q.GetVolumeId()); err != nil { return err }
  return nil
 })
}`)
		},
	} {
		t.Run(name, func(t *testing.T) {
			changed := make(map[string][]byte, len(sources))
			for path, raw := range sources {
				changed[path] = raw
			}
			mutate(changed)
			if err := assignmentProducerGuardSites(changed); err == nil {
				t.Fatal("unsafe guard mutation escaped the census")
			}
		})
	}
}

func assignmentProducerGuardSites(sources map[string][]byte) error {
	sites := map[string]int{}
	functions := map[string]*ast.FuncDecl{}
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			return err
		}
		for _, decl := range file.Decls {
			owner := "<package>"
			if fn, ok := decl.(*ast.FuncDecl); ok {
				owner = fn.Name.Name
				functions[path+" "+owner] = fn
			}
			ast.Inspect(decl, func(n ast.Node) bool {
				// Count method references too: saving a method value must not
				// hide a new caller from the enumeration.
				if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "requireAssignmentProducer" {
					sites[path+" "+owner]++
				}
				return true
			})
		}
	}
	want := map[string]int{"services.go CreateVolume": 1, "workspace_binding.go PlaceWorkspace": 1}
	if !reflect.DeepEqual(sites, want) {
		return fmt.Errorf("assignment producer guard sites changed: got %v, want %v", sites, want)
	}
	create := functions["services.go CreateVolume"]
	write := guardCalls(create.Body, "createLifecycleVolume")
	if len(write) != 1 {
		return fmt.Errorf("CreateVolume first write boundary changed")
	}
	valid := false
	for _, stmt := range create.Body.List {
		lookup, ok := stmt.(*ast.IfStmt)
		if !ok || !guardInitCalls(lookup, "GetVolume") {
			continue
		}
		guard, ok := lookup.Else.(*ast.IfStmt)
		if ok && guardInitCalls(guard, "requireAssignmentProducer") && guard.End() < write[0].Pos() {
			valid = true
		}
	}
	if !valid {
		return fmt.Errorf("CreateVolume guard must be the absent-record else branch, before createLifecycleVolume")
	}
	place := functions["workspace_binding.go PlaceWorkspace"]
	publication := guardCalls(place.Body, "RecordWorkspacePlacement")
	if len(publication) != 1 || len(publication[0].Args) != 3 {
		return fmt.Errorf("PlaceWorkspace publisher boundary changed")
	}
	callback, ok := publication[0].Args[2].(*ast.FuncLit)
	if !ok {
		return fmt.Errorf("PlaceWorkspace persist callback must be inspected")
	}
	writes := guardCalls(callback.Body, "ApplyPlan")
	guards := guardCalls(callback.Body, "requireAssignmentProducer")
	if len(writes) != 1 || len(guards) != 1 {
		return fmt.Errorf("PlaceWorkspace guard/write must remain inside the publisher callback")
	}
	valid = false
	for _, stmt := range callback.Body.List {
		lookup, ok := stmt.(*ast.IfStmt)
		if !ok || !guardInitCalls(lookup, "GetPlacement") || lookup.End() >= guards[0].Pos() || guards[0].End() >= writes[0].Pos() {
			continue
		}
		// A recorded intent must answer both identical and conflicting calls
		// before reaching the new-write guard.
		if len(lookup.Body.List) != 2 {
			continue
		}
		identical, ok := lookup.Body.List[0].(*ast.IfStmt)
		if ok && guardEndsInReturn(identical.Body) && guardEndsInReturn(lookup.Body) {
			valid = true
		}
	}
	if !valid {
		return fmt.Errorf("PlaceWorkspace guard must follow recorded-intent returns and precede ApplyPlan")
	}
	return nil
}

func guardCalls(node ast.Node, name string) (calls []*ast.CallExpr) {
	ast.Inspect(node, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == name {
				calls = append(calls, call)
			}
		}
		return true
	})
	return calls
}

func guardInitCalls(stmt *ast.IfStmt, name string) bool {
	return stmt.Init != nil && len(guardCalls(stmt.Init, name)) == 1
}

func guardEndsInReturn(body *ast.BlockStmt) bool {
	if len(body.List) == 0 {
		return false
	}
	_, ok := body.List[len(body.List)-1].(*ast.ReturnStmt)
	return ok
}
