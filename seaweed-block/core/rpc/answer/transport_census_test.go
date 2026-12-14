package answer_test

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Pin the owned client construction/evidence boundary. Unknown shortcuts
// fail closed; generated code and typed non-network Once callbacks do not
// become transport adapters merely because their method is named Do.
func TestOwnedClientTransportsKeepAdmissionEvidence(t *testing.T) {
	type source struct {
		path    string
		file    *ast.File
		imports map[string]string
	}
	root := filepath.Join("..", "..", "..")
	fset := token.NewFileSet()
	var sources []source
	httpOwners := map[string]bool{}
	for _, dir := range []string{"core", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") || strings.HasSuffix(path, ".pb.go") {
				return nil
			}
			file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, path)
			s := source{filepath.ToSlash(rel), file, map[string]string{}}
			for _, spec := range file.Imports {
				pkg, _ := strconv.Unquote(spec.Path.Value)
				alias := filepath.Base(pkg)
				if spec.Name != nil {
					alias = spec.Name.Name
				}
				s.imports[alias] = pkg
			}
			ast.Inspect(file, func(node ast.Node) bool {
				if selector, ok := node.(*ast.SelectorExpr); ok {
					if owner, ok := selector.X.(*ast.Ident); ok && s.imports[owner.Name] == "net/http" && (selector.Sel.Name == "Client" || selector.Sel.Name == "DefaultClient") {
						httpOwners[filepath.Dir(s.path)] = true
					}
				}
				return true
			})
			sources = append(sources, s)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	text := func(node ast.Node) string { var b bytes.Buffer; _ = printer.Fprint(&b, fset, node); return b.String() }
	nonNetworkDo := map[string]int{
		"core/lifecycle/node_inventory.go|once.Do|s.mu.Unlock":       1,
		"core/storage/chunk_layer.go|l.touchedSeed.Do|l.seedTouched": 2,
	}
	grpcConstructors, httpDo, statsHandlers, nativeRoundTrips := 0, 0, 0, 0
	for _, s := range sources {
		for _, decl := range s.file.Decls {
			function, ok := decl.(*ast.FuncDecl)
			if !ok || function.Body == nil {
				continue
			}
			ast.Inspect(function.Body, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}
				selector, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				pkg := ""
				if owner, ok := selector.X.(*ast.Ident); ok {
					pkg = s.imports[owner.Name]
				}
				fail := func(why string) { t.Errorf("%s: %s: %s", fset.Position(call.Pos()), why, text(call.Fun)) }
				if pkg == "google.golang.org/grpc" {
					switch selector.Sel.Name {
					case "NewClient", "Dial", "DialContext":
						if s.path != "core/rpc/link/link.go" || (function.Name.Name != "Dial" && function.Name.Name != "DialWith") {
							fail("unregistered RPC constructor")
						} else {
							grpcConstructors++
						}
					case "WithStatsHandler":
						if s.path != "core/rpc/answer/grpc.go" || function.Name.Name != "ClientOptions" {
							fail("new stats context needs an evidence-preservation control")
						} else {
							statsHandlers++
						}
					}
				}
				if selector.Sel.Name == "Do" {
					if len(call.Args) == 1 {
						if _, callback := call.Args[0].(*ast.FuncLit); callback {
							return true
						}
					}
					key := s.path + "|" + text(call.Fun) + "|"
					if len(call.Args) == 1 {
						key += text(call.Args[0])
					}
					if nonNetworkDo[key] > 0 {
						nonNetworkDo[key]--
						return true
					}
					if s.path != "core/rpc/answer/http.go" || function.Name.Name != "DoHTTP" {
						fail("HTTP calls must retain phase through the shared adapter")
					} else {
						httpDo++
					}
				}
				if pkg == "net/http" {
					switch selector.Sel.Name {
					case "Get", "Post", "PostForm", "Head":
						fail("default-client shortcut bypasses evidence")
					}
				}
				if httpOwners[filepath.Dir(s.path)] {
					switch selector.Sel.Name {
					case "RoundTrip":
						if s.path == "core/rpc/answer/http_transport.go" && function.Name.Name == "RoundTrip" && text(selector.X) == "tr.transport" {
							nativeRoundTrips++
						} else {
							fail("client shortcut bypasses evidence")
						}
					case "Post", "PostForm":
						fail("client shortcut bypasses evidence")
					case "Get", "Head":
						if pkg == "google.golang.org/grpc/balancer" && s.path == "core/rpc/answer/peers.go" {
							return true
						} // registry lookup, not HTTP
						if len(call.Args) == 1 {
							header, ok := selector.X.(*ast.SelectorExpr)
							if !ok || header.Sel.Name != "Header" {
								fail("unclassified single-argument getter in an HTTP client package")
							}
						}
					}
				}
				return true
			})
		}
	}
	for site, left := range nonNetworkDo {
		if left != 0 {
			t.Errorf("stale non-network inventory: %s (%d)", site, left)
		}
	}
	if grpcConstructors != 2 || httpDo != 1 || statsHandlers != 1 || nativeRoundTrips != 1 {
		t.Fatalf("boundary inventory: RPC=%d HTTP=%d stats=%d native=%d", grpcConstructors, httpDo, statsHandlers, nativeRoundTrips)
	}
}
