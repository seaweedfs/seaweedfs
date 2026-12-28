package timebound

import (
	"bufio"
	"bytes"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The call paths of the outside-scope check, typed: every package of the
// module is type-checked from source (its imports from the build's export
// data, `go list -export`), and a function writes the record when it holds a
// writer site or calls a module function that writes. A call through an
// interface reaches every method of a module type that implements that
// interface (class hierarchy analysis): an over-approximation, never a miss
// of a path inside the module. Functions are keyed by types.Func.FullName,
// which is the same for a package read from source and from export data.

// modulePackages lists the module's packages (dir, import path, Go files
// without tests) and the export data of every dependency.
func modulePackages(t *testing.T, root string) (pkgs []listedPackage, export map[string]string) {
	t.Helper()
	cmd := exec.Command("go", "list", "-export", "-deps", "-f",
		"{{.ImportPath}}\t{{.Export}}\t{{.Module}}\t{{.Dir}}\t{{join .GoFiles \" \"}}", "./...")
	cmd.Dir = root
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -export: %v\n%s", err, stderr.String())
	}
	modPath := modulePath(t, root)
	export = map[string]string{}
	sc := bufio.NewScanner(bytes.NewReader(out))
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		f := strings.SplitN(sc.Text(), "\t", 5)
		if len(f) < 5 {
			continue
		}
		if f[1] != "" {
			export[f[0]] = f[1]
		}
		if f[0] == modPath || strings.HasPrefix(f[0], modPath+"/") {
			pkgs = append(pkgs, listedPackage{path: f[0], dir: f[3], files: strings.Fields(f[4])})
		}
	}
	return pkgs, export
}

type listedPackage struct {
	path, dir string
	files     []string
}

func modulePath(t *testing.T, root string) string {
	b, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(l, "module ") {
			return strings.TrimSpace(strings.TrimPrefix(l, "module "))
		}
	}
	t.Fatal("no module line in go.mod")
	return ""
}

// typedFunc is one function body of the module: its key, where it is, the
// registry's name of it, whether it holds a writer site, and its callees.
type typedFunc struct {
	key, file, name string
	direct          bool
	sites           []writerSite // its own writer sites
	callees         map[string]bool
	forwardsCause   bool // takes a layout.HeadWriteCause parameter
}

// indirectWriterSites returns, for every function of a scope file that holds
// no writer site itself, one site per module callee through which it reaches
// a record writer.
func indirectWriterSites(t *testing.T, root string, scope map[string]bool, causes map[string]bool) ([]writerSite, map[[2]string][]writerSite) {
	t.Helper()
	pkgs, export := modulePackages(t, root)
	fset := token.NewFileSet()
	gc := importer.ForCompiler(fset, "gc", func(path string) (io.ReadCloser, error) {
		p, ok := export[path]
		if !ok {
			return nil, os.ErrNotExist
		}
		return os.Open(p)
	})
	// The module's own packages are imported as checked from source (go list
	// -deps lists a package after its dependencies), so one type has one
	// identity across the module and types.Implements is exact.
	checked := map[string]*types.Package{}
	imp := importerFunc(func(path string) (*types.Package, error) {
		if p, ok := checked[path]; ok {
			return p, nil
		}
		return gc.Import(path)
	})
	var funcs []*typedFunc
	causeFlows = nil
	entryWrites = nil
	byKey := map[string]*typedFunc{}
	var named []*types.TypeName // the module's named types, for interface calls
	type ifaceCall struct {
		from   *typedFunc
		iface  *types.Interface
		method string
	}
	var icalls []ifaceCall
	for _, p := range pkgs {
		var files []*ast.File
		srcs := map[*ast.File][]byte{}
		rels := map[*ast.File]string{}
		for _, name := range p.files {
			path := filepath.Join(p.dir, name)
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			f, err := parser.ParseFile(fset, path, src, 0)
			if err != nil {
				t.Fatal(err)
			}
			rel, _ := filepath.Rel(root, path)
			files = append(files, f)
			srcs[f] = src
			rels[f] = filepath.ToSlash(rel)
		}
		info := &types.Info{Defs: map[*ast.Ident]types.Object{}, Uses: map[*ast.Ident]types.Object{}, Selections: map[*ast.SelectorExpr]*types.Selection{}}
		conf := types.Config{Importer: imp, Error: func(error) {}}
		tp, _ := conf.Check(p.path, fset, files, info)
		if tp != nil {
			checked[p.path] = tp
			for _, n := range tp.Scope().Names() {
				if tn, ok := tp.Scope().Lookup(n).(*types.TypeName); ok {
					named = append(named, tn)
				}
			}
		}
		for _, f := range files {
			rel := rels[f]
			sites, err := writerSitesIn(rel, srcs[f], causes)
			if err != nil {
				t.Fatal(err)
			}
			direct := map[string][]writerSite{}
			for _, s := range sites {
				direct[s.fn] = append(direct[s.fn], s)
			}
			for _, d := range f.Decls {
				fd, ok := d.(*ast.FuncDecl)
				if !ok || fd.Body == nil {
					continue
				}
				obj, _ := info.Defs[fd.Name].(*types.Func)
				if obj == nil {
					continue
				}
				tf := &typedFunc{key: obj.FullName(), file: rel, name: funcName(fd), direct: len(direct[funcName(fd)]) > 0, sites: direct[funcName(fd)], callees: map[string]bool{}}
				if sig, ok := obj.Type().(*types.Signature); ok {
					for i := 0; i < sig.Params().Len(); i++ {
						if n, ok := sig.Params().At(i).Type().(*types.Named); ok && n.Obj().Name() == "HeadWriteCause" {
							tf.forwardsCause = true
						}
					}
				}
				funcs = append(funcs, tf)
				byKey[tf.key] = tf
				// Cause flows: for a call whose callee takes a HeadWriteCause,
				// what is passed there: a census constant, the caller's own
				// cause parameter, or another expression (a run-time choice).
				causeParams := map[types.Object]bool{}
				if sig, ok := obj.Type().(*types.Signature); ok {
					for i := 0; i < sig.Params().Len(); i++ {
						if n, ok := sig.Params().At(i).Type().(*types.Named); ok && n.Obj().Name() == "HeadWriteCause" {
							causeParams[sig.Params().At(i)] = true
						}
					}
				}
				ast.Inspect(fd.Body, func(n ast.Node) bool {
					c, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					var callee *types.Func
					switch x := c.Fun.(type) {
					case *ast.Ident:
						callee, _ = info.Uses[x].(*types.Func)
					case *ast.SelectorExpr:
						callee, _ = info.Uses[x.Sel].(*types.Func)
					}
					if callee == nil {
						return true
					}
					if (callee.Name() == "UpdateEntry" || callee.Name() == "UpdateEntryIfChunks" || callee.Name() == "CreateEntry" || callee.Name() == "DeleteEntry") && callee.Pkg() != nil && strings.Contains(callee.Pkg().Path(), "frontend/chunkstore") && !strings.HasSuffix(rel, ".pb.go") {
						last := ""
						if len(c.Args) > 0 {
							last = types.ExprString(c.Args[len(c.Args)-1])
						}
						// UpdateEntryIfChunks(ctx, dir, e, expected, fids): its condition is the 4th argument, not the last.
						if callee.Name() == "UpdateEntryIfChunks" {
							last = ""
							if len(c.Args) > 3 {
								last = types.ExprString(c.Args[3])
							}
						}
						entryWrites = append(entryWrites, entryWrite{file: rel, fn: tf.name, method: callee.Name(), line: fset.Position(c.Pos()).Line, lastArg: last})
					}
					sig, ok := callee.Type().(*types.Signature)
					if !ok {
						return true
					}
					for i := 0; i < sig.Params().Len() && i < len(c.Args); i++ {
						nt, ok := sig.Params().At(i).Type().(*types.Named)
						if !ok || nt.Obj().Name() != "HeadWriteCause" {
							continue
						}
						at := rel + ":" + itoa(fset.Position(c.Args[i].Pos()).Line)
						flow := causeFlow{callee: callee.Name(), at: at, from: tf.key}
						switch a := c.Args[i].(type) {
						case *ast.Ident:
							if causeParams[info.Uses[a]] {
								flow.viaParam = true
							} else if causes[a.Name] {
								flow.cause = a.Name
							}
						case *ast.SelectorExpr:
							if causes[a.Sel.Name] {
								flow.cause = a.Sel.Name
							}
						}
						if flow.cause == "" && !flow.viaParam {
							flow.other = true
						}
						causeFlows = append(causeFlows, flow)
					}
					return true
				})
				// Edges: every function or method REFERENCED, called or taken
				// as a value (a method value is a call made later).
				ast.Inspect(fd.Body, func(n ast.Node) bool {
					switch x := n.(type) {
					case *ast.SelectorExpr:
						if sel := info.Selections[x]; sel != nil {
							if it, ok := sel.Recv().Underlying().(*types.Interface); ok {
								icalls = append(icalls, ifaceCall{tf, it, x.Sel.Name})
								return true
							}
						}
						if fn, ok := info.Uses[x.Sel].(*types.Func); ok {
							tf.callees[fn.FullName()] = true
						}
					case *ast.Ident:
						if fn, ok := info.Uses[x].(*types.Func); ok {
							tf.callees[fn.FullName()] = true
						}
					}
					return true
				})
			}
		}
	}
	// Interface calls: every module method of that name whose type implements
	// the interface (exact: one identity per type, see the importer).
	for _, ic := range icalls {
		for _, tn := range named {
			if _, isIface := tn.Type().Underlying().(*types.Interface); isIface {
				continue
			}
			for _, typ := range []types.Type{tn.Type(), types.NewPointer(tn.Type())} {
				if !types.Implements(typ, ic.iface) {
					continue
				}
				obj, _, _ := types.LookupFieldOrMethod(typ, true, tn.Pkg(), ic.method)
				if m, ok := obj.(*types.Func); ok {
					ic.from.callees[m.FullName()] = true
				}
			}
		}
	}
	// Close the writers over the call edges.
	writes := map[string]bool{}
	for _, f := range funcs {
		if f.direct {
			writes[f.key] = true
		}
	}
	for changed := true; changed; {
		changed = false
		for _, f := range funcs {
			if writes[f.key] {
				continue
			}
			for c := range f.callees {
				if writes[c] {
					writes[f.key] = true
					changed = true
					break
				}
			}
		}
	}
	// reached lists, for a scope function, every direct writer site its calls
	// reach inside the module (the witnesses a 'reaches:' note may cite).
	reached := map[[2]string][]writerSite{}
	reach := func(from *typedFunc) []writerSite {
		seen := map[string]bool{from.key: true}
		queue := []string{}
		for c := range from.callees {
			queue = append(queue, c)
		}
		var got []writerSite
		for len(queue) > 0 {
			k := queue[0]
			queue = queue[1:]
			if seen[k] || !writes[k] {
				continue
			}
			seen[k] = true
			g := byKey[k]
			if g == nil {
				continue
			}
			got = append(got, g.sites...)
			for c := range g.callees {
				queue = append(queue, c)
			}
		}
		return got
	}
	var out []writerSite
	for _, f := range funcs {
		if !scope[f.file] || f.direct || !writes[f.key] {
			continue
		}
		reached[[2]string{f.file, f.name}] = reach(f)
		var via []string
		for c := range f.callees {
			if writes[c] {
				via = append(via, c)
			}
		}
		sort.Strings(via)
		for _, c := range via {
			out = append(out, writerSite{f.file, f.name, "calls " + c + ", which writes the record", 0})
		}
	}
	t.Logf("call paths: %d module functions type-checked, %d reach a record writer", len(funcs), len(writes))
	headCarrierProblems = checkHeadCarriers(funcs)
	causeFlowFuncs = funcs
	moduleFuncs = funcs
	carrierCallers = map[string][]carrierCaller{}
	for _, f := range funcs {
		for c := range f.callees {
			for _, name := range carrierNames {
				if strings.HasSuffix(c, name) {
					counted := false
					for _, s := range f.sites {
						if strings.HasPrefix(s.what, "census cause ") {
							counted = true
						}
					}
					carrierCallers[name] = append(carrierCallers[name], carrierCaller{f.file, f.name, counted, isCarrier(f.key)})
				}
			}
		}
	}
	return out, reached
}

// importerFunc adapts a function to types.Importer.
type importerFunc func(path string) (*types.Package, error)

func (f importerFunc) Import(path string) (*types.Package, error) { return f(path) }

// The store's write layer (the carriers): their cause, expected generation and
// target come from the caller. carrierCallers records, per carrier, every
// module function that calls it, whether that caller names a census cause
// itself, and whether it is itself a carrier.
var carrierNames = []string{
	"(*github.com/seaweedfs/seaweed-block/core/frontend/chunkstore.LayoutStore).sendHead",
	"(*github.com/seaweedfs/seaweed-block/core/frontend/chunkstore.LayoutStore).Create",
	"(*github.com/seaweedfs/seaweed-block/core/frontend/chunkstore.LayoutStore).changeMeta",
	"(*github.com/seaweedfs/seaweed-block/core/frontend/chunkstore.LayoutStore).deleteObject",
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout.runTransition",
}

type carrierCaller struct {
	file, fn         string
	counted, carrier bool
}

var carrierCallers map[string][]carrierCaller

func isCarrier(key string) bool {
	for _, n := range carrierNames {
		if key == n {
			return true
		}
	}
	return false
}

// headCarrierProblems: callers of the record write carriers that neither name
// a census cause nor forward a cause parameter (filled by indirectWriterSites).
var headCarrierProblems []string

// checkHeadCarriers: the record write carriers (runTransition and sendHead)
// and every function that forwards a cause parameter are reached only from
// a function that names a census cause itself, forwards a cause too, or
// resends the binding's pending write with that write's own cause (rule 2). A
// caller that does neither chooses a write the census does not count: red.
func checkHeadCarriers(funcs []*typedFunc) (problems []string) {
	carrier := map[string]bool{}
	for _, f := range funcs {
		if f.forwardsCause || strings.HasSuffix(f.key, "layout.runTransition") || strings.HasSuffix(f.key, "LayoutStore).sendHead") {
			carrier[f.key] = true
		}
	}
	for _, f := range funcs {
		counted := f.forwardsCause
		for c := range f.callees {
			// Rule 2's resend: the cause read back from the binding's
			// pending write is that write's own, chosen by its counted
			// caller when it was first sent.
			if strings.HasSuffix(c, "layout.Binding).PendingWrite") {
				counted = true
			}
		}
		for _, s := range f.sites {
			if strings.HasPrefix(s.what, "census cause ") {
				counted = true
			}
		}
		if counted {
			continue
		}
		for c := range f.callees {
			if carrier[c] {
				problems = append(problems, f.file+" ("+f.name+"): calls the record write carrier "+c[strings.LastIndex(c, ".")+1:]+" but names no census cause and forwards none")
			}
		}
	}
	sort.Strings(problems)
	return problems
}

// moduleFuncs is the typed function list of the last indirectWriterSites run.
var moduleFuncs []*typedFunc

// objectCarrierSuffixes are the store's object write layer; objectForwarders
// are the ObjectStore methods that forward to it (any module type's).
var objectCarrierSuffixes = []string{"LayoutStore).Create", "LayoutStore).changeMeta", "LayoutStore).deleteObject"}
var objectForwarders = map[string]bool{"Create": true, "Reuse": true, "Mark": true, "DeleteMarked": true, "DeleteOfVolume": true}

// checkObjectCarriers: every caller of an object write carrier, or of an
// ObjectStore method forwarding to one, is itself such a forwarder or is
// owned: owned(file, fn) says whether a row of its file names it or it holds
// a site that is an action its file maps. A caller neither is red.
func checkObjectCarriers(funcs []*typedFunc, owned func(file, fn string) bool) (problems []string) {
	bare := func(k string) string { return k[strings.LastIndex(k, ".")+1:] }
	carrier := map[string]bool{}
	for _, f := range funcs {
		for _, suf := range objectCarrierSuffixes {
			if strings.HasSuffix(f.key, suf) {
				carrier[f.key] = true
			}
		}
		if strings.HasPrefix(f.key, "(") && objectForwarders[bare(f.key)] && strings.Contains(f.key, "seaweed-block/core/frontend/chunkstore") {
			carrier[f.key] = true // a method of an object store: forwards
		}
	}
	for _, f := range funcs {
		if carrier[f.key] {
			continue
		}
		for c := range f.callees {
			if !carrier[c] {
				continue
			}
			if !owned(f.file, f.name) {
				problems = append(problems, f.file+" ("+f.name+"): calls the object write "+bare(c)+" but is neither an object store method nor named on a row of its file nor a mapped action site")
			}
			break
		}
	}
	sort.Strings(problems)
	return problems
}

// causeFlow is one cause passed to a function taking a HeadWriteCause: a
// census constant, the caller's own cause parameter, or another expression.
type causeFlow struct {
	callee, at, from, cause string
	viaParam, other         bool
}

var causeFlows []causeFlow
var causeFlowFuncs []*typedFunc

// causesInto returns, for a function name taking a cause, every census cause
// that can flow into it (following callers that pass their own parameter on)
// with the file:line where each is named, and every site passing another
// expression (a run-time choice).
func causesInto(name string) (causes map[string][]string, other []string) {
	causes = map[string][]string{}
	bare := func(k string) string { return k[strings.LastIndex(k, ".")+1:] }
	seen := map[string]bool{}
	var walk func(n string)
	walk = func(n string) {
		if seen[n] {
			return
		}
		seen[n] = true
		for _, f := range causeFlows {
			if f.callee != n {
				continue
			}
			switch {
			case f.cause != "":
				causes[f.cause] = append(causes[f.cause], f.at)
			case f.viaParam:
				walk(bare(f.from))
			default:
				other = append(other, f.at)
			}
		}
	}
	walk(name)
	return causes, other
}

// entryWrite is one typed call to the chunkstore filer's entry writes.
type entryWrite struct {
	file, fn, method string
	line             int
	lastArg          string // the call's last argument as written: CreateEntry's oExcl, UpdateEntry's expected
}

var entryWrites []entryWrite
