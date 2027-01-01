package s3tables

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// catalogKeyNames are the identifiers that name a catalog attribute. Code
// that reads or builds one of them and also writes an entry is a catalog
// writer.
var catalogKeyNames = map[string]bool{
	"ExtendedKeyMetadata":            true,
	"ExtendedKeyMetadataVersion":     true,
	"ExtendedKeyPolicy":              true,
	"ExtendedKeyTags":                true,
	"ExtendedKeyMaintenance":         true,
	"ExtendedKeyMaintenanceStatus":   true,
	"ExtendedKeyEntryType":           true,
	"ExtendedKeyDeleting":            true,
	"ExtendedKeyMoving":              true,
	"ExtendedKeyIngest":              true,
	"ExtendedKeyTopicDetached":       true,
	"ExtendedKeyCompactionKeyRanges": true,
	"ExtS3TablesPrefix":              true,
	"SnapshotExtended":               true,
	"snapshotExtended":               true,
	"s3tablesExtendedKeys":           true,
	"catalogRecordKeys":              true,
	"renamedTableAttributes":         true,
}

// entryWriteCalls are the filer calls that store an entry's attributes.
var entryWriteCalls = map[string]bool{
	"UpdateEntry":              true,
	"CreateEntry":              true,
	"CreateEntryWithResponse":  true,
	"ObjectTransaction":        true,
	"AppendToEntry":            true,
	"TouchEntryWithExtendedOp": true,
}

// allowedCatalogWriters are the functions that may both name a catalog
// attribute and write an entry: writers of table bucket entries, which carry
// no table lock.
var allowedCatalogWriters = map[string]string{
	"weed/s3api/s3vectors/handlers.go:Server.mutateVectorPolicy":             "writes the table bucket entry",
	"weed/admin/dash/s3tables_management.go:AdminServer.SetTableBucketOwner": "writes the table bucket entry",
}

// Every write of a table's catalog entry goes through MutateCatalogEntry,
// which names the table lock on a marked entry. A writer elsewhere would be
// refused on a marked table at best, and overwrite a commit at worst. The
// audit flags any function outside the mutation that names a catalog
// attribute (or the snapshot helpers built from them) and also calls a filer
// entry write. A function that only reads attributes, or writes through the
// mutation's callers, passes. Writers of other entries that happen to match
// are listed in allowedCatalogWriters with the reason.
func TestCatalogWritesGoThroughTheMutation(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	found := auditCatalogWriters(t, root)
	var unexpected []string
	for _, writer := range found {
		if _, ok := allowedCatalogWriters[writer]; !ok {
			unexpected = append(unexpected, writer)
		}
	}
	if len(unexpected) > 0 {
		t.Errorf("functions write a catalog attribute outside s3tables.MutateCatalogEntry; move them onto it:\n  %s", strings.Join(unexpected, "\n  "))
	}
	for writer := range allowedCatalogWriters {
		if !containsString(found, writer) {
			t.Errorf("allowed writer %s no longer matches; drop it from the list", writer)
		}
	}
}

func containsString(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}

func auditCatalogWriters(t *testing.T, root string) []string {
	t.Helper()
	var found []string
	fset := token.NewFileSet()
	err := filepath.WalkDir(filepath.Join(root, "weed"), func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		rel = filepath.ToSlash(rel)
		if strings.Contains(rel, "/s3tablestest/") || strings.HasSuffix(rel, ".pb.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, p, nil, 0)
		if err != nil {
			return err
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			if namesCatalogKey(fn.Body) && writesEntry(fn.Body) {
				found = append(found, rel+":"+funcName(fn))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("scan %s: %v", root, err)
	}
	sort.Strings(found)
	return found
}

func funcName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	recv := fn.Recv.List[0].Type
	if star, ok := recv.(*ast.StarExpr); ok {
		recv = star.X
	}
	if index, ok := recv.(*ast.IndexExpr); ok {
		recv = index.X
	}
	if ident, ok := recv.(*ast.Ident); ok {
		return ident.Name + "." + fn.Name.Name
	}
	return fn.Name.Name
}

func namesCatalogKey(body ast.Node) bool {
	named := false
	ast.Inspect(body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.SelectorExpr:
			// filer_pb.SnapshotExtended and the like are not this package's.
			if pkg, ok := n.X.(*ast.Ident); ok && pkg.Name != "s3tables" && pkg.Name != "s3_constants" && pkg.Obj == nil {
				return false
			}
		case *ast.Ident:
			named = named || catalogKeyNames[n.Name]
		case *ast.BasicLit:
			if n.Kind == token.STRING {
				if s, err := strconv.Unquote(n.Value); err == nil && strings.HasPrefix(s, "s3tables.") {
					named = true
				}
			}
		}
		return !named
	})
	return named
}

func writesEntry(body ast.Node) bool {
	writes := false
	ast.Inspect(body, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok && entryWriteCalls[sel.Sel.Name] {
				writes = true
			}
		}
		return !writes
	})
	return writes
}
