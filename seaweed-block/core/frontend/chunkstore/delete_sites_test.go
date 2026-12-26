package chunkstore

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// deleteSites is every non-test function in core/ and cmd/ that deletes a
// filer entry (DeleteEntry) or builds a volume directory name (VolumeDir),
// with what it deletes or where the name comes from. Nothing removes a
// deleted volume HEAD, a VOLUME or a volume directory, and a volume directory is
// named only from a reference (a root's owner name and id) or from the
// master's volume record, never from a name given plus an id read from
// that same directory. A new site fails until it is classified here.
var deleteSites = map[string]string{
	"core/frontend/chunkstore/delete_named.go BCatalog.sweepDir -> DeleteEntry":                                  "a named volume's sweep: EVERYTHING under ids/<id>/, by listing, and only after sweepNamed read the record of that id as Deleting or Deleted; the directory name is the record's own id, never a name; the record at names/<name> is not under it and is never removed (TestANamedDeleteSweepsEverythingUnderItsID, TestSweepNamedNeedsADeletingRecordOfItsId)",
	"core/frontend/chunkstore/clean_named.go BCatalog.CleanNamedOn -> DeleteEntry":                               "only pool/seg/root names in the named form, derived garbage of one raw record read (handed in by CleanNamed or by the holder's pass, already decided), unconditional; never HEAD, VOLUME, a list page or a directory; the directory is VolumeDir(name, id) with R's id checked (TestCleanNamed*, TestOldCleaningBatchRefusesANamedVolume)",
	"core/frontend/chunkstore/snapshot_operation_cleanup.go LayoutStore.deleteSnapshotOperations -> DeleteEntry": "only operations/<full-volume-id>-<creation-generation>/INDEX, conditional on full volume ID and index kind after HEAD is deleted; receipts removed first, no directory or HEAD/VOLUME removal (TestSnapshotOperationVolumeDeleteEndsNamespace, TestSnapshotOperationVolumeDeleteCleanupReruns)",
	"core/frontend/chunkstore/snapshot_operation_index.go LayoutStore.deleteOperationReceipt -> DeleteEntry":     "only op-<16 hex sequence> files under the full-volume/creation-generation operation directory, conditional on volume and sequence; no HEAD, VOLUME or directory removal (TestSnapshotOperationOrphanIsNeverAnsweredOrAdopted, TestSnapshotOperationBoundReceiptCanBeRebuiltAndRetiredBeforeRemoval)",
	"core/frontend/chunkstore/layout_create.go LayoutStore.CreateVolumeRecord -> VolumeDir":                      "validation only after a rejected exclusive create: a valid full foreign VOLUME must name the already selected name/id8 directory; TestCreateVolumeExclusiveCollisionRedraws; no directory selection or removal",
	"core/frontend/chunkstore/startup_head_probe.go BCatalog.cleanStartupProbes -> DeleteEntry":                  "only exact reserved 32-hex probe directories observed before the full active-probe grace; nonrecursive HEAD and empty directory deletes, no volume directory (TestConditionalHeadNextStartCleansCrashLeftovers)",
	"core/frontend/chunkstore/startup_head_probe.go BCatalog.checkConditionalHead -> DeleteEntry":                "only the disposable HEAD and empty random probe directory after successful exclusive create; no volume directory is used (TestCatalogStartupRequiresWrongGenerationHeadRefusal)",
	"cmd/sw-block/chunk_verify.go chunkVerify -> VolumeDir":                                                      "master-resolved full id and requested name; offline form accepts an explicit directory without discovering an identity",
	"core/frontend/chunkstore/layout/verify.go verifier.chunks -> VolumeDir":                                     "chunk reference's owner name and full id",
	"core/frontend/chunkstore/layout/verify.go verifier.depHead -> VolumeDir":                                    "HEAD dependent target name and full id",
	"core/frontend/chunkstore/layout/verify.go verifier.orphans -> VolumeDir":                                    "HEAD dependent target name and full id",
	"core/frontend/chunkstore/layout/verify.go verifier.volumeID -> VolumeDir":                                   "validation only: compare inspected VOLUME name/id with the already selected directory, never choose a different directory",

	"cmd/blockvolume/main.go parseFlagsWithOutput -> VolumeDir": "validated master layout id and volume name; unchanged parser body behind parseFlags; TestBlockvolumeLayoutIdentitySelectsTheLocalRoot",
	"core/launcher/k8s_renderer.go durableRoot -> VolumeDir":    "persisted workload plan layout id and name; launcher layout identity controls",

	"core/frontend/chunkstore/swfs.go SWFS.DeleteEntry -> DeleteEntry":                 "the filer client itself",
	"cmd/sw-block/chunk_b.go chunkSnapshots -> VolumeDir":                              "prints a dependent's directory from HEAD's dependent record (its name and id); nothing is read or written there",
	"core/frontend/chunkstore/catalog_b.go VolumeRef.Dir -> VolumeDir":                 "a VolumeRef is the master's record (name, layout id) or a reference's owner name and id (foreignOwners)",
	"core/frontend/chunkstore/layout_store.go LayoutStore.deleteObject -> DeleteEntry": "only canonical pool, segment, root or list-page files under the configured volume root; HEAD, VOLUME and directory paths refused (TestLayoutStoreDeleteNeverRemovesControlRecords)",
	"core/frontend/chunkstore/layout/read.go Reader.ReadRef -> VolumeDir":              "a foreign chunk's directory from the reference's owner name and id",
}

func TestDeleteAndDirectorySites_Enumeration(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	found := map[string]bool{}
	for _, top := range []string{"core", "cmd"} {
		err := filepath.Walk(filepath.Join(root, top), func(p string, fi os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			if fi.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") || strings.Contains(p, "filerpb") {
				return nil
			}
			file, err := parser.ParseFile(token.NewFileSet(), p, nil, 0)
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, p)
			rel = filepath.ToSlash(rel)
			for _, d := range file.Decls {
				fn, ok := d.(*ast.FuncDecl)
				if !ok || fn.Body == nil {
					continue
				}
				name := fn.Name.Name
				if fn.Recv != nil && len(fn.Recv.List) == 1 {
					switch x := fn.Recv.List[0].Type.(type) {
					case *ast.Ident:
						name = x.Name + "." + name
					case *ast.StarExpr:
						name = x.X.(*ast.Ident).Name + "." + name
					}
				}
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					c, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					var callee string
					switch x := c.Fun.(type) {
					case *ast.SelectorExpr:
						callee = x.Sel.Name
					case *ast.Ident:
						callee = x.Name
					}
					if callee == "DeleteEntry" || callee == "VolumeDir" {
						key := rel + " " + strings.TrimPrefix(name, "*") + " -> " + callee
						found[key] = true
					}
					return true
				})
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	var added, gone []string
	for k := range found {
		if _, ok := deleteSites[k]; !ok {
			added = append(added, k)
		}
	}
	for k := range deleteSites {
		if !found[k] {
			gone = append(gone, k)
		}
	}
	sort.Strings(added)
	sort.Strings(gone)
	if len(added) != 0 || len(gone) != 0 {
		t.Fatalf("delete or directory-naming sites changed: classify each (it must not remove a volume HEAD, a VOLUME or a volume directory, and a directory name must come from a reference or the master's record).\nnew: %v\ngone: %v", added, gone)
	}
}
