package lifecycle

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

func TestLayoutIdentityWriterAndReaders(t *testing.T) {
	// An unnamed volume's identity still comes only from lifecycle create. A
	// named volume's (Block 1.2) is drawn by its own create against the store
	// and lives only in its record. The one other mint is an isolated metadata
	// capability probe, never a VOLUME or a lifecycle record; its RPC
	// containment is tested at catalog startup.
	mintSites := map[string]string{
		"core/frontend/chunkstore/named_create.go <package>":                  "a named volume's id: drawn by CreateNamed (newNamedID) and persisted only by the one exclusive create of its record at names/<name>, which is the only source of the id afterwards; never a VOLUME or a lifecycle record; TestANamedCreateIsOneExclusiveCreateOfTheRecord and TestTwoNamedCreatesOfOneNameOneWins",
		"core/lifecycle/store.go CreateVolume":                                "durable lifecycle volume identity",
		"core/lifecycle/store.go RedrawPendingLayoutID":                       "only a rejected unplaced ordinary create; TestRedrawPendingLayoutID and TestCreateVolumeExclusiveCollisionRedraws",
		"core/frontend/chunkstore/startup_head_probe.go checkConditionalHead": "disposable HEAD only, exclusive create in its random probe namespace; TestCatalogStartupRequiresWrongGenerationHeadRefusal",
	}
	seenMints := map[string]bool{}
	want := map[string]bool{
		"core/lifecycle/store.go CreateVolume":                            true,
		"core/lifecycle/store.go volumeSpecsCompatible":                   true,
		"core/lifecycle/store.go validateSpec":                            true,
		"core/lifecycle/store.go MarkStoreReady":                          true,
		"core/lifecycle/store.go RedrawPendingLayoutID":                   true,
		"core/lifecycle/store.go settlePendingLayoutIDLocked":             true,
		"core/lifecycle/workload_plan.go PlanBlockVolumeWorkloads":        true,
		"core/host/master/services.go lifecycleVolumeResponse":            true,
		"core/host/master/services.go CreateVolume":                       true,
		"core/host/master/services.go createLifecycleVolume":              true,
		"core/host/master/workspace_layout_head.go WorkspaceLayoutVolume": true,
		"core/launcher/k8s_renderer.go blockVolumeArgs":                   true,
		"core/launcher/k8s_renderer.go durableRoot":                       true,
		"cmd/blockvolume/main.go runVolume":                               true,
		// Same validated identity and local-root selection, now in the parser behind parseFlags.
		// TestBlockvolumeLayoutIdentitySelectsTheLocalRoot still exercises it through parseFlags.
		// TestHolderLastExitRecordAndFinalLineAgree copies the configured identity only into diagnostics.
		"cmd/blockvolume/last_exit.go beginExitDiagnosticsUsing": true,
		// TestHolderInvalidLayoutArgumentsDoNotWriteBaseRoot omits files for unresolved layout arguments.
		"cmd/blockvolume/main.go parseFlagsForExit":    true,
		"cmd/blockvolume/main.go parseFlagsWithOutput": true,
		// A named volume (Block 1.2) takes no layout identity from a flag: its id is its record's. This function
		// reads --layout-id only to REFUSE it beside --named-volume (TestNamedVolumeFlagsRefuseTheMastersFlags).
		"cmd/blockvolume/main.go namedVolumeFlags":             true,
		"cmd/blockmaster/layout_create.go layoutVolumeCreator": true,
		"cmd/blockmaster/layout_create.go layoutVolumeReader":  true,
		"cmd/blockmaster/layout_create.go layoutHeadReader":    true,
		"cmd/blockmaster/layout_create.go layoutTargetCreator": true,
		"cmd/sw-block/chunk_b.go chunkRestore":                 true,
		// TestOpsVolumeCreateRefusesUnreadyOrMismatchedAnswers probes malformed identity replies before binding or placement.
		"cmd/sw-block/volume_create.go runOpsVolumeCreate":   true,
		"core/rpc/lifecycleclient/identity.go ResolveVolume": true,
		// TestMiniChunkCommandsArePinned pins the layout id mini passes its blockvolume child.
		"cmd/sw-block/mini.go miniVolumeSpec": true,
		// TestVolumeSettingsThroughTheUnitAreMinisFlags: the layout id reaches blockvolume the same through mini's flags and the unit's settings
		// (extraArgs writes it into SWB_VOLUME_EXTRA_ARGS; TestVolumeRestoreAbortRefusesAnotherLocalInstallation compares with it).
		"cmd/sw-block/volume_spec.go args":      true,
		"cmd/sw-block/volume_spec.go extraArgs": true,
		// TestVolumeStartStartsTheUnitAndWaitsUntilItServes writes the resolved id; TestVolumeStartRefusals refuses an unresolvable one with no settings file.
		"cmd/sw-block/volume_verbs.go volumeStart": true,
		// TestVolumeRestoreRefusesAMalformedLayoutAnswer: a restore answer without a valid layout id is unknown, nothing placed or started.
		"cmd/sw-block/volume_backup.go volumeRestore": true,
		// TestVolumeRestoreAbortRefusesAnotherLocalInstallation: settings naming another layout id refuse with nothing changed.
		"cmd/sw-block/volume_backup.go volumeRestoreAbort": true,
		// DeleteVolume keeps the identity that it removed (TestWasDeletedKnowsOnlyWhatDeleteVolumeRemoved). The launcher compares it with
		// that of a live Deployment, and writes none: TestTheListSaysWhatADeploymentRuns probes what is read from the live args,
		// TestTheVolumeOfAWrongDirectoryIsNotTheOneThatRuns the comparison and the two ids in the log.
		"core/lifecycle/store.go DeleteVolume":                             true,
		"core/launcher/k8s_client.go ListBlockVolumeDeployments":           true,
		"core/launcher/k8s_reconciler.go DecodeRenderedDeploymentIdentity": true,
		"core/launcher/k8s_reconciler.go SortLive":                         true,
		"core/host/master/unknown_volume.go WhyItStays":                    true,
		"cmd/blockmaster/launcher_replicas.go launcherWork":                true,
	}
	seen := map[string]bool{}
	root := filepath.Join("..", "..")
	for _, top := range []string{"core", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
				return err
			}
			rel, _ := filepath.Rel(root, p)
			// durable/testutil contains fixture identities, not product identity sites.
			if strings.HasPrefix(filepath.ToSlash(rel), "core/frontend/durable/testutil/") {
				return nil
			}
			f, err := parser.ParseFile(token.NewFileSet(), p, nil, 0)
			if err != nil {
				return err
			}
			for _, decl := range f.Decls {
				name := "<package>"
				if fn, ok := decl.(*ast.FuncDecl); ok {
					name = fn.Name.Name
				}
				site := filepath.ToSlash(rel) + " " + name
				ast.Inspect(decl, func(n ast.Node) bool {
					if kv, ok := n.(*ast.KeyValueExpr); ok {
						if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "LayoutID" && !want[site] {
							t.Errorf("layout identity literal writer needs a probe: %s", site)
						}
					}
					if call, ok := n.(*ast.CallExpr); ok {
						if fn, ok := call.Fun.(*ast.Ident); ok && fn.Name == "NewVolumeID" {
							t.Errorf("unclassified local identity mint: %s", site)
						}
					}
					if s, ok := n.(*ast.SelectorExpr); ok {
						if s.Sel.Name == "LayoutID" || s.Sel.Name == "layoutID" || s.Sel.Name == "GetLayoutId" {
							seen[site] = true
							if !want[site] {
								t.Errorf("layout identity reader/writer needs a probe: %s", site)
							}
						}
						if s.Sel.Name == "NewVolumeID" {
							seenMints[site] = true
							if mintSites[site] == "" {
								t.Errorf("layout identity mint needs a classified reason and probe: %s", site)
							}
						}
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
	for site := range mintSites {
		if !seenMints[site] {
			t.Errorf("classified identity mint site no longer exists: %s", site)
		}
	}
	for site := range want {
		if !seen[site] {
			t.Errorf("missing identity probe site %s", site)
		}
	}
}

// A restore's source identity is persisted once and compared on every retry.
// Adding a new reader or writer requires a binding probe at that site.
func TestRestoreSourceIdentitySites(t *testing.T) {
	want := map[string]bool{
		// Restore records are excluded; TestRedrawPendingLayoutID probes both paths.
		"core/lifecycle/store.go RedrawPendingLayoutID":       true,
		"core/lifecycle/store.go settlePendingLayoutIDLocked": true,
		"core/lifecycle/store.go CreateVolume":                true,
		"core/lifecycle/store.go volumeSpecsCompatible":       true,
		"core/lifecycle/store.go validateSpec":                true,
		"core/host/master/services.go CreateVolume":           true,
		"core/host/master/services.go createLifecycleVolume":  true,
	}
	seen := map[string]bool{}
	root := filepath.Join("..", "..")
	for _, top := range []string{"core", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
				return err
			}
			f, err := parser.ParseFile(token.NewFileSet(), p, nil, 0)
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, p)
			for _, decl := range f.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok {
					continue
				}
				site := filepath.ToSlash(rel) + " " + fn.Name.Name
				ast.Inspect(decl, func(n ast.Node) bool {
					if s, ok := n.(*ast.SelectorExpr); ok && s.Sel.Name == "SourceLayoutID" {
						seen[site] = true
						if !want[site] {
							t.Errorf("new source identity site needs a probe: %s", site)
						}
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
	for site := range want {
		if !seen[site] {
			t.Errorf("missing source identity site %s", site)
		}
	}
}
