package chunkstore

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// headReaders is every function outside tests that reads a volume's HEAD
// (ReadHead, ReadHeadObserved, GetHead, GetHeadRoot, getHeadRoot, headExists, or a LookupEntry
// of HEAD), with what it does when HEAD is absent and the probe below that
// pins it. "GAP" marks a reader that takes an absent HEAD for an empty
// one; a change that treats an absent HEAD as unknown flips those probes.
var headReaders = map[string]string{
	"core/frontend/chunkstore/clean_b.go RemoveUnreachableAll -> ReadHead":                             "absent HEAD refuses preparing a new batch without any effects (TestMaintenanceBatchPreparationAbsentHeadRefuses)",
	"core/frontend/chunkstore/clean_b.go endCleanBatch -> ReadHead":                                    "absent HEAD does not settle an unknown batch close or permit re-entry (TestMaintenanceBatchUnknownCloseAbsentHeadRefuses)",
	"core/frontend/chunkstore/catalog_snapshot_delete_intent.go snapshotDeleteLogicalStep -> ReadHead": "absent HEAD refuses without unlink, pages or terminal receipt (TestSnapshotDeleteLogicalCommitAbsentHeadRefuses)",

	"core/frontend/chunkstore/snapshot_operation_index.go readOperationIndex -> ReadHead":         "missing HEAD gives an empty query only without INDEX; existing INDEX without HEAD refuses; deleting/deleted refuses before dead-incarnation lookup (TestSnapshotOperationDeleteFencesPausedPublications, TestSnapshotOperationCleanupRequiresDeletedHead)",
	"core/frontend/chunkstore/snapshot_operation.go checkSnapshotOperationAdmission -> ReadHead":  "absent HEAD refuses admission; deleting/deleted refuses after INDEX and receipt publication (TestSnapshotOperationAdmissionRechecksHeadAfterPublication, TestSnapshotOperationCleanupRequiresDeletedHead)",
	"core/frontend/chunkstore/snapshot_operation_index.go writeOperationIndex -> ReadHead":        "absent HEAD refuses first-index publication; deleting/deleted refuses sequence reset after namespace cleanup (TestSnapshotOperationCleanupRequiresDeletedHead, TestSnapshotOperationVolumeDeleteEndsNamespace)",
	"core/frontend/chunkstore/layout/delete_intent.go adoptDeleteIntentPage -> ReadHead":          "absence refuses adoption (probe TestDeleteIntentAdoptionCannotRestoreStaleTags)",
	"core/frontend/chunkstore/layout/delete_intent.go StageSnapshotDeletePage -> ReadHead":        "refuses ErrHeadAbsent before staging (probe TestLayoutDeleteIntentAbsentHEAD)",
	"core/frontend/chunkstore/layout/delete_intent.go RunDeleteSnapshotWithIntent -> ReadHead":    "absence cannot settle unknown unlink (probe TestLayoutDeleteIntentAbsentHEAD and TestRunDeleteSnapshotWithIntent_InterruptAtEveryStep)",
	"core/frontend/chunkstore/layout/delete_intent.go RunConsumeSnapshotDeleteIntent -> ReadHead": "absence never confirms a cursor update (probe TestLayoutDeleteIntentAbsentHEAD and TestRunConsumeSnapshotDeleteIntent_InterruptAtEveryStep)",

	"core/frontend/chunkstore/layout/list_chain.go StageListPage -> ReadHead":                     "refuses ErrHeadAbsent before any object write (probe TestLayoutListAbsentHEAD)",
	"core/frontend/chunkstore/layout/list_chain.go RunPublishList -> ReadHead":                    "settlement absence preserves original error, never abandons pages (probe TestLayoutListAbsentHEAD and TestRunPublishList_InterruptAtEveryStep)",
	"core/frontend/chunkstore/layout/list_chain.go ListSlotRefusal -> ReadHead":                   "the same-generation confirm after a missing intent page: absent (or moved) HEAD answers ErrBusy, never the stuck refusal, and writes nothing (probe TestListSlotRefusalNeedsHeadToStillNameTheIntent)",
	"core/frontend/chunkstore/layout/list_chain.go RunAdvanceList -> ReadHead":                    "settlement absence never confirms progress (probe TestLayoutListAbsentHEAD and TestRunAdvanceList_InterruptAtEveryStep)",
	"core/frontend/chunkstore/snapshot_operation.go repairOperationFromBinding -> ReadHead":       "refuses ErrHeadAbsent without recreating a missing receipt (probe TestSnapshotOperationTornAdmissionWithAbsentHEADRefuses)",
	"core/host/volume/snapshot_operation.go startSnapshotOperation -> ReadHead":                   "absent HEAD refuses before async intent admission (TestSnapshotOperationAsyncMissingHeadRefuses)",
	"core/host/volume/chunk_control.go snapshotOperationAttempt -> ReadHead":                      "absent HEAD refuses before intent creation or publication (TestSnapshotOperationMissingHeadRefusesBeforeIntent)",
	"core/frontend/chunkstore/layout_verify.go verifyHead -> LookupEntry":                         "absent or unknown generation makes verify incomplete and suppresses MISSING/ORPHAN (TestVerifyLayoutRequiresStableHeadForMissingAndOrphans)",
	"core/frontend/chunkstore/layout_verify.go verifyHead -> DecodeLayoutHeadEntry":               "invalid inline envelope supplies no generation and cannot confirm findings (TestVerifyLayoutRequiresStableHeadForMissingAndOrphans)",
	"core/frontend/chunkstore/startup_head_probe.go checkConditionalHead -> ReadHead":             "absent/unreadable/changed disposable HEAD refuses startup; no volume HEAD is read (TestCatalogStartupRequiresWrongGenerationHeadRefusal)",
	"core/frontend/chunkstore/startup_head_probe.go probeChunkCondition -> LookupEntry":           "absent/unreadable disposable HEAD leaves the chunk guard off (page re-read only); no volume HEAD is read (TestCatalogStartupRequiresWrongGenerationHeadRefusal)",
	"cmd/blockvolume/chunk_maintenance.go newChunkMaintenance -> ReadHead":                        "diagnostic absent HEAD reports headGen0 and headGenError; it neither authorizes nor changes cleaning (TestMaintenanceStatusRealPassAndTimeout/head-absent)",
	"core/frontend/chunkstore/layout_remote.go ProbeSnapshots -> ReadHead":                        "absent or failed reads do not infer snapshot deletion; open local activity skips the read (TestMaintenanceNoticesSnapshotDeleteWithoutNotification, TestLayoutSnapshotProbeSkipsOpenActivityWithoutReadingHEAD)",
	"core/frontend/durable/provider_seal_replay.go readLayoutSeal -> ReadHead":                    "absent, unreadable and foreign layout proof refuse without cached success (TestLayoutPlainDetachReplayAfterRestartNeedsNoLegacyFactory)",
	"core/frontend/durable/provider_layout.go settleLayoutStop -> ReadHead":                       "absent refuses unknown stop outcome, never resumes (probe TestLayoutStopAbortMustConfirmItsOutcome)",
	"core/frontend/durable/provider_layout.go startLayoutRoot -> ReadHead":                        "the diagnostic re-read after Start refusal cannot turn an absent HEAD into a claim; Start already refused it (probe TestLayoutStoreMissingHEADRefusesStart)",
	"core/frontend/chunkstore/layout_store.go updateBound -> ReadHeadObserved":                    "rule 2's one read after a bound process's refused write: absent HEAD is another writer's change, so the process has lost the volume; no write follows (probe TestBlock12Step1_PreviousLiveProcessIsRefusedAfterRestart)",
	"cmd/blockvolume/workspace_lease.go workspaceLayoutDetachedGeneration -> ReadHead":            "absent refuses ACK (probe TestWorkspaceLayoutDetachedProof)",
	"cmd/blockvolume/chunk_remote.go chunkAttachCheck -> ReadHead":                                "absent refuses attach without creating VOLUME or HEAD (TestChunkAttachCheckAppliesVolumeRules)",
	"core/frontend/chunkstore/layout_settle.go settleSoon -> ReadHead":                            "settles a lost reply at once through the bound ReadHead (rule 2's read first): absent HEAD is Settle's not-this-write case, the process has lost the volume; the settler writes nothing else (probe TestBlock12LostReplySettledAtOnce)",
	"core/frontend/chunkstore/delete_named.go DeleteNamedVolume -> ReadHeadObserved":              "the delete's raw read: absent HEAD is ErrHeadAbsent, nothing written or deleted (TestDeleteNamedVolume*)",
	"core/frontend/chunkstore/delete_named.go sweepNamed -> ReadHeadObserved":                     "the sweep's licence read: absent HEAD (or not Deleting, or another id) deletes nothing (TestSweepNamedNeedsADeletingRecordOfItsId)",
	"core/frontend/chunkstore/clean_named.go CleanNamed -> ReadHeadObserved":                      "the one raw read R garbage is derived from: absent HEAD is ErrHeadAbsent and nothing is deleted (TestCleanNamed*)",
	"core/frontend/chunkstore/holder_store.go HeldRecord -> ReadHeadObserved":                     "the holder's one raw read at the top of its maintenance pass: absent HEAD is ErrHeadAbsent, nothing is written, listed or deleted and the pass does not run (TestHeldRecordNeedsTheBindingAndTheRecord)",
	"core/frontend/chunkstore/layout/start_at.go StartAt -> ReadHead":                             "absent HEAD refuses the opening with ErrHeadAbsent, nothing written (TestStartAtAbsentHeadRefuses)",
	"core/frontend/chunkstore/layout/recover_at.go RecoverAt -> ReadHead":                         "absent HEAD refuses the restore with ErrHeadAbsent, nothing written (TestRecoverAtRefusalsWriteNothing: an absent record)",
	"core/frontend/durable/provider_layout.go namedVolume -> ReadHead":                            "absent HEAD: not born, the VOLUME record decides; nothing written (TestNamedVolumeOnAnAbsentHead)",
	"core/frontend/durable/provider_layout.go namedRefusal -> ReadHead":                           "absent HEAD names the default cure (start again with the current version), nothing written (TestNamedRefusalOnAnAbsentHead)",
	"core/frontend/durable/provider_layout.go startLayoutAt -> ReadHead":                          "absent HEAD seeds nothing and claims nothing: StartAt refuses ErrHeadAbsent (TestStartAtAbsentHeadRefuses)",
	"core/frontend/durable/provider_recover_at.go startLayoutRestore -> ReadHead":                 "absent HEAD seeds nothing and restores nothing: RecoverAt refuses ErrHeadAbsent (TestRecoverAtRefusalsWriteNothing: an absent record)",
	"core/frontend/chunkstore/layout_store.go ReadHead -> ReadHeadObserved":                       "found=false passes through; no missing HEAD is invented (TestLayoutStoreMissingHEADRefusesStart)",
	"core/frontend/chunkstore/layout_store.go ReadHeadObserved -> LookupEntry":                    "found=false; Start refuses without writing (probe TestLayoutStoreMissingHEADRefusesStart)",
	"core/frontend/chunkstore/layout_store.go decodeHeadEntry -> DecodeLayoutHeadEntry":           "an unnamed store's decode, the shared canonical entry decoder for every HEAD reader (TestLayoutStoreMissingHEADRefusesStart)",
	"core/frontend/chunkstore/layout_store.go decodeHeadEntry -> decodeNamedHeadEntry":            "a named store's decode of its record at names/<name>, against the identity it was opened with: another id or birth is ErrIdentity (TestANamedStoreRefusesARecordOfAnotherIdentity)",
	"core/frontend/chunkstore/layout_store.go decodeNamedHeadEntry -> DecodeNamedHead":            "the codec's decode of a record under names/: version 1 with its birth, else malformed (TestARecordInTheWrongNamespaceIsRefused)",
	"core/frontend/chunkstore/catalog_b.go OpenNamed -> LookupEntry":                              "the cold open by name: an absent record is ErrHeadAbsent, nothing is written and the unnamed namespace is not searched (TestTheTwoNamespacesNeverFallBack)",
	"core/frontend/chunkstore/catalog_b.go OpenNamed -> decodeNamedHeadEntry":                     "the cold open fixes the identity (id and birth) every later read and write is checked against (TestOpenNamedFindsTheRecordByNameAlone)",
	"core/frontend/chunkstore/named_create.go createNamedRecord -> OpenNamed":                     "a create (a plain one, or a start from an image) that found the name taken reads the record: absent then (records are never removed) is ErrHeadAbsent, nothing written (TestANamedCreateRerunWritesNothing)",
	"core/frontend/chunkstore/list_named.go namedRow -> decodeNamedHeadEntry":                     "a record that came with the listing of names/: an absent one is not listed, one that cannot be read is a row with its error, and it fails the listing of images; nothing is written (TestNamedListNamesWhatItCannotRead, TestBlock12ListPublishedImagesIsARead)",
	"core/frontend/chunkstore/restore_show.go ShowNamedRestore -> OpenNamed":                      "the show before a restore reads the record by name: an absent record fails the show with ErrHeadAbsent; nothing is written, to the record or to any object (TestShowNamedRestoreIsARead)",
	"core/frontend/chunkstore/start_named_from.go StartNamedFrom -> OpenNamed":                    "a start reads the IMAGE's record by name before it writes anything: an absent record is ErrHeadAbsent, any record that is not Published is refused, nothing written under any id and no record created (TestBlock12StartNamedFromRefusesASourceThatIsNotPublished); then it reads the TARGET name, still before any write: ABSENT is the only answer that lets the start go on, a record there answers the start (EXISTS, CONFLICT, deleted) and a failed read stops it, nothing sent to the store (TestBlock12StartNamedFromATakenNameWritesNothing)",
	"cmd/blockvolume/named_open.go openNamedVolume -> OpenNamed":                                  "a named volume's process reads its record by name before anything local: an absent record at a first opening is ErrHeadAbsent, final (exit 78), nothing written and nothing local created; absent at a restart with the local copy present, or a disk that cannot be examined, retries (exit 75); it checks local presence, not the holder's identity (cmd/blockvolume TestOpenNamedVolumeRefusalsAreFinalAndCreateNothing, TestStartNamedVolumeAbsentRecord, TestStartNamedVolumeExits)",
	"cmd/sw-block/chunk_named.go chunkNamedDelete -> OpenNamed":                                   "the named delete resolves the name: an absent record is ErrHeadAbsent, nothing written; and it reads the record again for its answer (TestNamedCreateAndDeleteCallNoMaster)",
	"cmd/sw-block/chunk_named.go chunkNamedPublish -> OpenNamed":                                  "the named publish resolves the name: an absent record is ErrHeadAbsent, a non-zero exit, nothing written and no record created at the name (TestNamedPublishAtTheCommand)",
	"cmd/sw-block/chunk_named.go namedPublishFailure -> OpenNamed":                                "a failed publish reads the record only to PRINT what it shows (id, generation, state); an absent or unreadable record prints that it cannot be read; nothing is written (TestNamedPublishAtTheCommand)",
	"cmd/sw-block/chunk_named.go namedDeleteFailure -> OpenNamed":                                 "a failed delete reads the record only to PRINT what it shows (id, generation, state); an absent or unreadable record prints that it cannot be read; nothing is written (TestNamedCreateAndDeleteCallNoMaster)",
	"cmd/sw-block/host.go namedRecordOf -> OpenNamed":                                             "the server's program reads whose a name is, its state and its size before it takes a volume that is new here: an absent record is ErrHeadAbsent, the volume is refused as no_record, nothing written in the store or on the disk; and before it removes the old copy of a stopped volume: an absent or unreadable record removes nothing, also when the copy is given up (cmd/sw-block TestTheHostReadsTheRecordAndWritesNothing, core/host/node TestSizeOfNew, TestWhichCopyIsNeeded, TestACopyStaysAsItIs)",
	"cmd/sw-block/chunk_named_detach.go namedDetachFirst -> OpenNamed":                            "a named detach reads the record by name before it asks any process: an absent record is ErrHeadAbsent (\"no named volume\"), nothing written, the master never asked (cmd/sw-block TestBlock12NamespaceSweepEachNamesakeUntouched, the name-only-pre-1.2 detach row; TestBlock12NamedDetachRepeatReadsTheRecordAndMatchesItsEpoch)",
	"core/frontend/chunkstore/catalog_b.go ReadHeadObserved -> ReadHeadObserved":                  "found=false to the caller (probe BCatalog)",
	"core/host/master/workspace_layout_head.go NewLayoutWorkspaceHEADReader -> ReadHeadObserved":  "absent refuses ErrHeadAbsent, any failed read refuses; identity comes from master intent (TestWorkspaceLayoutHEADRefusalsAndStates)",
	"cmd/blockmaster/layout_create.go layoutHeadReader -> ReadHead":                               "absent refuses restore before target persistence (TestMasterLayoutHeadReaderRefusesAbsentHead)",
	"core/host/volume/chunk_control.go ListSnapshots -> ReadHead":                                 "refuses ErrHeadAbsent without creating HEAD (TestChunkControlUsesTheBoundLayoutIdentity)",
	"core/frontend/chunkstore/layout/delete.go OperatorReleaseDependent -> ReadHead":              "reads the source's HEAD (absent: refuses ErrHeadAbsent) and the target's: a target without HEAD (never created, or a restore that died between its VOLUME and its HEAD) gets a deleted HEAD written exclusively before the release (probe LayoutOperatorRelease)",
	"core/frontend/chunkstore/layout/start.go Start -> ReadHead":                                  "refuses ErrHeadAbsent and creates nothing (probe LayoutStart)",
	"core/frontend/chunkstore/layout/remove.go removePlanned -> ReadHead":                         "refuses ErrHeadAbsent and writes nothing to chunks, roots or segments (probe LayoutRemoval)",
	"core/frontend/chunkstore/layout/snapshots.go RunAddDependent -> ReadHead":                    "refuses ErrHeadAbsent before reading any root and writes nothing (probe LayoutAddDependent)",
	"core/frontend/chunkstore/catalog_b.go DeleteVolume -> ReadHead":                              "refuses ErrHeadAbsent before any write (probe BCatalog)",
	"core/frontend/chunkstore/catalog_b.go withRecordedSource -> ReadHead":                        "an absent recorded source has no dependent to release: the delete adds no source and writes none (probe TestBCatalog_DeleteGoesOnPastARecordedSourceWithoutHead)",
	"core/frontend/chunkstore/catalog_b.go ReadHead -> ReadHead":                                  "found=false to the caller, which reports no HEAD (probe BCatalog)",
	"core/frontend/chunkstore/retain_b.go Retain -> ReadHead":                                     "refuses ErrHeadAbsent, deletes nothing (probe BCatalog)",
	"core/frontend/chunkstore/retain_b.go SetRetention -> ReadHead":                               "refuses ErrHeadAbsent, writes no policy (probe BCatalog)",
	"core/frontend/chunkstore/catalog_b.go Usage -> ReadHead":                                     "refuses ErrHeadAbsent (probe BCatalog)",
	"core/frontend/chunkstore/layout_remote.go AbortOpenSession -> ReadHead":                      "refuses ErrHeadAbsent, aborts nothing (probe LayoutRemote)",
	"core/frontend/chunkstore/layout_remote.go CommitPendingSnapshot -> ReadHead":                 "refuses ErrHeadAbsent, commits nothing (probe LayoutRemote)",
	"core/frontend/durable/provider_layout_snapshot.go SnapshotVolume -> ReadHead":                "the layout remote's HEAD read: refuses ErrHeadAbsent, names nothing (probe LayoutRemote)",
	"core/frontend/chunkstore/layout_remote.go prepareCommitLocked -> ReadHead":                   "refuses ErrHeadAbsent, writes nothing (probe LayoutRemote: CASHead, CheckCommit)",
	"core/frontend/chunkstore/layout_remote.go casHead -> ReadHead":                               "refuses ErrHeadAbsent, writes nothing (probe LayoutRemote; CASHead and CASHeadDelta)",
	"core/frontend/chunkstore/layout_remote.go ReadHead -> ReadHead":                              "refuses ErrHeadAbsent (probe LayoutRemote)",
	"core/frontend/chunkstore/layout_remote.go rollBackLocked -> ReadHead":                        "refuses ErrHeadAbsent before any Begin or upload (probe LayoutRemote)",
	"core/frontend/chunkstore/layout/create.go createVolume -> ReadHead":                          "reads HEAD only after its exclusive create found one; absent then refuses ErrIdentity, writes nothing more (probe LayoutCreate)",
	"core/frontend/chunkstore/layout/head.go runTransition -> ReadHead":                           "refuses ErrHeadAbsent and writes nothing; no layout transition creates a HEAD (probe LayoutTransition)",
	"core/frontend/chunkstore/snapshot_operation_cleanup.go deleteSnapshotOperations -> ReadHead": "absent or not-deleted HEAD refuses cleanup without deleting operation authority (TestSnapshotOperationCleanupRequiresDeletedHead)",
	// above the chunk store: they read through the layout remote's GetHead, so an
	// absent HEAD reaches them as ErrHeadAbsent, never as a zero HEAD (probe LayoutRemote)
	"cmd/sw-block/chunk_b.go chunkShowContext -> ReadHead":                                "found=false: prints a null head, including via the chunkShow wrapper (probe TestOpsChunk_AbsentVolume)",
	"cmd/sw-block/chunk_b.go chunkSnapshots -> ReadHead":                                  "refuses volume_not_found (probe TestOpsChunk_AbsentVolume)",
	"cmd/sw-block/chunk_b.go chunkSnapshotDelete -> ReadHead":                             "absent HEAD takes the name-only route, which refuses volume_not_found before any operation record (probe TestOpsChunk_AbsentVolume)",
	"core/frontend/chunkstore/snapshot_delete_target.go SnapshotDeleteTarget -> ReadHead": "refuses ErrHeadAbsent (volume_not_found) before operation admission (probe TestSnapshotDeletePublicAbsentHeadRefuses)",
	"core/host/volume/chunk_control.go DeleteSnapshot -> ReadHead":                        "absent HEAD takes the name-only route, which refuses ErrHeadAbsent with no operation admitted and no cleaning kicked (probe TestSnapshotDeleteHolderAbsentHeadRefuses)",
	"core/host/volume/chunk_control.go deleteSnapshotOperation -> ReadHead":               "after a later refused try: absent HEAD kicks no cleaning, and the operation's next read refuses ErrHeadAbsent (probe TestSnapshotDeleteHolderHeadGoneWhileRefusedKicksNoMore)",
	"core/frontend/durable/provider_chunk.go GetHead -> GetHead":                          "ErrHeadAbsent from the layout remote (probe LayoutRemote)",
	"core/frontend/durable/provider_chunk.go EachSegment -> GetHead":                      "a remote without a segment read: ErrHeadAbsent from its GetHead, as GetHead (probe LayoutRemote)",
	"core/frontend/durable/provider_chunk.go GetHeadRoot -> GetHeadRoot":                  "ErrHeadAbsent from the layout remote (probe LayoutRemote)",
	"core/storage/chunk_head_belt.go confirmChunkHead -> GetHead":                         "ErrHeadAbsent from the layout remote: not confirmed (probe LayoutRemote)",
	"core/storage/chunk_head_belt.go confirmChunkHead -> GetHeadRoot":                     "ErrHeadAbsent from the layout remote: not confirmed (probe LayoutRemote)",
	"core/storage/chunk_layer.go endSessionConfirmed -> GetHeadRoot":                      "ErrHeadAbsent from the layout remote: the no-op cut's end not confirmed, an error (probe LayoutRemote)",
	"core/storage/chunk_head_belt.go readChunkHead -> GetHead":                            "ErrHeadAbsent from the layout remote (probe LayoutRemote)",
	"core/storage/chunk_head_belt.go readChunkHeadRoot -> GetHeadRoot":                    "ErrHeadAbsent from the layout remote (probe LayoutRemote)",
	"core/storage/chunk_layer.go readAttachHead -> GetHead":                               "ErrHeadAbsent from the layout remote; its segment read (EachSegment) reads HEAD as GetHead does (headIdentityLocked) (probe LayoutRemote)",
}

// TestHeadReaders_Enumeration lists every HEAD reader in core/ and cmd/ from
// the source and fails when one is added or removed without updating
// headReaders (and its probe).
func TestHeadReaders_Enumeration(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	found := map[string]bool{}
	for _, top := range []string{"core", "cmd"} {
		err := filepath.Walk(filepath.Join(root, top), func(p string, fi os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			if fi.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") || strings.Contains(p, "filerpb") || strings.Contains(p, "masterpb") {
				return nil
			}
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, p, nil, 0)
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
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					name := ""
					switch x := call.Fun.(type) {
					case *ast.SelectorExpr:
						name = x.Sel.Name
					case *ast.Ident:
						name = x.Name
					}
					hit := name == "ReadHead" || name == "ReadHeadObserved" || name == "GetHead" || name == "GetHeadRoot" || name == "getHeadRoot" || name == "headExists" || name == "DecodeLayoutHeadEntry" || name == "OpenNamed" || name == "decodeNamedHeadEntry" || name == "DecodeNamedHead"
					if name == "LookupEntry" {
						for _, a := range call.Args {
							if id, ok := a.(*ast.Ident); ok && id.Name == "headName" {
								hit = true
							}
							if sel, ok := a.(*ast.SelectorExpr); ok && sel.Sel.Name == "HeadName" {
								hit = true // layout.HeadName
							}
						}
					}
					if hit {
						found[rel+" "+fn.Name.Name+" -> "+name] = true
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
	var added, removed []string
	for k := range found {
		if _, ok := headReaders[k]; !ok {
			added = append(added, k)
		}
	}
	for k := range headReaders {
		if !found[k] {
			removed = append(removed, k)
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	if len(added) != 0 || len(removed) != 0 {
		t.Fatalf("HEAD readers changed: classify each new reader's absent-HEAD behaviour in headReaders with a probe.\nnew: %v\ngone: %v", added, removed)
	}
}

// TestHeadReaders_AbsentHeadProbes pins, per reader, what today's code does
// when HEAD is absent (see headReaders).
func TestHeadReaders_AbsentHeadProbes(t *testing.T) {
	ctx := context.Background()
	t.Run("LayoutTransition", func(t *testing.T) {
		st := &absentLayoutHead{}
		if _, err := layout.RunBegin(ctx, st, layout.HolderID{Epoch: 1, Holder: "h"}, "s"); !errors.Is(err, layout.ErrHeadAbsent) {
			t.Fatalf("layout transition over an absent HEAD: %v; want ErrHeadAbsent", err)
		}
		if st.updates != 0 {
			t.Fatalf("layout transition over an absent HEAD wrote %d times", st.updates)
		}
	})
	t.Run("LayoutAddDependent", func(t *testing.T) {
		r, err := layout.NewReader("/swblock/chunks", "v1", func(context.Context, string) ([]byte, bool, error) { return nil, false, nil })
		if err != nil {
			t.Fatal(err)
		}
		st := &absentLayoutHead{}
		if _, err := layout.RunAddDependent(ctx, st, r, "daily", layout.Dependent{Target: "t", TargetID: layout.VolumeID{1}}); !errors.Is(err, layout.ErrHeadAbsent) || st.updates != 0 {
			t.Fatalf("add dependent over an absent HEAD: %v (%d writes); want ErrHeadAbsent and none", err, st.updates)
		}
	})
	t.Run("BCatalog", func(t *testing.T) {
		f := newFakeFiler()
		c, err := NewBCatalog(f, newFakeBlobs(), "/blocks")
		if err != nil {
			t.Fatal(err)
		}
		v := VolumeRef{Name: "v", ID: layout.VolumeID{1}}
		if _, found, err := c.ReadHead(ctx, v); found || err != nil {
			t.Fatalf("catalog read of an absent HEAD: found %t, %v", found, err)
		}
		if _, err := c.Usage(ctx, v); !errors.Is(err, layout.ErrHeadAbsent) {
			t.Fatalf("usage of an absent HEAD: %v; want ErrHeadAbsent", err)
		}
		if _, err := c.Retain(ctx, v, time.Now(), false); !errors.Is(err, layout.ErrHeadAbsent) {
			t.Fatalf("retain of an absent HEAD: %v; want ErrHeadAbsent", err)
		}
		if err := c.SetRetention(ctx, v, retain.DefaultPolicy()); !errors.Is(err, layout.ErrHeadAbsent) || len(f.written) != 0 {
			t.Fatalf("policy of an absent HEAD: %v (%d writes); want ErrHeadAbsent and none", err, len(f.written))
		}
		if _, err := c.DeleteVolume(ctx, v, okDeleteAuthority{}); !errors.Is(err, layout.ErrHeadAbsent) || len(f.written) != 0 {
			t.Fatalf("delete of an absent HEAD: %v (%d writes); want ErrHeadAbsent and none", err, len(f.written))
		}
	})
	t.Run("LayoutRemote", func(t *testing.T) {
		f := newFakeFiler()
		c, err := NewBCatalog(f, newFakeBlobs(), "/blocks")
		if err != nil {
			t.Fatal(err)
		}
		r, err := NewLayoutRemote(c, VolumeRef{Name: "v", ID: layout.VolumeID{1}}, layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k"})
		if err != nil {
			t.Fatal(err)
		}
		r.SetSnapshot("x", layout.SnapshotMeta{}, 0)
		if err := r.CommitPendingSnapshot(ctx); !errors.Is(err, layout.ErrHeadAbsent) || len(f.written) != 0 {
			t.Fatalf("naming over an absent HEAD: %v (%d writes); want ErrHeadAbsent and none", err, len(f.written))
		}
		if _, err := r.AbortOpenSession(ctx); !errors.Is(err, layout.ErrHeadAbsent) {
			t.Fatalf("settling a stop over an absent HEAD: %v; want ErrHeadAbsent", err)
		}
		if _, err := r.ReadHead(ctx); !errors.Is(err, layout.ErrHeadAbsent) {
			t.Fatalf("kernel HEAD read of an absent HEAD: %v; want ErrHeadAbsent", err)
		}
		if _, err := r.GetHead(ctx); !errors.Is(err, layout.ErrHeadAbsent) {
			t.Fatalf("engine HEAD read of an absent HEAD: %v; want ErrHeadAbsent", err)
		}
		if _, err := r.GetHeadRoot(ctx); !errors.Is(err, layout.ErrHeadAbsent) {
			t.Fatalf("engine HEAD identity read of an absent HEAD: %v; want ErrHeadAbsent", err)
		}
		if _, err := r.CASHead(ctx, storage.ChunkHeadVersion{Gen: 0, Epoch: 1}, storage.ChunkHead{Epoch: 1}); !errors.Is(err, layout.ErrHeadAbsent) || len(f.written) != 0 {
			t.Fatalf("engine commit over an absent HEAD: %v (%d writes); want ErrHeadAbsent and none", err, len(f.written))
		}
		if err := r.CheckCommit(ctx, storage.ChunkHeadVersion{Gen: 0, Epoch: 1}, storage.ChunkHead{Epoch: 1}); !errors.Is(err, layout.ErrHeadAbsent) || len(f.written) != 0 {
			t.Fatalf("engine commit check over an absent HEAD: %v (%d writes); want ErrHeadAbsent and none", err, len(f.written))
		}
	})
	t.Run("LayoutCreate", func(t *testing.T) {
		st := &existsButAbsent{}
		if _, err := layout.CreateVolume(ctx, st, layout.Volume{ID: layout.VolumeID{1}, Name: "v", Geometry: layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, Format: layout.VolumeFormat}); !errors.Is(err, layout.ErrIdentity) {
			t.Fatalf("create whose HEAD create found one that then reads absent: %v; want ErrIdentity", err)
		}
	})
	t.Run("LayoutRemoval", func(t *testing.T) {
		r, err := layout.NewReader("/swblock/chunks", "v1", func(context.Context, string) ([]byte, bool, error) { return nil, false, nil })
		if err != nil {
			t.Fatal(err)
		}
		pool := &countingPool{}
		if _, err := layout.RemoveUnreachable(ctx, &absentLayoutHead{}, r, pool, layout.HolderID{Epoch: 1, Holder: "h"}, "c", 0, []layout.ChunkName{layout.NameChunk(1, []byte("x"))}); !errors.Is(err, layout.ErrHeadAbsent) {
			t.Fatalf("layout removal over an absent HEAD: %v; want ErrHeadAbsent", err)
		}
		for kind, name := range map[string]string{
			layout.RootDir: (layout.RootName{Hash: layout.Sum([]byte("root"))}).String(),
			layout.SegDir:  (layout.SegName{Hash: layout.Sum([]byte("segment"))}).String(),
		} {
			if _, err := layout.NewCleaner(&absentLayoutHead{}, r, pool, layout.HolderID{Epoch: 1, Holder: "h"}, "c").Page(ctx, kind, 0, []string{name}); !errors.Is(err, layout.ErrHeadAbsent) {
				t.Fatalf("%s removal over absent HEAD: %v", kind, err)
			}
		}
		if pool.writes != 0 {
			t.Fatalf("layout removal over an absent HEAD wrote %d times to the objects", pool.writes)
		}
	})
	t.Run("LayoutOperatorRelease", func(t *testing.T) {
		tid, err := layout.NewVolumeID()
		if err != nil {
			t.Fatal(err)
		}
		vb, err := layout.Volume{ID: tid, Name: "t", Geometry: layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, Format: layout.VolumeFormat}.Encode()
		if err != nil {
			t.Fatal(err)
		}
		withVolume := func(context.Context, string) ([]byte, bool, error) { return vb, true, nil }
		r, err := layout.NewReader("/swblock/chunks", "t", withVolume)
		if err != nil {
			t.Fatal(err)
		}
		src := &presentLayoutHead{}
		withVol := &absentLayoutHead{}
		if _, err := layout.OperatorReleaseDependent(ctx, src, withVol, r, tid); err != nil || withVol.created == nil || withVol.created.State != layout.StateDeleted {
			t.Fatalf("operator release of a target with VOLUME and no HEAD: %v, tombstone %+v; want a deleted HEAD written, then the release", err, withVol.created)
		}
		none, _ := layout.NewReader("/swblock/chunks", "t", func(context.Context, string) ([]byte, bool, error) { return nil, false, nil })
		tomb := &absentLayoutHead{}
		if _, err := layout.OperatorReleaseDependent(ctx, src, tomb, none, tid); err != nil || tomb.created == nil || tomb.created.State != layout.StateDeleted || tomb.created.VolumeID != tid {
			t.Fatalf("operator release of a target never created: %v, tombstone %+v; want a deleted HEAD of the target's id written before the release", err, tomb.created)
		}
		absent := &absentLayoutHead{}
		if _, err := layout.OperatorReleaseDependent(ctx, absent, &absentLayoutHead{}, r, tid); !errors.Is(err, layout.ErrHeadAbsent) || absent.updates != 0 {
			t.Fatalf("operator release with the source HEAD absent: %v; want ErrHeadAbsent", err)
		}
	})
	t.Run("LayoutStart", func(t *testing.T) {
		st := &absentLayoutHead{}
		if _, err := layout.Start(ctx, st, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "h"}, layout.LocalRoot{Geometry: layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: "k", Fresh: true, CanStartFrom: anyStart}); !errors.Is(err, layout.ErrHeadAbsent) || st.updates != 0 {
			t.Fatalf("start over an absent HEAD: %v, %d writes; want ErrHeadAbsent and none", err, st.updates)
		}
	})
}

// absentLayoutHead is a layout HEAD store whose HEAD is absent; it records
// a tombstone created in it.
type absentLayoutHead struct {
	updates int
	created *layout.Head
}

func (a *absentLayoutHead) CreateDeletedHead(_ context.Context, h layout.Head, cause layout.HeadWriteCause) error {
	a.created = &h
	return nil
}

func (a *absentLayoutHead) ReadHead(context.Context) (layout.Head, bool, error) {
	return layout.Head{}, false, nil
}

func (a *absentLayoutHead) UpdateHead(context.Context, uint64, layout.Head, layout.HeadWriteCause) error {
	a.updates++
	return nil
}

// countingPool is a layout object store that counts writes and holds
// nothing.
type countingPool struct{ writes int }

func (p *countingPool) Stat(context.Context, string) (layout.ObjectMeta, bool, error) {
	return layout.ObjectMeta{}, false, nil
}
func (p *countingPool) Create(context.Context, string, []byte, string) error { p.writes++; return nil }
func (p *countingPool) Reuse(context.Context, string, layout.ObjectMeta, string) error {
	p.writes++
	return nil
}
func (p *countingPool) Mark(context.Context, string, layout.ObjectMeta, string) error {
	p.writes++
	return nil
}
func (p *countingPool) DeleteMarked(context.Context, string, string) error { p.writes++; return nil }
func (p *countingPool) DeleteOfVolume(context.Context, string, layout.VolumeID) error {
	p.writes++
	return nil
}

// presentLayoutHead is a layout HEAD store whose HEAD is present (a live,
// idle volume); it counts updates.
type presentLayoutHead struct{ updates int }

func (p *presentLayoutHead) ReadHead(context.Context) (layout.Head, bool, error) {
	id, _ := layout.NewVolumeID()
	return layout.Head{Gen: 1, VolumeID: id, Epoch: 1, Holder: "h", ClaimID: "k", Activity: layout.Activity{Kind: layout.ActIdle}}, true, nil
}

func (p *presentLayoutHead) UpdateHead(context.Context, uint64, layout.Head, layout.HeadWriteCause) error {
	p.updates++
	return nil
}

type okClaimLease struct{}

func (okClaimLease) OldLeaseEnded(context.Context, uint64) error { return nil }

// existsButAbsent: VOLUME is created; the HEAD create reports one exists,
// yet HEAD then reads absent (removed in between).
type existsButAbsent struct{}

func (existsButAbsent) ReadHead(context.Context) (layout.Head, bool, error) {
	return layout.Head{}, false, nil
}
func (existsButAbsent) CreateHead(context.Context, layout.Head, layout.HeadWriteCause) error {
	return layout.ErrExists
}
func (existsButAbsent) CreateVolumeRecord(context.Context, layout.Volume) error { return nil }
func (existsButAbsent) ReadVolumeRecord(context.Context) (layout.Volume, bool, error) {
	return layout.Volume{}, false, nil
}

func (s *absentLayoutHead) ReadVolumeRecord(context.Context) (layout.Volume, bool, error) {
	return layout.Volume{}, false, nil
}
