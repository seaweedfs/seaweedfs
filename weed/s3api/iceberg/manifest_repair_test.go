package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	icebergmanifest "github.com/apache/iceberg-go"
	"github.com/gorilla/mux"
	"github.com/linkedin/goavro/v2"
	"github.com/seaweedfs/seaweedfs/weed/kms"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The testdata fixtures were written by ClickHouse 25.8's experimental
// Iceberg insert against a SeaweedFS table bucket. clickhouse_rel holds the
// default output (bucket-relative paths, no field-id annotations);
// clickhouse_abs was written with write_full_path_in_iceberg_metadata=1
// (absolute paths, still no field-ids).

type fakeManifestStore struct {
	files  map[string][]byte
	saved  map[string][]byte
	loads  []string
	saves  int
	onSave func(location string) error
}

func newFakeManifestStore() *fakeManifestStore {
	return &fakeManifestStore{files: map[string][]byte{}, saved: map[string][]byte{}}
}

func (f *fakeManifestStore) loadFile(_ context.Context, location string) ([]byte, map[string][]byte, error) {
	f.loads = append(f.loads, location)
	if data, ok := f.files[location]; ok {
		return data, nil, nil
	}
	return nil, nil, fmt.Errorf("no file at %s", location)
}

func (f *fakeManifestStore) saveFile(_ context.Context, location string, data []byte, _ map[string][]byte) error {
	if _, taken := f.files[location]; taken {
		return filer_pb.ErrEntryAlreadyExists
	}
	f.files[location] = data
	f.saved[location] = data
	f.saves++
	if f.onSave != nil {
		return f.onSave(location)
	}
	return nil
}

func (f *fakeManifestStore) deleteFile(_ context.Context, location string) error {
	if _, ok := f.saved[location]; !ok {
		return fmt.Errorf("%s is not a file this store created", location)
	}
	delete(f.files, location)
	delete(f.saved, location)
	return nil
}

func loadFixture(t *testing.T, parts ...string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(append([]string{"testdata"}, parts...)...))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	return data
}

const (
	relTableLocation = "s3://iceberg-tables/wprobe/target_rel"
	relListName      = "snap-449670589-2-48b874af-90f6-4e5e-8002-df91e59c8a0c.avro"
	relManifestName  = "690958a2-9936-4a04-8117-d8104c977195.avro"
	absTableLocation = "s3://iceberg-tables/wprobe/target"
	absListName      = "snap-331611856-2-51798e6c-427b-4fc2-9149-99e75d96e045.avro"
	absManifestName  = "b317f0e5-10f3-41d6-86bc-8b42f01f3e86.avro"
)

// verifyRepairedManifests checks the repaired files with iceberg-go's strict
// typed readers: the manifest list parses, references the repaired manifest
// with the right length, and the manifest's data file path is absolute.
func verifyRepairedManifests(t *testing.T, store *fakeManifestStore, listLocation, tableLocation string) {
	t.Helper()

	listBytes, ok := store.files[listLocation]
	if !ok {
		t.Fatalf("repaired manifest list %s was not saved", listLocation)
	}
	if !bytes.Contains(listBytes, []byte(`"field-id"`)) {
		t.Fatalf("repaired manifest list schema has no field-id annotations")
	}

	manifests, err := icebergmanifest.ReadManifestList(bytes.NewReader(listBytes))
	if err != nil {
		t.Fatalf("iceberg-go cannot read repaired manifest list: %v", err)
	}
	if len(manifests) != 1 {
		t.Fatalf("manifest list has %d entries, want 1", len(manifests))
	}
	manifestPath := manifests[0].FilePath()
	if !strings.HasPrefix(manifestPath, tableLocation+"/metadata/") {
		t.Fatalf("manifest path %s is not absolute under the table location", manifestPath)
	}

	manifestBytes, ok := store.files[manifestPath]
	if !ok {
		t.Fatalf("manifest %s not present in store", manifestPath)
	}
	if manifests[0].Length() != int64(len(manifestBytes)) {
		t.Fatalf("manifest_length %d != stored size %d", manifests[0].Length(), len(manifestBytes))
	}
	if !bytes.Contains(manifestBytes, []byte(`"field-id"`)) {
		t.Fatalf("repaired manifest schema has no field-id annotations")
	}

	entries, err := icebergmanifest.ReadManifest(manifests[0], bytes.NewReader(manifestBytes), false)
	if err != nil {
		t.Fatalf("iceberg-go cannot read repaired manifest: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("manifest has %d entries, want 1", len(entries))
	}
	dataFile := entries[0].DataFile()
	if !strings.HasPrefix(dataFile.FilePath(), "s3://iceberg-tables/") {
		t.Fatalf("data file path %s is not absolute", dataFile.FilePath())
	}
	if dataFile.Count() != 2 {
		t.Fatalf("record count %d, want 2", dataFile.Count())
	}
	if len(dataFile.LowerBoundValues()) == 0 {
		t.Fatalf("lower bounds were lost in repair")
	}
}

func addSnapshotUpdateJSON(t *testing.T, manifestList string) []json.RawMessage {
	t.Helper()
	update := fmt.Sprintf(`{"action":"add-snapshot","snapshot":{"snapshot-id":449670589,"sequence-number":1,"timestamp-ms":1754625869000,"manifest-list":%q,"summary":{"operation":"append"},"schema-id":0}}`, manifestList)
	return []json.RawMessage{json.RawMessage(update)}
}

func TestRepairClickHouseRelativeManifests(t *testing.T) {
	store := newFakeManifestStore()
	store.files[relTableLocation+"/metadata/"+relListName] = loadFixture(t, "clickhouse_rel", relListName)
	store.files[relTableLocation+"/metadata/"+relManifestName] = loadFixture(t, "clickhouse_rel", relManifestName)

	rawUpdates := addSnapshotUpdateJSON(t, "wprobe/target_rel/metadata/"+relListName)
	repaired, changed := newManifestRepair(store, relTableLocation).repairAddSnapshotUpdates(context.Background(), rawUpdates)
	if !changed {
		t.Fatal("expected repair to change the update")
	}

	var update struct {
		Snapshot struct {
			ManifestList string `json:"manifest-list"`
			SnapshotID   int64  `json:"snapshot-id"`
			Summary      struct {
				Operation string `json:"operation"`
			} `json:"summary"`
		} `json:"snapshot"`
	}
	if err := json.Unmarshal(repaired[0], &update); err != nil {
		t.Fatalf("unmarshal repaired update: %v", err)
	}
	repairedList := update.Snapshot.ManifestList
	if !strings.HasPrefix(repairedList, relTableLocation+"/metadata/"+repairedManifestPrefix) || !strings.HasSuffix(repairedList, "-"+relListName) {
		t.Fatalf("manifest-list = %s, want a repaired copy of %s", repairedList, relListName)
	}
	// The rest of the snapshot survives the rewrite.
	if update.Snapshot.SnapshotID != 449670589 || update.Snapshot.Summary.Operation != "append" {
		t.Fatalf("snapshot fields were disturbed: %s", repaired[0])
	}

	verifyRepairedManifests(t, store, repairedList, relTableLocation)
}

func TestRepairClickHouseAbsoluteManifests(t *testing.T) {
	store := newFakeManifestStore()
	listLocation := absTableLocation + "/metadata/" + absListName
	store.files[listLocation] = loadFixture(t, "clickhouse_abs", absListName)
	store.files[absTableLocation+"/metadata/"+absManifestName] = loadFixture(t, "clickhouse_abs", absManifestName)

	repaired, changed, err := newManifestRepair(store, absTableLocation).repairManifestList(context.Background(), listLocation)
	if err != nil {
		t.Fatalf("repairManifestList: %v", err)
	}
	if !changed {
		t.Fatal("expected repair for missing field-ids")
	}
	verifyRepairedManifests(t, store, repaired, absTableLocation)
}

func TestRepairedManifestsAreLeftAlone(t *testing.T) {
	store := newFakeManifestStore()
	listLocation := absTableLocation + "/metadata/" + absListName
	store.files[listLocation] = loadFixture(t, "clickhouse_abs", absListName)
	store.files[absTableLocation+"/metadata/"+absManifestName] = loadFixture(t, "clickhouse_abs", absManifestName)

	firstPass, changed, err := newManifestRepair(store, absTableLocation).repairManifestList(context.Background(), listLocation)
	if err != nil || !changed {
		t.Fatalf("first pass: changed=%v err=%v", changed, err)
	}

	store.saved = map[string][]byte{}
	secondPass, changed, err := newManifestRepair(store, absTableLocation).repairManifestList(context.Background(), firstPass)
	if err != nil {
		t.Fatalf("second pass: %v", err)
	}
	if changed || secondPass != firstPass {
		t.Fatalf("second pass rewrote an already-repaired list: changed=%v location=%s", changed, secondPass)
	}
	if len(store.saved) != 0 {
		t.Fatalf("second pass saved files: %v", store.saved)
	}
}

// Every repair writes files of its own: the copies an earlier commit's snapshot
// points at keep their content and attributes when the same list comes again.
func TestRepeatedRepairKeepsEarlierCopies(t *testing.T) {
	const bucket, namespace, tableName = "iceberg-tables", "wprobe", "target"
	fc := &writeLogFiler{memFiler: newMemFiler()}
	seedNamespace(fc.memFiler, bucket, namespace, "alice")
	seedOwnedTable(fc.memFiler, bucket, namespace, tableName, "alice")
	metadataDir := metadataDirPath(bucket, namespace+"/"+tableName)
	for _, name := range []string{absListName, absManifestName} {
		fc.seed(metadataDir+"/"+name, &filer_pb.Entry{Name: name, Content: loadFixture(t, "clickhouse_abs", name)})
	}
	s := NewServer(fc, nil)

	commit := func(snapshotID int) *httptest.ResponseRecorder {
		t.Helper()
		body := fmt.Sprintf(`{"requirements":[],"updates":[{"action":"add-snapshot","snapshot":{"snapshot-id":%d,"sequence-number":%d,"timestamp-ms":%d,"manifest-list":%q,"summary":{"operation":"append"},"schema-id":0}}]}`,
			snapshotID, snapshotID, time.Now().UnixMilli(), absTableLocation+"/metadata/"+absListName)
		r := httptest.NewRequest(http.MethodPost, "/v1/"+bucket+"/namespaces/"+namespace+"/tables/"+tableName, strings.NewReader(body))
		r = mux.SetURLVars(r, map[string]string{"prefix": bucket, "namespace": namespace, "table": tableName})
		r = r.WithContext(s3_constants.SetIdentityNameInContext(r.Context(), "alice"))
		w := httptest.NewRecorder()
		s.handleUpdateTable(w, r)
		return w
	}
	repairedFiles := func() map[string]*filer_pb.Entry {
		found := map[string]*filer_pb.Entry{}
		for p, entry := range fc.entries {
			if strings.HasPrefix(p, metadataDir+"/"+repairedManifestPrefix) {
				found[p] = entry
			}
		}
		return found
	}

	if w := commit(1); w.Code != http.StatusOK {
		t.Fatalf("first commit: %d %s", w.Code, w.Body.String())
	}
	earlier := map[string]*filer_pb.Entry{}
	for p, entry := range repairedFiles() {
		entry.Extended[s3_constants.ExtObjectLockModeKey] = []byte("COMPLIANCE")
		entry.Extended[s3_constants.ExtRetentionUntilDateKey] = []byte("4070908800")
		earlier[p] = proto.Clone(entry).(*filer_pb.Entry)
	}
	if len(earlier) != 2 {
		t.Fatalf("first commit left %d repaired files, want the list and its manifest", len(earlier))
	}
	checkEarlier := func(after string) {
		t.Helper()
		for p, want := range earlier {
			if !proto.Equal(fc.entries[p], want) {
				t.Errorf("%s changed %s", after, p)
			}
		}
	}

	// The snapshot id is taken, so the commit is refused and writes nothing.
	fc.created = nil
	if w := commit(1); w.Code != http.StatusBadRequest {
		t.Fatalf("commit of a snapshot that exists: %d %s", w.Code, w.Body.String())
	}
	checkEarlier("a refused commit")
	if len(fc.created) != 0 {
		t.Errorf("a refused commit wrote %v", fc.created)
	}

	w := commit(2)
	if w.Code != http.StatusOK {
		t.Fatalf("second commit: %d %s", w.Code, w.Body.String())
	}
	checkEarlier("a second commit")
	var result struct {
		Metadata struct {
			Snapshots []struct {
				ManifestList string `json:"manifest-list"`
			} `json:"snapshots"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Metadata.Snapshots) != 2 {
		t.Fatalf("table has %d snapshots, want 2", len(result.Metadata.Snapshots))
	}
	written := newFakeManifestStore()
	for p, entry := range repairedFiles() {
		written.files[absTableLocation+"/metadata/"+filepath.Base(p)] = entry.Content
	}
	for _, snapshot := range result.Metadata.Snapshots {
		verifyRepairedManifests(t, written, snapshot.ManifestList, absTableLocation)
	}
}

// A commit that creates the table checks its updates before it repairs, too.
func TestRefusedCreateOnCommitRepairsNothing(t *testing.T) {
	const bucket, namespace, tableName = "iceberg-tables", "wprobe", "target"
	fc := &writeLogFiler{memFiler: newMemFiler()}
	seedNamespace(fc.memFiler, bucket, namespace, "alice")
	metadataDir := metadataDirPath(bucket, namespace+"/"+tableName)
	for _, name := range []string{absListName, absManifestName} {
		fc.seed(metadataDir+"/"+name, &filer_pb.Entry{Name: name, Content: loadFixture(t, "clickhouse_abs", name)})
	}
	place := placeNewEntry
	placeNewEntry = func(string, string) string { return absTableLocation }
	t.Cleanup(func() { placeNewEntry = place })

	snapshot := string(addSnapshotUpdateJSON(t, absTableLocation+"/metadata/"+absListName)[0])
	r := httptest.NewRequest(http.MethodPost, "/v1/"+bucket+"/namespaces/"+namespace+"/tables/"+tableName,
		strings.NewReader(`{"requirements":[{"type":"assert-create"}],"updates":[`+snapshot+`,`+snapshot+`]}`))
	r = mux.SetURLVars(r, map[string]string{"prefix": bucket, "namespace": namespace, "table": tableName})
	r = r.WithContext(s3_constants.SetIdentityNameInContext(r.Context(), "alice"))
	w := httptest.NewRecorder()
	NewServer(fc, nil).handleUpdateTable(w, r)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d (body: %s)", w.Code, http.StatusBadRequest, w.Body.String())
	}
	if len(fc.created) != 0 {
		t.Errorf("a refused commit wrote %v", fc.created)
	}
}

func TestRepairKeepsDeleteManifestContent(t *testing.T) {
	// The fixture lacks the OCF "content" key; the repaired copy must take the
	// content declared by the manifest-list entry, not default to data.
	raw := loadFixture(t, "clickhouse_rel", relManifestName)
	repaired, changed, err := repairManifest(raw, relTableLocation, 1)
	if err != nil || !changed {
		t.Fatalf("repairManifest: changed=%v err=%v", changed, err)
	}
	reader, err := goavro.NewOCFReader(bytes.NewReader(repaired))
	if err != nil {
		t.Fatalf("read repaired manifest: %v", err)
	}
	if got := string(reader.MetaData()["content"]); got != "deletes" {
		t.Fatalf(`OCF content = %q, want "deletes"`, got)
	}

	asData, _, err := repairManifest(raw, relTableLocation, 0)
	if err != nil {
		t.Fatalf("repairManifest: %v", err)
	}
	reader, err = goavro.NewOCFReader(bytes.NewReader(asData))
	if err != nil {
		t.Fatalf("read repaired manifest: %v", err)
	}
	if got := string(reader.MetaData()["content"]); got != "data" {
		t.Fatalf(`OCF content = %q, want "data"`, got)
	}

	// An existing content value that contradicts the manifest-list entry is
	// corrected, not preserved.
	relabeled, changed, err := repairManifest(asData, relTableLocation, 1)
	if err != nil || !changed {
		t.Fatalf("repairManifest on mismatched content: changed=%v err=%v", changed, err)
	}
	reader, err = goavro.NewOCFReader(bytes.NewReader(relabeled))
	if err != nil {
		t.Fatalf("read relabeled manifest: %v", err)
	}
	if got := string(reader.MetaData()["content"]); got != "deletes" {
		t.Fatalf(`OCF content after relabel = %q, want "deletes"`, got)
	}
}

func TestManifestContentValue(t *testing.T) {
	cases := []struct {
		record map[string]any
		want   int
	}{
		{map[string]any{"content": int32(1)}, 1},
		{map[string]any{"content": int64(1)}, 1},
		{map[string]any{"content": map[string]any{"int": int32(1)}}, 1},
		{map[string]any{"content": nil}, 0},
		{map[string]any{}, 0},
	}
	for _, c := range cases {
		if got := manifestContentValue(c.record); got != c.want {
			t.Errorf("manifestContentValue(%v) = %d, want %d", c.record, got, c.want)
		}
	}
}

func TestRepairSkipsLocationsOutsideMetadataDir(t *testing.T) {
	store := newFakeManifestStore()
	rawUpdates := addSnapshotUpdateJSON(t, "s3://other-bucket/elsewhere/list.avro")
	_, changed := newManifestRepair(store, relTableLocation).repairAddSnapshotUpdates(context.Background(), rawUpdates)
	if changed {
		t.Fatal("repair touched a manifest list outside the table metadata directory")
	}
}

func TestRepairLeavesUnreadableListAlone(t *testing.T) {
	store := newFakeManifestStore()
	store.files[relTableLocation+"/metadata/junk.avro"] = []byte("not avro")
	rawUpdates := addSnapshotUpdateJSON(t, relTableLocation+"/metadata/junk.avro")
	repaired, changed := newManifestRepair(store, relTableLocation).repairAddSnapshotUpdates(context.Background(), rawUpdates)
	if changed {
		t.Fatal("repair claimed to change an unreadable manifest list")
	}
	if !bytes.Equal(repaired[0], rawUpdates[0]) {
		t.Fatal("update was modified despite repair failure")
	}
}

// Each record's default is completed from two copies of the one before, so the
// schema text says little about what a parser makes of it.
func TestRepairSkipsManifestsThatExpand(t *testing.T) {
	fields := `{"name":"f0","type":{"type":"record","name":"r0","fields":[{"name":"n","type":"long","default":1}]}}`
	for i := 1; i < 8; i++ {
		fields += fmt.Sprintf(`,{"name":"f%d","type":{"type":"record","name":"r%d","fields":[{"name":"a","type":"r%d","default":{}},{"name":"b","type":"r%d","default":{}}]}}`, i, i, i-1, i-1)
	}
	var file bytes.Buffer
	if _, err := goavro.NewOCFWriter(goavro.OCFConfig{W: &file, Schema: `{"type":"record","name":"manifest_file","fields":[` + fields + `]}`}); err != nil {
		t.Fatal(err)
	}

	store := newFakeManifestStore()
	list := relTableLocation + "/metadata/list.avro"
	store.files[list] = file.Bytes()
	if _, _, err := newManifestRepair(store, relTableLocation).repairManifestList(context.Background(), list); err == nil || !strings.Contains(err.Error(), "unsupported default") {
		t.Errorf("repairManifestList: %v", err)
	}
	store.files[list] = manifestListNaming(t, relTableLocation+"/metadata/m.avro")
	store.files[relTableLocation+"/metadata/m.avro"] = file.Bytes()
	if _, _, err := newManifestRepair(store, relTableLocation).repairManifestList(context.Background(), list); err == nil || !strings.Contains(err.Error(), "m.avro: avro schema: unsupported default") {
		t.Errorf("repairManifestList with a manifest that expands: %v", err)
	}
}

// manifestListNaming is a manifest list as a writer without field IDs leaves it.
func manifestListNaming(t *testing.T, paths ...string) []byte {
	t.Helper()
	var file bytes.Buffer
	schema, err := avro.Parse(`{"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string"},{"name":"manifest_length","type":"long"}]}`)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := ocf.NewWriter(&file, schema)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range paths {
		if err := writer.Encode(map[string]any{"manifest_path": p, "manifest_length": int64(1)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return file.Bytes()
}

func namedManifests(t *testing.T, list []byte) map[string]int64 {
	t.Helper()
	reader, err := openManifestAvro(list)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	named := map[string]int64{}
	for {
		var record map[string]any
		if err := reader.Decode(&record); err == io.EOF {
			return named
		} else if err != nil {
			t.Fatal(err)
		}
		named[record["manifest_path"].(string)] = record["manifest_length"].(int64)
	}
}

func snapshotList(t *testing.T, update json.RawMessage) string {
	t.Helper()
	var named struct {
		Snapshot struct {
			ManifestList string `json:"manifest-list"`
		} `json:"snapshot"`
	}
	if err := json.Unmarshal(update, &named); err != nil {
		t.Fatal(err)
	}
	return named.Snapshot.ManifestList
}

// A commit repairs each file once, however often it is named, and keeps only
// what its snapshots refer to.
func TestRepairHandlesEachFileOnce(t *testing.T) {
	dir := relTableLocation + "/metadata/"
	relative := strings.TrimPrefix(dir, "s3://iceberg-tables/")
	store := newFakeManifestStore()
	manifest := loadFixture(t, "clickhouse_rel", relManifestName)
	for _, name := range []string{"m1.avro", "m2.avro", "m3.avro"} {
		store.files[dir+name] = manifest
	}
	var often []string
	for range 1000 {
		often = append(often, dir+"m1.avro", relative+"m1.avro", "/"+relative+"m1.avro")
	}
	store.files[dir+"a.avro"] = manifestListNaming(t, often...)
	store.files[dir+"b.avro"] = manifestListNaming(t, dir+"m3.avro", dir+"m2.avro", dir+"missing.avro")
	store.files[dir+"c.avro"] = manifestListNaming(t, dir+"m1.avro", dir+"m2.avro")
	store.files[dir+"d.avro"] = manifestListNaming(t, dir+"missing.avro")

	var updates []json.RawMessage
	for range 100 {
		for _, list := range []string{"a.avro", "b.avro", "c.avro", "d.avro"} {
			updates = append(updates, addSnapshotUpdateJSON(t, dir+list)...)
		}
	}
	repair := newManifestRepair(store, relTableLocation)
	repaired, changed := repair.repairAddSnapshotUpdates(context.Background(), updates)
	if !changed {
		t.Fatal("nothing was repaired")
	}
	slices.Sort(store.loads)
	// A list is read again once its manifests are repaired.
	want := []string{"a.avro", "a.avro", "b.avro", "c.avro", "c.avro", "d.avro", "m1.avro", "m2.avro", "m3.avro", "missing.avro"}
	for i := range want {
		want[i] = dir + want[i]
	}
	if !slices.Equal(store.loads, want) {
		t.Errorf("loaded %v, want %v", store.loads, want)
	}
	if store.saves != 5 {
		t.Errorf("saved %d files, want two lists and three manifests", store.saves)
	}

	repair.keep()
	repair.discard(context.Background())
	if len(store.saved) != 4 {
		t.Errorf("kept %d files, want two lists and their two manifests", len(store.saved))
	}
	for i, update := range repaired {
		list := snapshotList(t, update)
		if left := i%2 == 1; left {
			if list != snapshotList(t, updates[i]) {
				t.Errorf("update %d names %s, although its list could not be repaired", i, list)
			}
			continue
		}
		if store.saved[list] == nil {
			t.Fatalf("update %d names %s, which is not there", i, list)
		}
		for manifest, length := range namedManifests(t, store.saved[list]) {
			if data := store.saved[manifest]; data == nil || int64(len(data)) != length {
				t.Errorf("%s names %s of %d bytes, which has %d", list, manifest, length, len(data))
			}
		}
	}
}

func TestRepairWritesWithinALimitAndCleansUp(t *testing.T) {
	dir := relTableLocation + "/metadata/"
	manifest := loadFixture(t, "clickhouse_rel", relManifestName)
	for name, arm := range map[string]func(*fakeManifestStore, *manifestRepair){
		"over the limit": func(_ *fakeManifestStore, repair *manifestRepair) {
			repair.written = maxRepairedSize - 2*len(manifest)
		},
		"failed save": func(store *fakeManifestStore, _ *manifestRepair) {
			store.onSave = func(location string) error {
				if strings.HasSuffix(location, "-m3.avro") {
					return errors.New("no answer")
				}
				return nil
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeManifestStore()
			var names []string
			for _, name := range []string{"m1.avro", "m2.avro", "m3.avro", "m4.avro"} {
				store.files[dir+name] = manifest
				names = append(names, dir+name)
			}
			store.files[dir+"list.avro"] = manifestListNaming(t, names...)
			repair := newManifestRepair(store, relTableLocation)
			arm(store, repair)
			if _, changed := repair.repairAddSnapshotUpdates(context.Background(), addSnapshotUpdateJSON(t, dir+"list.avro")); changed {
				t.Error("the list was repaired")
			}
			if store.saves == 0 || store.saves > 3 || repair.written > maxRepairedSize {
				t.Errorf("saved %d files, %d bytes", store.saves, repair.written)
			}
			repair.keep()
			repair.discard(context.Background())
			if len(store.saved) != 0 {
				t.Errorf("%d files are left", len(store.saved))
			}
		})
	}
}

// The repaired files of a commit go when the catalog refused it, and stay when
// it may have recorded it.
func TestFailedCommitRemovesRepairedFiles(t *testing.T) {
	gone := func() error { return status.Error(codes.NotFound, "not found") }
	conflict := func() error { return status.Error(codes.FailedPrecondition, "changed") }
	dir := conflictLocation + "/metadata/"
	for name, tc := range map[string]struct {
		arm  func(e *conflictEnv)
		left int
	}{
		"recorded": {func(*conflictEnv) {}, 2},
		"refused":  {func(e *conflictEnv) { e.hooks.updateErr = onRecord(conflictTable, gone) }, 0},
		"conflict": {func(e *conflictEnv) { e.hooks.updateErr = onRecord(conflictTable, conflict) }, 0},
		"conflict, then recorded": {func(e *conflictEnv) {
			e.hooks.updateErr = onRecord(conflictTable, func() error {
				e.hooks.updateErr = nil
				return conflict()
			})
		}, 2},
		"no answer":                       {func(e *conflictEnv) { e.loseRecord(conflictTable) }, 2},
		"stored, but answered as refused": {func(e *conflictEnv) { e.hooks.updateReply = onRecord(conflictTable, gone) }, 2},
	} {
		t.Run(name, func(t *testing.T) {
			e := newConflictEnv(t)
			e.createdTable()
			for name, content := range map[string][]byte{
				"m.avro":    loadFixture(t, "clickhouse_abs", absManifestName),
				"list.avro": manifestListNaming(t, dir+"m.avro", dir+"m.avro"),
			} {
				if err := e.server.saveMetadataFile(t.Context(), conflictBucket, path.Join(conflictNamespace, conflictTable), name, content, true); err != nil {
					t.Fatal(err)
				}
			}
			tc.arm(e)
			// The snapshot has to be newer than the table.
			update := strings.Replace(string(addSnapshotUpdateJSON(t, dir+"list.avro")[0]), "1754625869000", "4070908800000", 1)
			w := e.post("namespaces/"+conflictNamespace+"/tables/"+conflictTable, `{"updates":[`+update+`]}`)
			if (w.Code == http.StatusOK) != strings.HasSuffix(name, "recorded") {
				t.Errorf("status = %d: %s", w.Code, w.Body.String())
			}
			var left []string
			if err := filer_pb.SeaweedList(t.Context(), e.filer.Client, e.metadataDir(), repairedManifestPrefix, func(entry *filer_pb.Entry, _ bool) error {
				left = append(left, entry.Name)
				return nil
			}, "", false, 0); err != nil {
				t.Fatal(err)
			}
			if len(left) != tc.left {
				t.Errorf("%d repaired files are left, want %d: %v", len(left), tc.left, left)
			}
		})
	}
}

// sharedManifestStore is a store for several commits at once. It records how
// many files they use at the same time.
type sharedManifestStore struct {
	*fakeManifestStore
	mu     sync.Mutex
	inUse  int
	maxUse int
	onLoad func()
	// endless counts the calls that could keep a slot for good.
	endless int
}

func (c *sharedManifestStore) checkDeadline(ctx context.Context) {
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > maxFileRepairTime {
		c.endless++
	}
}

func (c *sharedManifestStore) loadFile(ctx context.Context, location string) ([]byte, map[string][]byte, error) {
	c.mu.Lock()
	c.checkDeadline(ctx)
	c.inUse++
	c.maxUse = max(c.maxUse, c.inUse)
	c.mu.Unlock()
	if c.onLoad != nil {
		c.onLoad()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inUse--
	return c.fakeManifestStore.loadFile(ctx, location)
}

func (c *sharedManifestStore) saveFile(ctx context.Context, location string, data []byte, access map[string][]byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.checkDeadline(ctx)
	return c.fakeManifestStore.saveFile(ctx, location, data, access)
}

func TestRepairsShareSlots(t *testing.T) {
	store := &sharedManifestStore{fakeManifestStore: newFakeManifestStore(), onLoad: func() { time.Sleep(5 * time.Millisecond) }}
	list := relTableLocation + "/metadata/" + relListName
	store.files[list] = loadFixture(t, "clickhouse_rel", relListName)
	store.files[relTableLocation+"/metadata/"+relManifestName] = loadFixture(t, "clickhouse_rel", relManifestName)

	var wg sync.WaitGroup
	for range 3 * maxConcurrentRepairs {
		wg.Go(func() {
			if _, changed, err := newManifestRepair(store, relTableLocation).repairManifestList(context.Background(), list); err != nil || !changed {
				t.Errorf("repairManifestList: changed=%v err=%v", changed, err)
			}
		})
	}
	wg.Wait()
	if store.maxUse > maxConcurrentRepairs {
		t.Errorf("%d files were repaired at once", store.maxUse)
	}
	if store.endless > 0 {
		t.Errorf("%d reads and writes have no deadline", store.endless)
	}
	if !manifestRepairSlots.TryAcquire(maxConcurrentRepairs) {
		t.Fatal("a repair kept its slot")
	}
	manifestRepairSlots.Release(maxConcurrentRepairs)
}

func TestRepairWaitingForASlotEndsWithTheRequest(t *testing.T) {
	if err := manifestRepairSlots.Acquire(context.Background(), maxConcurrentRepairs); err != nil {
		t.Fatal(err)
	}
	defer manifestRepairSlots.Release(maxConcurrentRepairs)
	store := newFakeManifestStore()
	list := relTableLocation + "/metadata/" + relListName
	store.files[list] = loadFixture(t, "clickhouse_rel", relListName)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, _, err := newManifestRepair(store, relTableLocation).repairManifestList(ctx, list); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("repairManifestList: %v", err)
	}
	if len(store.loads) != 0 {
		t.Errorf("loaded %v without a slot", store.loads)
	}
}

func TestRepairStopsWhenTheListIsReplaced(t *testing.T) {
	dir := relTableLocation + "/metadata/"
	for name, manifest := range map[string]string{
		"by one with another manifest":      dir + "other.avro",
		"by one with some of its manifests": dir + "m.avro",
	} {
		t.Run(name, func(t *testing.T) {
			store := &sharedManifestStore{fakeManifestStore: newFakeManifestStore()}
			store.files[dir+"m.avro"] = loadFixture(t, "clickhouse_rel", relManifestName)
			store.files[dir+"m2.avro"] = store.files[dir+"m.avro"]
			store.files[dir+"list.avro"] = manifestListNaming(t, dir+"m.avro", dir+"m2.avro")
			replacement := manifestListNaming(t, manifest)
			store.onLoad = func() {
				if len(store.loads) == 1 {
					store.files[dir+"list.avro"] = replacement
				}
			}
			repair := newManifestRepair(store, relTableLocation)
			if location, changed, err := repair.repairManifestList(context.Background(), dir+"list.avro"); err == nil || changed || location != dir+"list.avro" {
				t.Errorf("repairManifestList = %s, %v, %v", location, changed, err)
			}
			repair.keep()
			repair.discard(context.Background())
			if len(store.saved) != 0 {
				t.Errorf("%d files are left", len(store.saved))
			}
		})
	}
}

func TestRepairLimitsTheManifestsOfACommit(t *testing.T) {
	dir := relTableLocation + "/metadata/"
	store := newFakeManifestStore()
	store.files[dir+"m.avro"] = loadFixture(t, "clickhouse_rel", relManifestName)
	store.files[dir+"small.avro"] = manifestListNaming(t, dir+"m.avro")
	names := make([]string, maxListedManifestBytes/listedManifestCost)
	for i := range names {
		names[i] = fmt.Sprintf("%s%d.avro", dir, i)
	}
	store.files[dir+"large.avro"] = manifestListNaming(t, names...)

	repair := newManifestRepair(store, relTableLocation)
	if _, changed, err := repair.repairManifestList(context.Background(), dir+"small.avro"); err != nil || !changed {
		t.Fatalf("repairManifestList: changed=%v err=%v", changed, err)
	}
	if _, _, err := repair.repairManifestList(context.Background(), dir+"large.avro"); err == nil || !strings.Contains(err.Error(), "too many manifests") {
		t.Errorf("repairManifestList: %v", err)
	}
	if want := []string{dir + "small.avro", dir + "m.avro", dir + "small.avro", dir + "large.avro"}; !slices.Equal(store.loads, want) {
		t.Errorf("loaded %v, want %v", store.loads, want)
	}
}

// oneVolume locates every volume on one server.
type oneVolume struct {
	filer_pb.SeaweedFilerClient
	url string
}

func (o oneVolume) LookupVolume(_ context.Context, in *filer_pb.LookupVolumeRequest, _ ...grpc.CallOption) (*filer_pb.LookupVolumeResponse, error) {
	locations := map[string]*filer_pb.Locations{}
	for _, id := range in.VolumeIds {
		locations[id] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: o.url}}}
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: locations}, nil
}

func TestReadFromAHangingVolumeServerEnds(t *testing.T) {
	finished := make(chan struct{})
	hanging := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1000")
		w.Write(make([]byte, 10))
		w.(http.Flusher).Flush()
		<-finished
	}))
	defer hanging.Close()
	defer close(finished)
	files := newMemFiler()
	files.SeaweedFilerClient = oneVolume{url: strings.TrimPrefix(hanging.URL, "http://")}
	server := &Server{filerClient: files}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := server.readMetadataEntry(ctx, &filer_pb.Entry{Name: "m.avro", Attributes: &filer_pb.FuseAttributes{FileSize: 1000}, Chunks: []*filer_pb.FileChunk{{FileId: "1,0100000000", Size: 1000, ModifiedTsNs: 1}}})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("readMetadataEntry: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the read goes on after its context has ended")
	}
}

// hangingKMS answers nothing until the context of a call or the test ends.
type hangingKMS struct {
	kms.KMSProvider
	finished <-chan struct{}
}

func (h hangingKMS) wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-h.finished:
		return errors.New("the test has ended")
	}
}

func (h hangingKMS) GenerateDataKey(ctx context.Context, _ *kms.GenerateDataKeyRequest) (*kms.GenerateDataKeyResponse, error) {
	return nil, h.wait(ctx)
}

func (h hangingKMS) Decrypt(ctx context.Context, _ *kms.DecryptRequest) (*kms.DecryptResponse, error) {
	return nil, h.wait(ctx)
}

// encryptingFiler is a filer whose gateway encrypts table files with the KMS.
type encryptingFiler struct{ *memFiler }

func (encryptingFiler) EncryptTableFile(ctx context.Context, _, _ string, content []byte) ([]byte, func(*filer_pb.Entry) error, error) {
	_, _, err := s3_sse.CreateSSEKMSEncryptedReaderWithBucketKey(ctx, bytes.NewReader(content), "key", nil, false)
	return nil, nil, err
}

func TestManifestOnAHangingKMSEndsWithItsContext(t *testing.T) {
	finished := make(chan struct{})
	previous := kms.GetGlobalKMS()
	kms.SetGlobalKMSProvider(hangingKMS{finished: finished})
	defer kms.SetGlobalKMSProvider(previous)
	defer close(finished)
	key, err := s3_sse.SerializeSSEKMSMetadata(&s3_sse.SSEKMSKey{KeyID: "key", EncryptedDataKey: []byte("wrapped"), IV: make([]byte, s3_constants.AESBlockSize)})
	if err != nil {
		t.Fatal(err)
	}
	files := encryptingFiler{newMemFiler()}
	files.seed(metadataDirPath("lake", "ns/t")+"/m.avro", &filer_pb.Entry{Name: "m.avro", Content: []byte("sealed"), Extended: map[string][]byte{s3_constants.SeaweedFSSSEKMSKey: key}})
	store := &serverManifestStore{
		server:        &Server{filerClient: files},
		tableLocation: "s3://lake/ns/t",
		mayRead:       func(string, string, map[string][]byte) bool { return true },
	}
	for name, call := range map[string]func(ctx context.Context) error{
		"load": func(ctx context.Context) error {
			_, _, err := store.loadFile(ctx, "s3://lake/ns/t/metadata/m.avro")
			return err
		},
		"save": func(ctx context.Context) error {
			return store.saveFile(ctx, "s3://lake/ns/t/metadata/n.avro", []byte("x"), nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- call(ctx) }()
			select {
			case err := <-done:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("%s: %v", name, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the KMS call goes on after its context has ended")
			}
		})
	}
}
