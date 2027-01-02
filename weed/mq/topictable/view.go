package topictable

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/repl_util"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	// ViewRefresh is how long a cached view of a table answers before the
	// table's metadata location is checked again.
	ViewRefresh = 5 * time.Second
	// maxCachedFiles bounds the data files the views of all topics hold.
	maxCachedFiles = 1 << 18
	// maxCachedTopics bounds the topics views are kept for, empty ones included.
	maxCachedTopics = 1 << 10
)

// Catalog loads a table: the location of its current metadata and the
// metadata itself. The in-process Iceberg catalog is one.
type Catalog interface {
	LoadTable(ctx context.Context, bucketName string, namespace []string, tableName, identityName string) (string, table.Metadata, error)
}

// DataFile is one of a table's data files: a contiguous offset range of one
// partition, located by the manifest's column bounds.
type DataFile struct {
	// Path is where the file is in the filer.
	Path                 string
	MinOffset, MaxOffset int64
	MinTsNs, MaxTsNs     int64
	Rows                 int64
}

// View is what one snapshot of a topic's table holds of each partition.
type View struct {
	MetadataLocation string
	meta             table.Metadata
	schema           *iceberg.Schema
	marks            map[string]int64
	files            map[string][]DataFile
	manifests        map[string][]partitionFile
	filers           filer_pb.FilerClient
	seen             Sightings
}

// partitionFile is a data file and the partition it holds.
type partitionFile struct {
	partition string
	file      DataFile
}

// emptyView is the view of a table that holds nothing.
func emptyView(filers filer_pb.FilerClient) *View {
	return &View{marks: map[string]int64{}, files: map[string][]DataFile{}, filers: filers}
}

// Mark is the partition's table high-water mark: every offset below it is
// read from the table, never from the partition's own files.
func (v *View) Mark(partition string) int64 {
	return v.marks[partition]
}

// Files are the partition's data files by first offset.
func (v *View) Files(partition string) []DataFile {
	return v.files[partition]
}

// LogStart is the partition's first offset: the lowest one the table holds,
// or, when it holds none, the first of the partition's own files at or above
// the mark, logFloor being the lowest offset those files record.
func (v *View) LogStart(partition string, logFloor int64) int64 {
	if files := v.files[partition]; len(files) > 0 {
		lowest := int64(math.MaxInt64)
		for _, f := range files {
			lowest = min(lowest, f.MinOffset)
		}
		return lowest
	}
	return max(logFloor, v.marks[partition])
}

func (v *View) fileCount() (n int) {
	for _, files := range v.files {
		n += len(files)
	}
	return n
}

// Tables caches the views of topics' tables, each checked again once it is
// ViewRefresh old and rebuilt only when the table's metadata location moved.
type Tables struct {
	catalog Catalog
	filers  filer_pb.FilerClient

	mu    sync.Mutex
	views map[string]*cachedView
}

// cachedView is changed holding both loading and Tables.mu, so View reads it
// under loading and evict under Tables.mu.
type cachedView struct {
	// holds one token while a caller has the entry, so a waiter can give up
	loading   chan struct{}
	table     *mq_pb.TopicTable
	view      *View
	checkedAt time.Time
	usedAt    time.Time
	// callers of View holding the entry, under Tables.mu: one in use is never
	// removed, and one left empty or marked to drop goes with its last caller
	users int
	drop  bool
}

// NewTables reads tables through catalog, and their files through filers.
func NewTables(catalog Catalog, filers filer_pb.FilerClient) *Tables {
	return &Tables{catalog: catalog, filers: filers, views: map[string]*cachedView{}}
}

// View is the view of tt, the table of topic t, checked against the
// catalog no longer than maxAge ago: ViewRefresh for a read, zero for a
// delete, which must not act on a mark a rollback has since lowered.
func (c *Tables) View(ctx context.Context, t topic.Topic, tt *mq_pb.TopicTable, maxAge time.Duration) (*View, error) {
	key := t.String()
	c.mu.Lock()
	entry := c.views[key]
	if entry == nil {
		entry = &cachedView{loading: make(chan struct{}, 1)}
		c.views[key] = entry
	}
	entry.usedAt = time.Now()
	entry.users++
	c.mu.Unlock()
	defer c.release(key, entry)

	select {
	case entry.loading <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-entry.loading }()
	if entry.view != nil && sameTable(entry.table, tt) && time.Since(entry.checkedAt) < maxAge {
		return entry.view, nil
	}
	previous := entry.view
	if !sameTable(entry.table, tt) {
		previous = nil
	}
	checkedAt := time.Now()
	view, err := c.load(ctx, t, tt, previous)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry.table, entry.view, entry.checkedAt = tt, view, checkedAt
	// a view larger than the whole cache is shared by its callers, not kept
	entry.drop = view.fileCount() > maxCachedFiles
	c.evictLocked()
	return view, nil
}

// release lets go of entry for one caller of View; the last one removes it
// if no load filled it or it is marked to drop, and evicts again what callers
// held past the bounds.
func (c *Tables) release(key string, entry *cachedView) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry.users--; entry.users > 0 {
		return
	}
	if (entry.view == nil || entry.drop) && c.views[key] == entry {
		delete(c.views, key)
	}
	c.evictLocked()
}

// sameTable is SameTable for tables that recorded the same UUID too.
func sameTable(a, b *mq_pb.TopicTable) bool {
	return SameTable(a, b) && a.GetTableUuid() == b.GetTableUuid()
}

// evictLocked drops the least recently used views no caller holds while all
// of them hold more than maxCachedFiles data files or more than
// maxCachedTopics are kept; one marked to drop counts no files, as it goes
// with its last caller. c.mu is held.
func (c *Tables) evictLocked() {
	total := 0
	for _, entry := range c.views {
		if !entry.drop {
			total += entry.fileCount()
		}
	}
	for total > maxCachedFiles || len(c.views) > maxCachedTopics {
		oldest := ""
		for key, entry := range c.views {
			if entry.users == 0 && (oldest == "" || entry.usedAt.Before(c.views[oldest].usedAt)) {
				oldest = key
			}
		}
		if oldest == "" {
			return
		}
		if !c.views[oldest].drop {
			total -= c.views[oldest].fileCount()
		}
		delete(c.views, oldest)
	}
}

func (e *cachedView) fileCount() int {
	if e.view == nil {
		return 0
	}
	return e.view.fileCount()
}

func (c *Tables) load(ctx context.Context, t topic.Topic, tt *mq_pb.TopicTable, previous *View) (*View, error) {
	bucket, err := s3tables.ParseBucketNameFromARN(tt.TableBucketArn)
	if err != nil {
		return nil, fmt.Errorf("topic %s table: %w", t, err)
	}
	location, meta, err := c.catalog.LoadTable(ctx, bucket, []string{tt.Namespace}, tt.Name, "")
	loadedAt := time.Now()
	if err != nil {
		var absent bool
		if c.filers != nil {
			if lookupErr := c.filers.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (lookupErr error) {
				absent, lookupErr = Absent(ctx, client, err, bucket, tt.Namespace, tt.Name)
				return lookupErr
			}); lookupErr != nil {
				return nil, fmt.Errorf("load table %s.%s of topic %s: %w", tt.Namespace, tt.Name, t, lookupErr)
			}
		}
		if !absent {
			return nil, fmt.Errorf("load table %s.%s of topic %s: %w", tt.Namespace, tt.Name, t, err)
		}
		glog.V(1).Infof("table %s.%s of topic %s is gone, its history with it", tt.Namespace, tt.Name, t)
		return emptyView(c.filers), nil
	}
	if tableUUID := meta.TableUUID().String(); tt.TableUuid != "" && tableUUID != tt.TableUuid {
		glog.V(1).Infof("table %s.%s is now table %s, not topic %s's %s", tt.Namespace, tt.Name, tableUUID, t, tt.TableUuid)
		return emptyView(c.filers), nil
	}
	if previous != nil && previous.MetadataLocation == location && sameSnapshot(previous.meta, meta) {
		return previous, nil
	}
	view, err := loadView(ctx, c.filers, location, meta, previous)
	if err != nil {
		return nil, err
	}
	var seen Sightings
	if previous != nil {
		seen = previous.seen
	}
	view.seen = seen.Sight(meta, loadedAt)
	return view, nil
}

// sameSnapshot reports whether a and b are one table state: a commit that
// rewrote the metadata in place keeps its location, not its update time.
func sameSnapshot(a, b table.Metadata) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.LastUpdatedMillis() != b.LastUpdatedMillis() {
		return false
	}
	sa, sb := a.CurrentSnapshot(), b.CurrentSnapshot()
	return (sa == nil) == (sb == nil) && (sa == nil || sa.SnapshotID == sb.SnapshotID)
}

// Absent reports whether err, from loading table bucket.namespace.name, means
// no such table exists. A policy denying the read answers NoSuchTable too, so
// the table's record is looked up past it.
func Absent(ctx context.Context, client filer_pb.SeaweedFilerClient, err error, bucket, namespace, name string) (bool, error) {
	var tableErr *s3tables.S3TablesError
	if !errors.As(err, &tableErr) {
		return false, nil
	}
	switch tableErr.Type {
	case s3tables.ErrCodeNoSuchTable, s3tables.ErrCodeNoSuchNamespace, s3tables.ErrCodeNoSuchBucket:
	default:
		return false, nil
	}
	registered, lookupErr := s3tables.TableRegistered(ctx, client, bucket, namespace, name)
	if lookupErr != nil {
		return false, lookupErr
	}
	return !registered, nil
}

// loadView reads the data files of meta's current snapshot from its
// manifests, reusing those previous already read: a manifest never changes.
func loadView(ctx context.Context, filers filer_pb.FilerClient, location string, meta table.Metadata, previous *View) (*View, error) {
	marks, err := CommittedOffsets(meta)
	if err != nil {
		return nil, err
	}
	tableDir, err := filerPath(meta.Location(), "")
	if err != nil {
		return nil, err
	}
	v := &View{
		MetadataLocation: location,
		meta:             meta,
		schema:           meta.CurrentSchema(),
		marks:            marks,
		files:            map[string][]DataFile{},
		manifests:        map[string][]partitionFile{},
		filers:           filers,
	}
	snapshot := meta.CurrentSnapshot()
	if snapshot == nil || snapshot.ManifestList == "" {
		return v, nil
	}
	listPath, err := filerPath(snapshot.ManifestList, tableDir)
	if err != nil {
		return nil, err
	}
	list, err := readFile(ctx, filers, listPath)
	if err != nil {
		return nil, fmt.Errorf("read manifest list %s: %w", snapshot.ManifestList, err)
	}
	manifests, err := s3tables.ReadManifestList(list)
	if err != nil {
		return nil, fmt.Errorf("parse manifest list %s: %w", snapshot.ManifestList, err)
	}
	specs := map[int]iceberg.PartitionSpec{}
	for _, spec := range meta.PartitionSpecs() {
		specs[spec.ID()] = spec
	}
	offsetField, ok := v.schema.FindFieldByName(OffsetColumn)
	if !ok {
		return nil, fmt.Errorf("table at %s has no %s column", meta.Location(), OffsetColumn)
	}
	tsField, ok := v.schema.FindFieldByName(TsNsColumn)
	if !ok {
		return nil, fmt.Errorf("table at %s has no %s column", meta.Location(), TsNsColumn)
	}
	for _, mf := range manifests {
		if mf.ManifestContent() != iceberg.ManifestContentData {
			// row-level deletes leave offset gaps a reader cannot tell from lost data
			return nil, fmt.Errorf("table at %s has delete files", meta.Location())
		}
		files, cached := previous.manifestFiles(mf.FilePath())
		if !cached {
			if files, err = readManifestFiles(ctx, filers, tableDir, mf, specs, v.schema, offsetField.ID, tsField.ID); err != nil {
				return nil, err
			}
		}
		v.manifests[mf.FilePath()] = files
		for _, f := range files {
			v.files[f.partition] = append(v.files[f.partition], f.file)
		}
	}
	for _, files := range v.files {
		slices.SortFunc(files, func(a, b DataFile) int { return cmp.Compare(a.MinOffset, b.MinOffset) })
	}
	return v, nil
}

func (v *View) manifestFiles(manifestPath string) ([]partitionFile, bool) {
	if v == nil {
		return nil, false
	}
	files, ok := v.manifests[manifestPath]
	return files, ok
}

func readManifestFiles(ctx context.Context, filers filer_pb.FilerClient, tableDir string, mf iceberg.ManifestFile, specs map[int]iceberg.PartitionSpec, schema *iceberg.Schema, offsetID, tsID int) ([]partitionFile, error) {
	manifestPath, err := filerPath(mf.FilePath(), tableDir)
	if err != nil {
		return nil, err
	}
	data, err := readFile(ctx, filers, manifestPath)
	if err != nil {
		return nil, fmt.Errorf("read manifest %s: %w", mf.FilePath(), err)
	}
	entries, err := s3tables.ReadManifest(mf, data, true, specs, schema)
	if err != nil {
		return nil, fmt.Errorf("parse manifest %s: %w", mf.FilePath(), err)
	}
	spec, ok := specs[int(mf.PartitionSpecID())]
	if !ok {
		return nil, fmt.Errorf("manifest %s has unknown partition spec %d", mf.FilePath(), mf.PartitionSpecID())
	}
	partitionFieldID := -1
	for _, field := range spec.Fields() {
		if source, ok := schema.FindFieldByID(field.FirstSourceID()); ok && source.Name == PartitionColumn {
			if _, identity := field.Transform.(iceberg.IdentityTransform); identity {
				partitionFieldID = field.FieldID
			}
		}
	}
	if partitionFieldID < 0 {
		return nil, fmt.Errorf("manifest %s: partition spec %d is not identity(%s)", mf.FilePath(), spec.ID(), PartitionColumn)
	}
	files := make([]partitionFile, 0, len(entries))
	for _, entry := range entries {
		df := entry.DataFile()
		if df.ContentType() != iceberg.EntryContentData {
			return nil, fmt.Errorf("manifest %s holds delete file %s", mf.FilePath(), df.FilePath())
		}
		partition, ok := df.Partition()[partitionFieldID].(string)
		if !ok {
			return nil, fmt.Errorf("data file %s has no %s value", df.FilePath(), PartitionColumn)
		}
		filePath, err := filerPath(df.FilePath(), tableDir)
		if err != nil {
			return nil, err
		}
		f := DataFile{Path: filePath, Rows: df.Count(), MinOffset: 0, MaxOffset: math.MaxInt64, MinTsNs: math.MinInt64, MaxTsNs: math.MaxInt64}
		// without bounds the file is read whole and its rows sorted out one by one
		lower, upper := df.LowerBoundValues(), df.UpperBoundValues()
		if lo, ok := longBound(lower[offsetID]); ok {
			f.MinOffset = lo
		}
		if hi, ok := longBound(upper[offsetID]); ok {
			f.MaxOffset = hi
		}
		if lo, ok := longBound(lower[tsID]); ok {
			f.MinTsNs = lo
		}
		if hi, ok := longBound(upper[tsID]); ok {
			f.MaxTsNs = hi
		}
		files = append(files, partitionFile{partition: partition, file: f})
	}
	return files, nil
}

// longBound decodes a long column bound, little-endian as Iceberg stores it.
func longBound(b []byte) (int64, bool) {
	if len(b) != 8 {
		return 0, false
	}
	return int64(binary.LittleEndian.Uint64(b)), true
}

// filerPath is where location, an Iceberg file location, is in the filer. A
// relative location is under tableDir, and once tableDir is known every file
// must be under it, so a manifest cannot point a topic's readers elsewhere.
func filerPath(location, tableDir string) (string, error) {
	p := location
	if i := strings.Index(p, "://"); i >= 0 {
		p = path.Join(s3tables.TablesPath, p[i+3:])
	} else if !strings.HasPrefix(p, "/") {
		if tableDir == "" {
			return "", fmt.Errorf("table location %q is relative", location)
		}
		p = path.Join(tableDir, p)
	}
	p = path.Clean(p)
	root := s3tables.TablesPath
	if tableDir != "" {
		root = tableDir
	}
	if !strings.HasPrefix(p, root+"/") {
		return "", fmt.Errorf("file %q is outside %s", location, root)
	}
	return p, nil
}

func lookupFile(ctx context.Context, filers filer_pb.FilerClient, filePath string) (entry *filer_pb.Entry, err error) {
	dir, name := util.FullPath(filePath).DirAndName()
	err = filers.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if err != nil {
			return err
		}
		entry = resp.Entry
		return nil
	})
	return entry, err
}

func readFile(ctx context.Context, filers filer_pb.FilerClient, filePath string) ([]byte, error) {
	entry, err := lookupFile(ctx, filers, filePath)
	if err != nil {
		return nil, err
	}
	content := entry.Content
	if len(content) == 0 {
		reader := filer.NewChunkStreamReaderFromLookup(ctx, filer.LookupFn(filers), entry.GetChunks())
		defer reader.Close()
		if content, err = io.ReadAll(reader); err != nil {
			return nil, err
		}
	}
	return repl_util.DecryptContent(ctx, filers, content, entry)
}
