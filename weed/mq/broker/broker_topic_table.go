package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	icebergcatalog "github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// topicTableFilers hands the table catalog the broker's filers in order, the
// current one first, so a filer with its own store is asked only once the ones
// before it failed. A refusal the catalog gave is returned as is, since every
// other filer would answer the same; an internal error is the filer failing,
// and the call goes on to the next one.
type topicTableFilers struct {
	filers            func() []pb.ServerAddress
	getGrpcDialOption func() grpc.DialOption
}

func (b *MessageQueueBroker) newTopicTableFilers() topicTableFilers {
	return topicTableFilers{filers: b.discoveredFilers, getGrpcDialOption: b.GetGrpcDialOption}
}

// discoveredFilers is every filer the broker knows, the current one first.
func (b *MessageQueueBroker) discoveredFilers() []pb.ServerAddress {
	b.filersLock.RLock()
	defer b.filersLock.RUnlock()
	var others []pb.ServerAddress
	for filer := range b.filers {
		if filer != b.currentFiler {
			others = append(others, filer)
		}
	}
	slices.Sort(others)
	if b.currentFiler == "" {
		return others
	}
	return append([]pb.ServerAddress{b.currentFiler}, others...)
}

// AdjustedUrl and GetDataCenter make topicTableFilers a filer_pb.FilerClient,
// which the catalog needs to look up the chunks of metadata it reads.
func (f topicTableFilers) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (f topicTableFilers) GetDataCenter() string                          { return "" }

func (f topicTableFilers) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	err := errors.New("no filer available")
	for _, filer := range f.filers() {
		var answer error
		if err = pb.WithGrpcFilerClient(streamingMode, 0, filer, f.getGrpcDialOption(), security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
			answer = fn(client)
			var tableErr *s3tables.S3TablesError
			if errors.As(answer, &tableErr) && tableErr.Type != s3tables.ErrCodeInternalError {
				return nil
			}
			return answer
		}); err == nil {
			return answer
		}
		glog.V(1).Infof("table catalog on filer %s: %v", filer, err)
	}
	return err
}

// requestedTopicTable is the table a configure leaves the topic with: an unset
// request keeps stored, an empty table bucket ARN detaches it. A request naming
// the stored table keeps its recorded UUID; another name starts without one,
// whatever the request carries, until ensureTopicTable records it.
func requestedTopicTable(requested, stored *mq_pb.TopicTable) *mq_pb.TopicTable {
	if requested == nil {
		return stored
	}
	if requested.TableBucketArn == "" {
		return nil
	}
	if topictable.SameTable(requested, stored) {
		return stored
	}
	return &mq_pb.TopicTable{TableBucketArn: requested.TableBucketArn, Namespace: requested.Namespace, Name: requested.Name}
}

// withTableUUID is tt recording tableUUID as the table it names.
func withTableUUID(tt *mq_pb.TopicTable, tableUUID string) *mq_pb.TopicTable {
	if tt.TableUuid == tableUUID {
		return tt
	}
	recorded := proto.Clone(tt).(*mq_pb.TopicTable)
	recorded.TableUuid = tableUUID
	return recorded
}

// ensureTopicTable makes tt the table of topic t with record type recordType:
// it creates the table with the topic's layout if it is missing, and accepts
// an existing one only if it names t as its topic and can hold t's rows. The
// broker creates it as the cluster, with no caller identity, so the table is
// owned by its namespace's owner like any other table there. It returns the
// table's UUID, for topic.conf to record which table at the name is the topic's,
// and the left mark the table carries, which takeTopicTableMark removes once
// topic.conf names the table.
func (b *MessageQueueBroker) ensureTopicTable(ctx context.Context, t topic.Topic, tt *mq_pb.TopicTable, recordType *schema_pb.RecordType) (uuid, mark string, err error) {
	bucket, err := s3tables.ParseBucketNameFromARN(tt.TableBucketArn)
	if err != nil {
		return "", "", status.Errorf(codes.InvalidArgument, "topic table: %v", err)
	}
	if tt.Namespace == "" || tt.Name == "" {
		return "", "", status.Errorf(codes.InvalidArgument, "topic table needs a namespace and a name")
	}
	schema, err := topictable.Schema(recordType)
	if err != nil {
		return "", "", status.Errorf(codes.InvalidArgument, "topic %s record type has no table layout: %v", t, err)
	}
	if b.topicTables == nil {
		return "", "", status.Errorf(codes.Unavailable, "no table catalog")
	}
	namespace := []string{tt.Namespace}
	_, metadata, err := b.topicTables.LoadTable(ctx, bucket, namespace, tt.Name, "")
	if isNoSuchTable(err) {
		var spec iceberg.PartitionSpec
		var order table.SortOrder
		if spec, err = topictable.PartitionSpec(schema); err != nil {
			return "", "", err
		}
		if order, err = topictable.SortOrder(schema); err != nil {
			return "", "", err
		}
		_, metadata, err = b.topicTables.CreateTable(ctx, bucket, namespace, icebergcatalog.CreateTableRequest{
			Name:          tt.Name,
			Schema:        schema,
			PartitionSpec: &iceberg.UnboundPartitionSpec{PartitionSpec: spec},
			WriteOrder:    &table.UnboundSortOrder{SortOrder: order},
			Properties:    iceberg.Properties{topictable.TopicProperty: topictable.TopicPropertyValue(t)},
		}, "")
		if err != nil {
			return "", "", status.Errorf(codes.FailedPrecondition, "create table %s.%s in table bucket %s for topic %s: %v", tt.Namespace, tt.Name, bucket, t, err)
		}
		glog.V(0).Infof("created table %s.%s in table bucket %s for topic %s", tt.Namespace, tt.Name, bucket, t)
		return metadata.TableUUID().String(), "", nil
	}
	if err != nil {
		return "", "", status.Errorf(codes.FailedPrecondition, "load table %s.%s in table bucket %s: %v", tt.Namespace, tt.Name, bucket, err)
	}
	if owner := metadata.Properties()[topictable.TopicProperty]; owner != topictable.TopicPropertyValue(t) {
		return "", "", status.Errorf(codes.FailedPrecondition, "table %s.%s in table bucket %s is not topic %s's: its %s is %q", tt.Namespace, tt.Name, bucket, t, topictable.TopicProperty, owner)
	}
	// the table bucket's tree, never /topics, so retention there cannot reach the table
	if !strings.HasPrefix(metadata.Location()+"/", "s3://"+bucket+"/") {
		return "", "", status.Errorf(codes.FailedPrecondition, "table %s.%s is located at %s, outside table bucket %s", tt.Namespace, tt.Name, metadata.Location(), bucket)
	}
	if err := topictable.CheckSchema(metadata.CurrentSchema(), schema); err != nil {
		return "", "", status.Errorf(codes.FailedPrecondition, "table %s.%s cannot hold topic %s: %v", tt.Namespace, tt.Name, t, err)
	}
	// the mark is read from the record of the table just loaded, not one that replaced it at the name since
	loaded := metadata.TableUUID().String()
	if err := b.withTopicTableEntry(ctx, bucket, tt, func(entry *filer_pb.Entry) (bool, error) {
		if !s3tables.SameTableUUID(s3tables.RecordTableUUID(entry), loaded) {
			return false, errTopicTableMoved
		}
		mark = string(entry.Extended[s3tables.ExtendedKeyTopicDetached])
		return false, nil
	}); errors.Is(err, errTopicTableMoved) || errors.Is(err, filer_pb.ErrNotFound) {
		return "", "", status.Errorf(codes.Unavailable, "table %s.%s in table bucket %s changed while topic %s was taking it, try again", tt.Namespace, tt.Name, bucket, t)
	} else if err != nil {
		return "", "", status.Errorf(codes.Unavailable, "table %s.%s in table bucket %s: read its record for topic %s: %v", tt.Namespace, tt.Name, bucket, t, err)
	}
	return loaded, mark, nil
}

// takeTopicTableMark removes mark, the left mark ensureTopicTable found on
// tt, once topic.conf names tt, so the topic's copier may publish to it
// again. A mark written since is left. A failure leaves the table named and
// marked, and is returned as Unavailable: the same configure again, taking
// the table writer's lock, removes the mark.
func (b *MessageQueueBroker) takeTopicTableMark(ctx context.Context, t topic.Topic, tt *mq_pb.TopicTable, mark string) error {
	if mark == "" {
		return nil
	}
	// topic.conf is saved, so a caller giving up now must not leave the mark
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), topicConfTimeout)
	defer cancel()
	bucket, err := s3tables.ParseBucketNameFromARN(tt.TableBucketArn)
	if err == nil {
		err = b.unmarkTopicTable(ctx, bucket, tt, mark)
	}
	if err != nil {
		return status.Errorf(codes.Unavailable, "topic %s is saved on table %s.%s, but the table is still marked as left, so its copier refuses it; configure the topic with the table again: %v", t, tt.Namespace, tt.Name, err)
	}
	return nil
}

// topicTableMark is the left mark tt's record carries while it is still the
// table tt records, or "".
func (b *MessageQueueBroker) topicTableMark(ctx context.Context, tt *mq_pb.TopicTable) (mark string, err error) {
	bucket, err := s3tables.ParseBucketNameFromARN(tt.TableBucketArn)
	if err != nil {
		return "", err
	}
	err = b.withTopicTableEntry(ctx, bucket, tt, func(entry *filer_pb.Entry) (bool, error) {
		if tt.TableUuid == "" || s3tables.SameTableUUID(s3tables.RecordTableUUID(entry), tt.TableUuid) {
			mark = string(entry.Extended[s3tables.ExtendedKeyTopicDetached])
		}
		return false, nil
	})
	if errors.Is(err, filer_pb.ErrNotFound) {
		return "", nil
	}
	return mark, err
}

// topicTableLockWait bounds how long a configure waits for the table writer,
// which holds the lock through a copy and its commit.
var topicTableLockWait = 15 * time.Second

var topicTableLockTTL = 30 * time.Second

// lockTopicTable takes the lock the table writer of t holds through its
// commit, so a change of t's table saved under it cannot land between the
// writer's check of topic.conf and its commit, and the release check sees
// that commit. A writer holding it past topicTableLockWait is Unavailable,
// and a caller that gives up stops waiting at once.
func (b *MessageQueueBroker) lockTopicTable(ctx context.Context, t topic.Topic) (held func() bool, unlock func(), err error) {
	b.balancerRing.Lock()
	client := b.balancerRing.client
	b.balancerRing.Unlock()
	if client == nil {
		client = cluster.NewLockClient(b.grpcDialOption, b.GetFiler())
		client.TokenSource = security.FilerAdminToken
	}
	key := topictable.LockKey(t)
	release := func(lock *cluster.LiveLock) {
		if err := lock.Stop(); err != nil {
			glog.Warningf("release lock %s: %v", key, err)
		}
	}
	type grant struct {
		lock *cluster.LiveLock
		err  error
	}
	granted := make(chan grant, 1)
	go func() {
		lock, err := client.NewBlockingLongLivedLockWithin(key, string(b.option.BrokerAddress()), topicTableLockTTL, topicTableLockWait)
		granted <- grant{lock, err}
	}()
	select {
	case g := <-granted:
		if g.err != nil {
			return nil, nil, status.Errorf(codes.Unavailable, "topic %s table is being written, try again: lock %s: %v", t, key, g.err)
		}
		return g.lock.IsLocked, func() { release(g.lock) }, nil
	case <-ctx.Done():
		// the lock client cannot be interrupted, so a grant that still comes is let go
		go func() {
			if g := <-granted; g.err == nil {
				release(g.lock)
			}
		}()
		return nil, nil, status.FromContextError(ctx.Err()).Err()
	}
}

// errTopicTableChangedUnlocked is a configure that found t's table changed
// between its first read of topic.conf and the read it saves from, so it does
// not hold the writer's lock the change needs; a retry takes it.
func errTopicTableChangedUnlocked(t topic.Topic) error {
	return status.Errorf(codes.Unavailable, "topic %s table changed while configuring, try again", t)
}

// topicTableStillHeld is checked right before topic.conf is saved: a lock
// whose lease lapsed, renewals having failed, may already be the writer's.
func topicTableStillHeld(t topic.Topic, held func() bool) error {
	if held != nil && !held() {
		return status.Errorf(codes.Unavailable, "topic %s lost the table writer's lock %s before saving, try again", t, topictable.LockKey(t))
	}
	return nil
}

// topicTableChangeNeedsLock reports whether request may move t off the table
// topic.conf names, which only a configure under lockTopicTable may do. It
// reads topic.conf before topicConfLock is taken, so a configure waiting on
// a writer holds up no other topic; configureTopic rechecks under the lock.
// The read gets the bound lockTopicConf gives the calls under the lock.
func (b *MessageQueueBroker) topicTableChangeNeedsLock(ctx context.Context, t topic.Topic, request *mq_pb.ConfigureTopicRequest) bool {
	if request.Table == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, topicConfTimeout)
	defer cancel()
	stored, err := b.fca.ReadTopicConfFromFiler(ctx, t)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return false
	}
	if err != nil {
		return true
	}
	if stored.Table == nil {
		return false
	}
	if !topictable.SameTable(requestedTopicTable(request.Table, stored.Table), stored.Table) {
		return true
	}
	// naming its table again takes off a mark a take-back or a detach left on
	// it; a mark that cannot be read may be there, and is read again under the lock
	if b.topicTables == nil {
		return false
	}
	mark, err := b.topicTableMark(ctx, stored.Table)
	return err != nil || mark != ""
}

// releaseTopicTable lets topic t leave its table tt, for no table or another
// one, only while tt holds no snapshot: its history would be stranded with no
// topic to read or trim it. A table its owner has dropped holds nothing, and
// neither does another table created at the name since: only a UUID other
// than the one recorded proves that, a changed property does not. The empty
// table is left marked, as markTopicTableLeft does; mark is the value of a
// mark that may have been written, or "".
func (b *MessageQueueBroker) releaseTopicTable(ctx context.Context, t topic.Topic, tt *mq_pb.TopicTable) (mark string, err error) {
	bucket, err := s3tables.ParseBucketNameFromARN(tt.TableBucketArn)
	if err != nil {
		return "", status.Errorf(codes.FailedPrecondition, "topic %s table: %v", t, err)
	}
	if b.topicTables == nil {
		return "", status.Errorf(codes.Unavailable, "no table catalog")
	}
	// read before the snapshot check, so the mark lands only on the record that check saw
	var checked *filer_pb.Entry
	if err := b.withTopicTableEntry(ctx, bucket, tt, func(entry *filer_pb.Entry) (bool, error) {
		checked = entry
		return false, nil
	}); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return "", status.Errorf(codes.FailedPrecondition, "check table %s.%s in table bucket %s before leaving it: %v", tt.Namespace, tt.Name, bucket, err)
	}
	_, metadata, err := b.topicTables.LoadTable(ctx, bucket, []string{tt.Namespace}, tt.Name, "")
	var tableErr *s3tables.S3TablesError
	if errors.As(err, &tableErr) && (tableErr.Type == s3tables.ErrCodeNoSuchTable || tableErr.Type == s3tables.ErrCodeNoSuchNamespace || tableErr.Type == s3tables.ErrCodeNoSuchBucket) {
		// a policy denying GetTable also answers NoSuchTable, so absence is confirmed past it
		var registered bool
		if lookupErr := b.tableFilers.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
			registered, err = s3tables.TableRegistered(ctx, client, bucket, tt.Namespace, tt.Name)
			return err
		}); lookupErr != nil {
			return "", status.Errorf(codes.FailedPrecondition, "check table %s.%s in table bucket %s before leaving it: %v", tt.Namespace, tt.Name, bucket, lookupErr)
		}
		if registered {
			return "", status.Errorf(codes.FailedPrecondition, "table %s.%s in table bucket %s exists but its policy keeps the broker from reading it, so topic %s cannot leave it", tt.Namespace, tt.Name, bucket, t)
		}
		return "", nil
	}
	if err != nil {
		return "", status.Errorf(codes.FailedPrecondition, "check table %s.%s in table bucket %s before leaving it: %v", tt.Namespace, tt.Name, bucket, err)
	}
	if loaded := metadata.TableUUID().String(); tt.TableUuid != "" && loaded != tt.TableUuid {
		glog.V(0).Infof("topic %s leaves table %s.%s in table bucket %s: it is now table %s, not %s", t, tt.Namespace, tt.Name, bucket, loaded, tt.TableUuid)
		return "", nil
	}
	if n := len(metadata.Snapshots()); n > 0 {
		return "", status.Errorf(codes.FailedPrecondition, "table %s.%s in table bucket %s holds topic %s's history in %d snapshots, so the topic cannot leave it", tt.Namespace, tt.Name, bucket, t, n)
	}
	mark = t.String() + " " + strconv.FormatUint(rand.Uint64(), 36)
	return mark, b.markTopicTableLeft(ctx, t, bucket, tt, checked, mark)
}

// markTopicTableLeft marks tt, the empty table topic t leaves, with mark in a
// write conditioned on its record being the one checked. A copier whose lease
// lapsed after its last look at topic.conf either published first, failing
// this write, or finds the mark, or has its own conditional write failed by it.
func (b *MessageQueueBroker) markTopicTableLeft(ctx context.Context, t topic.Topic, bucket string, tt *mq_pb.TopicTable, checked *filer_pb.Entry, mark string) error {
	err := b.withTopicTableEntry(ctx, bucket, tt, func(entry *filer_pb.Entry) (bool, error) {
		if checked == nil || !bytes.Equal(entry.Extended[s3tables.ExtendedKeyMetadata], checked.Extended[s3tables.ExtendedKeyMetadata]) {
			return false, errTopicTableMoved
		}
		entry.Extended[s3tables.ExtendedKeyTopicDetached] = []byte(mark)
		return true, nil
	})
	if errors.Is(err, errTopicTableMoved) || errors.Is(err, filer_pb.ErrNotFound) || errors.Is(err, s3tables.ErrConcurrentUpdate) {
		return status.Errorf(codes.Unavailable, "table %s.%s in table bucket %s changed while topic %s was leaving it, try again", tt.Namespace, tt.Name, bucket, t)
	}
	if err != nil {
		return status.Errorf(codes.Unavailable, "mark table %s.%s in table bucket %s left by topic %s: %v", tt.Namespace, tt.Name, bucket, t, err)
	}
	return nil
}

var errTopicTableMoved = errors.New("table changed since its check")

// unmarkTopicTable lets the copier of a topic naming tt publish to it again.
// Given only a mark, it removes that mark and no other.
func (b *MessageQueueBroker) unmarkTopicTable(ctx context.Context, bucket string, tt *mq_pb.TopicTable, only string) error {
	err := b.withTopicTableEntry(ctx, bucket, tt, func(entry *filer_pb.Entry) (bool, error) {
		mark, marked := entry.Extended[s3tables.ExtendedKeyTopicDetached]
		if !marked || (only != "" && string(mark) != only) {
			return false, nil
		}
		delete(entry.Extended, s3tables.ExtendedKeyTopicDetached)
		return true, nil
	})
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil
	}
	return err
}

// topicTableClaimWait bounds how long a failed configure waits, holding
// topicConfLock, for a rename or delete to end before it takes its mark off
// the table. The table is empty, so either is short.
var topicTableClaimWait = 2 * time.Second

const topicTableClaimPoll = 50 * time.Millisecond

// keepTopicTableIfNamed takes mark off tt, the table a configure that failed
// after releaseTopicTable was leaving, while topic.conf still names it. A
// mark written since, by a configure that left tt in turn or onto a table
// that replaced it, is not this one's to take.
func (b *MessageQueueBroker) keepTopicTableIfNamed(ctx context.Context, t topic.Topic, tt *mq_pb.TopicTable, mark string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), topicConfTimeout)
	defer cancel()
	conf, err := b.fca.ReadTopicConfFromFiler(ctx, t)
	if err != nil || !topictable.SameTable(conf.Table, tt) {
		return
	}
	bucket, err := s3tables.ParseBucketNameFromARN(tt.TableBucketArn)
	if err == nil {
		err = b.unmarkTopicTable(ctx, bucket, tt, mark)
		claimCtx, giveUp := context.WithTimeout(ctx, topicTableClaimWait)
		defer giveUp()
		for errors.Is(err, s3tables.ErrConcurrentUpdate) && claimCtx.Err() == nil {
			select {
			case <-claimCtx.Done():
			case <-time.After(topicTableClaimPoll):
				err = b.unmarkTopicTable(claimCtx, bucket, tt, mark)
			}
		}
	}
	if err != nil {
		glog.Warningf("topic %s stays on table %s.%s, still marked as left: %v", t, tt.Namespace, tt.Name, err)
	}
}

// withTopicTableEntry reads tt's catalog record and, when change reports
// one, writes it back through s3tables.MutateCatalogEntry, which runs change
// again on the record as it is then whenever the write finds it changed. A
// record a delete or rename has claimed is not written: that operation
// finishes, or lifts its claim, only while the record is as it claimed it.
func (b *MessageQueueBroker) withTopicTableEntry(ctx context.Context, bucket string, tt *mq_pb.TopicTable, change func(*filer_pb.Entry) (bool, error)) error {
	tablePath := s3tables.GetTablePath(bucket, tt.Namespace, tt.Name)
	return b.tableFilers.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		err := s3tables.MutateCatalogEntry(ctx, client, tablePath, nil, func(entry *filer_pb.Entry) error {
			changed, err := change(entry)
			if err == nil && !changed {
				return errTopicTableUnchanged
			}
			if claim, claimed := entry.Extended[s3tables.ExtendedKeyDeleting]; claimed && err == nil {
				return fmt.Errorf("%w: table is claimed by a %s", s3tables.ErrConcurrentUpdate, claim)
			}
			return err
		})
		if errors.Is(err, errTopicTableUnchanged) {
			return nil
		}
		return err
	})
}

var errTopicTableUnchanged = errors.New("table record needs no write")

func isNoSuchTable(err error) bool {
	var tableErr *s3tables.S3TablesError
	return errors.As(err, &tableErr) && tableErr.Type == s3tables.ErrCodeNoSuchTable
}
