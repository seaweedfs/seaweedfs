package offset

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"golang.org/x/sync/errgroup"
)

// ErrStaleGeneration refuses a save fenced by a generation that another
// writer has superseded.
var ErrStaleGeneration = errors.New("consumer group position is held by a newer generation")

// fencedSaveAttempts bounds the retries of a fenced save whose stored position
// changed between its read and its write.
const fencedSaveAttempts = 5

// ConsumerGroupPosition represents a consumer's position in a partition
// This can be either a timestamp or an offset
type ConsumerGroupPosition struct {
	Type        string `json:"type"`         // "offset" or "timestamp"
	Value       int64  `json:"value"`        // The actual offset or timestamp value
	OffsetType  string `json:"offset_type"`  // Optional: OffsetType enum name (e.g., "EXACT_OFFSET")
	CommittedAt int64  `json:"committed_at"` // Unix timestamp in milliseconds when committed
	Metadata    string `json:"metadata"`     // Optional: application-specific metadata
	// Generation, when set, fences the save: it is refused when the stored
	// position carries a newer generation, or the same one from another Writer.
	Generation int64  `json:"generation,omitempty"`
	Writer     string `json:"writer,omitempty"`
}

// supersedes reports whether a stored position fences out a save of p.
func (stored *ConsumerGroupPosition) supersedes(p *ConsumerGroupPosition) bool {
	return stored.Generation > p.Generation || (stored.Generation == p.Generation && stored.Writer != p.Writer)
}

// ConsumerGroupOffsetStorage handles consumer group offset persistence
// Each consumer group gets its own offset file in a dedicated consumers/ subfolder:
// Path: /topics/{namespace}/{topic}/{version}/{partition}/consumers/{consumer_group}.offset
type ConsumerGroupOffsetStorage interface {
	// SaveConsumerGroupOffset saves the committed offset for a consumer group
	SaveConsumerGroupOffset(t topic.Topic, p topic.Partition, consumerGroup string, offset int64) error

	// SaveConsumerGroupPosition saves the committed position (offset or timestamp) for a consumer group;
	// a position with a Generation is refused with ErrStaleGeneration when a newer one is stored
	SaveConsumerGroupPosition(ctx context.Context, t topic.Topic, p topic.Partition, consumerGroup string, position *ConsumerGroupPosition) error

	// LoadConsumerGroupOffset loads the committed offset for a consumer group (backward compatible)
	LoadConsumerGroupOffset(t topic.Topic, p topic.Partition, consumerGroup string) (int64, error)

	// LoadConsumerGroupPosition loads the committed position for a consumer group
	LoadConsumerGroupPosition(ctx context.Context, t topic.Topic, p topic.Partition, consumerGroup string) (*ConsumerGroupPosition, error)

	// ListConsumerGroups returns all consumer groups for a topic partition
	ListConsumerGroups(t topic.Topic, p topic.Partition) ([]string, error)

	// DeleteConsumerGroupOffset removes the offset file for a consumer group
	DeleteConsumerGroupOffset(t topic.Topic, p topic.Partition, consumerGroup string) error
}

// FilerConsumerGroupOffsetStorage implements ConsumerGroupOffsetStorage using SeaweedFS filer
type FilerConsumerGroupOffsetStorage struct {
	filerClientAccessor *filer_client.FilerClientAccessor
	// WriteOwner, when set, names the filer owning a route key. Loads and
	// fenced saves then go there, so a save's condition is checked against what
	// it read and a load sees the latest save, not another filer's copy.
	WriteOwner func(routeKey string) pb.ServerAddress
}

// NewFilerConsumerGroupOffsetStorageWithAccessor creates storage using a shared filer client accessor
func NewFilerConsumerGroupOffsetStorageWithAccessor(filerClientAccessor *filer_client.FilerClientAccessor) *FilerConsumerGroupOffsetStorage {
	return &FilerConsumerGroupOffsetStorage{
		filerClientAccessor: filerClientAccessor,
	}
}

// SaveConsumerGroupOffset saves the committed offset for a consumer group
// Stores as: /topics/{namespace}/{topic}/{version}/{partition}/consumers/{consumer_group}.offset
// This is a convenience method that wraps SaveConsumerGroupPosition
func (f *FilerConsumerGroupOffsetStorage) SaveConsumerGroupOffset(t topic.Topic, p topic.Partition, consumerGroup string, offset int64) error {
	position := &ConsumerGroupPosition{
		Type:        "offset",
		Value:       offset,
		OffsetType:  schema_pb.OffsetType_EXACT_OFFSET.String(),
		CommittedAt: time.Now().UnixMilli(),
	}
	return f.SaveConsumerGroupPosition(context.Background(), t, p, consumerGroup, position)
}

// SaveConsumerGroupPosition saves the committed position (offset or timestamp) for a consumer group
// Stores as JSON: /topics/{namespace}/{topic}/{version}/{partition}/consumers/{consumer_group}.offset
func (f *FilerConsumerGroupOffsetStorage) SaveConsumerGroupPosition(ctx context.Context, t topic.Topic, p topic.Partition, consumerGroup string, position *ConsumerGroupPosition) error {
	partitionDir := topic.PartitionDir(t, p)
	consumersDir := fmt.Sprintf("%s/consumers", partitionDir)
	offsetFileName := fmt.Sprintf("%s.offset", consumerGroup)

	if position.Generation == 0 {
		jsonBytes, err := json.Marshal(position)
		if err != nil {
			return fmt.Errorf("failed to marshal position to JSON: %w", err)
		}
		return f.filerClientAccessor.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			return filer.SaveInsideFiler(ctx, client, consumersDir, offsetFileName, jsonBytes)
		})
	}
	return f.saveFencedPosition(ctx, consumersDir, offsetFileName, position)
}

// saveFencedPosition writes the position only while no newer generation is
// stored, as a conditional write on the stored entry routed to its owner filer.
// A save taking over from an older generation keeps the offset and metadata
// that generation committed last, and sets them in position.
func (f *FilerConsumerGroupOffsetStorage) saveFencedPosition(ctx context.Context, dir, name string, position *ConsumerGroupPosition) error {
	path := dir + "/" + name
	routeKey := s3_constants.ObjectWriteRouteKeyPrefix + path
	// a refusal is returned from outside the accessor, which would otherwise
	// try the next filer and flatten the error
	var stale *ConsumerGroupPosition
	requested, requestedMetadata := position.Value, position.Metadata
	err := f.withPositionFiler(routeKey, func(client filer_pb.SeaweedFilerClient) error {
		for attempt := 1; ; attempt++ {
			condition := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}
			position.Value, position.Metadata = requested, requestedMetadata
			resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
			switch {
			case err == nil:
				stored := &ConsumerGroupPosition{}
				if json.Unmarshal(resp.Entry.Content, stored) == nil {
					if stored.supersedes(position) {
						stale = stored
						return nil
					}
					if stored.Generation < position.Generation {
						position.Value, position.Metadata = stored.Value, stored.Metadata
					}
				}
				condition = &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: resp.Entry}
			case !errors.Is(err, filer_pb.ErrNotFound):
				return err
			}
			content, err := json.Marshal(position)
			if err != nil {
				return fmt.Errorf("failed to marshal position to JSON: %w", err)
			}
			now := time.Now()
			entry := &filer_pb.Entry{
				Name: name,
				Attributes: &filer_pb.FuseAttributes{
					Mtime:    now.Unix(),
					Crtime:   now.Unix(),
					FileMode: uint32(0644),
					FileSize: uint64(len(content)),
					Md5:      util.Md5(content),
				},
				Content: content,
			}
			txn, err := client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
				LockKey:      path,
				RouteKey:     routeKey,
				ConditionKey: path,
				Condition:    &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{condition}},
				Mutations:    []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_PUT, Directory: dir, Entry: entry}},
			})
			if err != nil {
				return err
			}
			if txn.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED && attempt < fencedSaveAttempts {
				continue
			}
			if txn.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED {
				return fmt.Errorf("save %s: changed by another writer %d times in a row", path, attempt)
			}
			if txn.Error != "" {
				return fmt.Errorf("save %s: %s", path, txn.Error)
			}
			return nil
		}
	})
	if err != nil {
		return err
	}
	if stale != nil {
		return fmt.Errorf("%s at generation %d by %s: %w", path, stale.Generation, stale.Writer, ErrStaleGeneration)
	}
	return nil
}

// LoadConsumerGroupOffset loads the committed offset for a consumer group
// This method provides backward compatibility and returns just the offset value
func (f *FilerConsumerGroupOffsetStorage) LoadConsumerGroupOffset(t topic.Topic, p topic.Partition, consumerGroup string) (int64, error) {
	position, err := f.LoadConsumerGroupPosition(context.Background(), t, p, consumerGroup)
	if err != nil {
		return -1, err
	}
	return position.Value, nil
}

// LoadConsumerGroupPosition loads the committed position for a consumer group
func (f *FilerConsumerGroupOffsetStorage) LoadConsumerGroupPosition(ctx context.Context, t topic.Topic, p topic.Partition, consumerGroup string) (*ConsumerGroupPosition, error) {
	partitionDir := topic.PartitionDir(t, p)
	consumersDir := fmt.Sprintf("%s/consumers", partitionDir)
	offsetFileName := fmt.Sprintf("%s.offset", consumerGroup)

	var position *ConsumerGroupPosition
	notFound := false
	routeKey := s3_constants.ObjectWriteRouteKeyPrefix + consumersDir + "/" + offsetFileName
	err := f.withPositionFiler(routeKey, func(client filer_pb.SeaweedFilerClient) error {
		data, err := filer.ReadInsideFiler(ctx, client, consumersDir, offsetFileName)
		if errors.Is(err, filer_pb.ErrNotFound) {
			// answered by a reachable filer, so no other filer is asked
			notFound = true
			return nil
		}
		if err != nil {
			return err
		}

		// Parse JSON format
		position = &ConsumerGroupPosition{}
		if err := json.Unmarshal(data, position); err != nil {
			return fmt.Errorf("invalid consumer group offset file format: %w", err)
		}

		return nil
	})

	if err != nil {
		return nil, err
	}
	if notFound {
		return nil, fmt.Errorf("%s/%s: %w", consumersDir, offsetFileName, filer_pb.ErrNotFound)
	}

	return position, nil
}

// ListConsumerGroupPositions lists every partition directory of every generation
// of t but those skip reports, with consumerGroup's position in it, nil where
// the group stored none. Only the directories listed have their position read.
// When a read fails, as on ctx ending, it returns the positions read along with
// the error, so a caller retrying can skip those next time.
func (f *FilerConsumerGroupOffsetStorage) ListConsumerGroupPositions(ctx context.Context, t topic.Topic, consumerGroup string, skip func(dir string) bool) (map[string]*ConsumerGroupPosition, error) {
	var partitions []topic.Partition
	err := f.filerClientAccessor.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		partitions = nil
		var versions []string
		err := filer_pb.SeaweedList(ctx, client, t.Dir(), "", func(entry *filer_pb.Entry, isLast bool) error {
			if _, parseErr := topic.ParseTopicVersion(entry.Name); entry.IsDirectory && parseErr == nil {
				versions = append(versions, entry.Name)
			}
			return nil
		}, "", false, math.MaxInt32)
		if err != nil {
			return err
		}
		for _, version := range versions {
			versionTime, _ := topic.ParseTopicVersion(version)
			err := filer_pb.SeaweedList(ctx, client, t.Dir()+"/"+version, "", func(entry *filer_pb.Entry, isLast bool) error {
				if start, stop := topic.ParsePartitionBoundary(entry.Name); entry.IsDirectory && start != stop {
					partitions = append(partitions, topic.Partition{RangeStart: start, RangeStop: stop, UnixTimeNs: versionTime.UnixNano()})
				}
				return nil
			}, "", false, math.MaxInt32)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var mu sync.Mutex
	positions := map[string]*ConsumerGroupPosition{}
	var loads errgroup.Group
	loads.SetLimit(listPositionLoads)
	for _, p := range partitions {
		dir := topic.PartitionDir(t, p)
		if skip != nil && skip(dir) {
			continue
		}
		loads.Go(func() error {
			position, err := f.LoadConsumerGroupPosition(ctx, t, p, consumerGroup)
			if errors.Is(err, filer_pb.ErrNotFound) {
				position, err = nil, nil
			}
			if err != nil {
				return err
			}
			mu.Lock()
			positions[dir] = position
			mu.Unlock()
			return nil
		})
	}
	err = loads.Wait()
	return positions, err
}

// listPositionLoads bounds the position reads a listing has in flight.
const listPositionLoads = 8

// withPositionFiler runs fn against the filer owning routeKey when WriteOwner
// is set, so a load sees what a fenced save there wrote, else any filer. With
// WriteOwner set but no owner known yet it fails rather than ask another filer,
// whose "not found" may only mean it has not caught up.
func (f *FilerConsumerGroupOffsetStorage) withPositionFiler(routeKey string, fn func(filer_pb.SeaweedFilerClient) error) error {
	if f.WriteOwner != nil {
		owner := f.WriteOwner(routeKey)
		if owner == "" {
			return fmt.Errorf("no filer owns %s yet", routeKey)
		}
		return pb.WithGrpcFilerClient(false, 0, owner, f.filerClientAccessor.GetGrpcDialOption(), f.filerClientAccessor.TokenSource, fn)
	}
	return f.filerClientAccessor.WithFilerClient(false, fn)
}

// ListConsumerGroups returns all consumer groups for a topic partition
func (f *FilerConsumerGroupOffsetStorage) ListConsumerGroups(t topic.Topic, p topic.Partition) ([]string, error) {
	partitionDir := topic.PartitionDir(t, p)
	consumersDir := fmt.Sprintf("%s/consumers", partitionDir)
	var consumerGroups []string

	err := f.filerClientAccessor.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		// Use ListEntries to get directory contents
		stream, err := client.ListEntries(context.Background(), &filer_pb.ListEntriesRequest{
			Directory: consumersDir,
		})
		if err != nil {
			return err
		}

		for {
			resp, err := stream.Recv()
			if err != nil {
				if err == io.EOF {
					break
				}
				return err
			}

			entry := resp.Entry
			if entry != nil && !entry.IsDirectory && entry.Name != "" {
				// Check if this is a consumer group offset file (ends with .offset)
				if len(entry.Name) > 7 && entry.Name[len(entry.Name)-7:] == ".offset" {
					// Extract consumer group name (remove .offset suffix)
					consumerGroup := entry.Name[:len(entry.Name)-7]
					consumerGroups = append(consumerGroups, consumerGroup)
				}
			}
		}
		return nil
	})

	return consumerGroups, err
}

// DeleteConsumerGroupOffset removes the offset file for a consumer group
func (f *FilerConsumerGroupOffsetStorage) DeleteConsumerGroupOffset(t topic.Topic, p topic.Partition, consumerGroup string) error {
	partitionDir := topic.PartitionDir(t, p)
	consumersDir := fmt.Sprintf("%s/consumers", partitionDir)
	offsetFileName := fmt.Sprintf("%s.offset", consumerGroup)

	return f.filerClientAccessor.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return filer_pb.DoRemove(context.Background(), client, consumersDir, offsetFileName, false, false, false, false, nil)
	})
}
