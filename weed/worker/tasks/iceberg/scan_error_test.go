package iceberg

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
	pluginworkers "github.com/seaweedfs/seaweedfs/test/plugin_workers"
	"github.com/seaweedfs/seaweedfs/weed/admin/plugin"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	pluginworker "github.com/seaweedfs/seaweedfs/weed/plugin/worker"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// scheduleUnderAdmin runs handler in a worker connected to a real admin, whose
// scheduler scans the filer at address ("host:port", serving gRPC) every
// second and dispatches what the scan proposes.
func scheduleUnderAdmin(t *testing.T, handler pluginworker.JobHandler, address string) *plugin.Plugin {
	t.Helper()
	host, port, _ := strings.Cut(address, ":")
	admin := pluginworkers.NewHarness(t, pluginworkers.HarnessConfig{
		PluginOptions: plugin.Options{
			SchedulerTick: 100 * time.Millisecond,
			ClusterContextProvider: func(context.Context) (*plugin_pb.ClusterContext, error) {
				return &plugin_pb.ClusterContext{FilerAddresses: []string{fmt.Sprintf("%s:%s.%s", host, port, port)}}, nil
			},
		},
		Handlers: []pluginworker.JobHandler{handler},
	}).Plugin()

	// the admin keeps the job type's defaults once its worker has described it
	jobType := handler.Capability().JobType
	var config *plugin_pb.PersistedJobTypeConfig
	for deadline := time.Now().Add(5 * time.Second); config == nil; time.Sleep(20 * time.Millisecond) {
		var err error
		if config, err = admin.LoadJobTypeConfig(jobType); err != nil || time.Now().After(deadline) {
			t.Fatalf("no config for %s: %v", jobType, err)
		}
	}
	config.AdminRuntime.DetectionIntervalSeconds = 1
	if _, ok := config.WorkerConfigValues["due_age_seconds"]; ok {
		config.WorkerConfigValues["due_age_seconds"] = &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{}}
	}
	if err := admin.SaveJobTypeConfig(config); err != nil {
		t.Fatal(err)
	}
	return admin
}

// waitForCommit polls until committed, and fails with what the admin recorded.
func waitForCommit(t *testing.T, admin *plugin.Plugin, jobType string, committed func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !committed(); time.Sleep(50 * time.Millisecond) {
		if time.Now().Before(deadline) {
			continue
		}
		seen := map[string]int{}
		for _, a := range admin.ListActivities(jobType, 0) {
			seen[fmt.Sprintf("%s/%s: %s", a.Source, a.Stage, a.Message)]++
		}
		t.Fatalf("nothing committed in time; the admin recorded %v", seen)
	}
}

// requireScanError checks that the admin shows the scan error naming what.
func requireScanError(t *testing.T, admin *plugin.Plugin, jobType, what string) {
	t.Helper()
	if !slices.ContainsFunc(admin.ListActivities(jobType, 0), func(a plugin.JobActivity) bool {
		return a.Stage == "scan_error" && strings.Contains(a.Message, what)
	}) {
		t.Fatalf("no scan error naming %s among the admin's activities", what)
	}
}

// addUnreadableTable adds the table tb/ns/broken, with ingestion enabled and a
// channel that does not decode.
func (f *rowIngestFixture) addUnreadableTable(t *testing.T) {
	t.Helper()
	from := f.fs.Get(riCatalogDir, "t").Extended
	f.fs.Put(riCatalogDir, "broken", map[string][]byte{
		s3tables.ExtendedKeyMetadata:        bytes.ReplaceAll(from[s3tables.ExtendedKeyMetadata], []byte(f.table.TableUUID), []byte(uuid.NewString())),
		s3tables.ExtendedKeyEntryType:       from[s3tables.ExtendedKeyEntryType],
		s3tables.ExtendedKeyMetadataVersion: from[s3tables.ExtendedKeyMetadataVersion],
	})
	broken, err := rowchannel.Enable(context.Background(), f.fs.Client, riCatalogDir+"/broken", rowchannel.EnableOptions{Replication: "000"})
	if err != nil {
		t.Fatal(err)
	}
	f.fs.Get(broken.Root(), "channel").Content = []byte("{")
}

// A table whose channel cannot be read does not keep the admin from
// dispatching the commits of the others, and is still reported.
func TestScheduledRowIngestPassesOverAnUnreadableTable(t *testing.T) {
	for _, unreadable := range []bool{false, true} {
		t.Run(fmt.Sprintf("unreadable=%v", unreadable), func(t *testing.T) {
			f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
			f.admit(t, 1, 2)
			if unreadable {
				f.addUnreadableTable(t)
			}
			admin := scheduleUnderAdmin(t, NewRowIngestHandler(grpc.WithTransportCredentials(insecure.NewCredentials())), f.fs.Address)
			waitForCommit(t, admin, rowIngestJobType, func() bool { return len(f.snapshots(t)) > 0 })
			f.requireCommitted(t, idRange(1, 2))
			if unreadable {
				requireScanError(t, admin, rowIngestJobType, "tb/ns/broken")
			}
		})
	}
}

// A topic whose table was dropped does not keep the admin from dispatching
// the copies of the others, and is still reported.
func TestScheduledTopicTablePassesOverATopicWithoutItsTable(t *testing.T) {
	for _, dropped := range []bool{false, true} {
		t.Run(fmt.Sprintf("dropped=%v", dropped), func(t *testing.T) {
			f := newTopicTableFixture(t, nil)
			p := partitionOf(gen2, 0, 4096)
			ts := time.Now().Add(-2 * topicTableDueAge)
			f.writeLog(t, p, ts, entries(0, 2, ts)...)
			f.writeLog(t, p, ts, entries(2, 4, ts)...)
			if dropped {
				orphan := topic.NewTopic(f.topic.Namespace, "archive")
				var conf bytes.Buffer
				if err := filer.ProtoToText(&conf, &mq_pb.ConfigureTopicResponse{Table: &mq_pb.TopicTable{
					TableBucketArn: f.table.TableBucketArn, Namespace: f.table.Namespace, Name: "archive", TableUuid: uuid.NewString(),
				}}); err != nil {
					t.Fatal(err)
				}
				f.putDirs(orphan.Dir())
				f.fs.putEntry(orphan.Dir(), filer.TopicConfFile, &filer_pb.Entry{Name: filer.TopicConfFile, Content: conf.Bytes()})
			}
			admin := scheduleUnderAdmin(t, NewTopicTableHandler(grpc.WithTransportCredentials(insecure.NewCredentials())), f.address.String())
			waitForCommit(t, admin, topicTableJobType, func() bool { return f.metadata(t).CurrentSnapshot() != nil })
			if files := f.dataFiles(t); len(files) != 1 || files[0].Count() != 2 {
				t.Fatalf("copied %v, want one file of the 2 sealed messages", files)
			}
			if dropped {
				requireScanError(t, admin, topicTableJobType, "ns.archive")
			}
		})
	}
}

// A scan that failed on a table and found no other due reports the failure.
func TestRowIngestDetectionFailsWithNothingToPropose(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	f.addUnreadableTable(t)
	handler := NewRowIngestHandler(grpc.WithTransportCredentials(insecure.NewCredentials()))
	host, port, _ := strings.Cut(f.fs.Address, ":")
	proposals, err := pluginworkers.NewHarness(t, pluginworkers.HarnessConfig{Handlers: []pluginworker.JobHandler{handler}}).Plugin().RunDetection(
		context.Background(), rowIngestJobType, &plugin_pb.ClusterContext{FilerAddresses: []string{fmt.Sprintf("%s:%s.%s", host, port, port)}}, 0)
	if err == nil || !strings.Contains(err.Error(), "tb/ns/broken") || len(proposals) != 0 {
		t.Fatalf("detection proposed %v and answered %v, want an error naming tb/ns/broken", proposals, err)
	}
}
