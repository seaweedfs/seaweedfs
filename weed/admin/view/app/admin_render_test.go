package app

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/a-h/templ"
	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
)

// The size card reports the bytes in use on the volume servers' disks, which
// is what fills them, rather than the size of the data they hold.
func TestAdminDashboardShowsDiskUsage(t *testing.T) {
	const tib = int64(1) << 40
	data := dash.AdminData{
		TotalSize:    276 * tib,
		DiskUsage:    348 * tib,
		DiskCapacity: 1000 * tib,
	}
	var buf bytes.Buffer
	if err := Admin(data).Render(context.Background(), &buf); err != nil {
		t.Fatalf("render: %v", err)
	}
	got := buf.String()
	for _, want := range []string{"Disk usage", "348.0 TB", "of 1000.0 TB (34%)"} {
		if !strings.Contains(got, want) {
			t.Errorf("dashboard is missing %q", want)
		}
	}
	if strings.Contains(got, "276.0 TB") {
		t.Error("dashboard still shows the logical data size")
	}
}

// The details dialogs are put together as HTML from names that clients choose:
// a volume server reports its id, rack and data center, a write its collection.
func TestClusterDetailDialogsEscapeNames(t *testing.T) {
	for name, page := range map[string]struct {
		component templ.Component
		start     string
		names     []string
	}{
		"volume servers": {ClusterVolumeServers(dash.ClusterVolumeServersData{}), "function showVolumeServerDetails(",
			[]string{"server.id", "server.address", "server.publicUrl", "server.datacenter", "server.rack", "server.lastHeartbeat"}},
		"masters":     {ClusterMasters(dash.ClusterMastersData{}), "function showMasterDetails(", []string{"address", "suffrage"}},
		"collections": {ClusterCollections(dash.ClusterCollectionsData{}), "function showCollectionDetails(", []string{"collection.name", "collection.datacenter", "type"}},
	} {
		var buf bytes.Buffer
		if err := page.component.Render(context.Background(), &buf); err != nil {
			t.Fatalf("render %s: %v", name, err)
		}
		_, dialog, _ := strings.Cut(buf.String(), page.start)
		dialog, _, found := strings.Cut(dialog, "insertAdjacentHTML(")
		if !found {
			t.Fatalf("%s: no details dialog", name)
		}
		for _, value := range page.names {
			if !strings.Contains(dialog, "' + escapeHtml("+value) {
				t.Errorf("%s: the dialog does not show %s", name, value)
			}
			if strings.Contains(dialog, "' + "+value+" + '") || strings.Contains(dialog, "' + ("+value+" ||") {
				t.Errorf("%s: the dialog inserts %s as HTML", name, value)
			}
		}
	}
}

func TestS3BucketModalsEscapeDynamicHTMLText(t *testing.T) {
	var buf bytes.Buffer
	if err := S3Buckets(dash.S3BucketsData{}).Render(context.Background(), &buf); err != nil {
		t.Fatalf("render bucket page: %v", err)
	}

	for _, want := range []string{
		"Bucket Details - ' + escapeHtml(bucketName)",
		"Lifecycle - ' + escapeHtml(bucketName)",
		"Error loading bucket details: ' + escapeHtml(data.error)",
		"Error loading bucket details: ' + escapeHtml(error.message)",
		"Error loading lifecycle rules: ' + escapeHtml(data.error || 'unknown error')",
		"Error loading lifecycle rules: ' + escapeHtml(error.message)",
	} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("rendered bucket page is missing escaped text expression %q", want)
		}
	}
}

func TestCalculatePercent64PetabyteScale(t *testing.T) {
	const pib = int64(1) << 50
	if got := calculatePercent64(100*pib, 200*pib); got != 50 {
		t.Errorf("100 of 200 PiB = %d%%, want 50%%", got)
	}
}

func TestClusterHealthSummary(t *testing.T) {
	healthy := dash.AdminData{
		MasterNodes:   []dash.MasterNode{{Address: "m1:9333", IsLeader: true}},
		VolumeServers: []dash.VolumeServer{{ID: "v1"}, {ID: "v2"}},
		FilerNodes:    []dash.FilerNode{{Address: "f1:8888"}},
		DiskUsage:     50,
		DiskCapacity:  100,
	}
	if got, want := clusterHealthSummary(healthy), "Healthy. 2 volume servers and 1 filer reporting, 1 master configured."; got != want {
		t.Errorf("healthy summary = %q, want %q", got, want)
	}

	degraded := healthy
	degraded.MasterNodes = []dash.MasterNode{{Address: "m1:9333"}}
	degraded.DiskUsage = 95
	degraded.UnderReplicatedVolumes = 3
	degraded.MisplacedVolumes = 1
	want := "Needs attention: no master leader, disks 95% full, 3 volumes under-replicated, 1 volume misplaced. 2 volume servers and 1 filer reporting, 1 master configured."
	if got := clusterHealthSummary(degraded); got != want {
		t.Errorf("degraded summary = %q, want %q", got, want)
	}

	if got := clusterHealthIssues(dash.AdminData{}); strings.Join(got, ", ") != "no master reachable, no volume servers" {
		t.Errorf("empty cluster issues = %q", got)
	}
}

func TestAdminDashboardListsVectorServers(t *testing.T) {
	var out bytes.Buffer
	data := dash.AdminData{VectorNodes: []dash.VectorNode{{Address: "10.0.0.6:18888", Version: "0.1.0", Status: "Ready"}}}
	if err := Admin(data).Render(context.Background(), &out); err != nil {
		t.Fatal(err)
	}
	page := out.String()
	if !strings.Contains(page, "Vector servers") || !strings.Contains(page, "<td>10.0.0.6:18888</td>") || strings.Contains(page, "No vector servers found") {
		t.Fatal("the dashboard does not list the vector engine")
	}
	out.Reset()
	if err := Admin(dash.AdminData{}).Render(context.Background(), &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "No vector servers found") {
		t.Fatal("no empty state without vector servers")
	}
}
