package app

import (
	"bytes"
	"encoding/json"
	"html"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/a-h/templ"
	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// Directories, and with them buckets and collections, can have any name.
const nameWithURLSyntax = `a%2F..%2Fb?c#d e+f&g="<u>\`

func renderPage(t *testing.T, page templ.Component) string {
	t.Helper()
	var out bytes.Buffer
	if err := page.Render(t.Context(), &out); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

func TestLinksKeepNamesInOnePlace(t *testing.T) {
	const name = nameWithURLSyntax
	collection := url.Values{"collection": {name}}
	volume := dash.VolumeWithTopology{
		VolumeInformationMessage: &master_pb.VolumeInformationMessage{Id: 7, Collection: name},
		Server:                   name,
	}
	for page, tc := range map[string]struct {
		component templ.Component
		want      []url.URL
	}{
		"buckets": {
			S3Buckets(dash.S3BucketsData{Buckets: []dash.S3Bucket{{Name: name}}}),
			[]url.URL{
				{Path: "/files", RawQuery: url.Values{"path": {"/buckets/" + name}}.Encode()},
				{Path: "/object-store/buckets/" + name + "/inspect"},
			},
		},
		"object inspector": {
			S3ObjectInspector(dash.S3ObjectInspectorData{Bucket: name, Key: name, Inspection: &dash.S3ObjectInspection{
				Volumes: []dash.S3ObjectVolumeHealth{{VolumeId: 7, Kind: "replicated", Servers: []string{name}}},
			}}),
			[]url.URL{
				{Path: "/object-store/buckets/" + name + "/inspect"},
				{Path: "/api/s3/buckets/" + name + "/objects/inspect", RawQuery: url.Values{"key": {name}}.Encode()},
				{Path: "/storage/volumes/7/" + name},
			},
		},
		"collections": {
			ClusterCollections(dash.ClusterCollectionsData{Collections: []dash.CollectionInfo{{Name: name, VolumeCount: 1, EcVolumeCount: 1}}}),
			[]url.URL{
				{Path: "/storage/collections/" + name},
				{Path: "/storage/volumes", RawQuery: collection.Encode()},
				{Path: "/storage/ec-shards", RawQuery: collection.Encode()},
			},
		},
		"namespaces": {
			S3TablesNamespaces(dash.S3TablesNamespacesData{
				BucketARN:  "arn:aws:s3tables:us-east-1:admin:bucket/tables",
				Namespaces: []s3tables.NamespaceSummary{{Namespace: []string{name}}},
			}),
			[]url.URL{{Path: "/object-store/s3tables/buckets/tables/namespaces/" + name + "/tables"}},
		},
		"EC shards": {
			ClusterEcShards(dash.ClusterEcShardsData{ShowCollectionColumn: true, EcShards: []dash.EcShardWithInfo{{Collection: name}}}),
			[]url.URL{{Path: "/storage/ec-shards", RawQuery: collection.Encode()}},
		},
		"EC volumes": {
			ClusterEcVolumes(dash.ClusterEcVolumesData{ShowCollectionColumn: true, EcVolumes: []dash.EcVolumeWithShards{{Collection: name}}}),
			[]url.URL{{Path: "/storage/ec-shards", RawQuery: collection.Encode()}},
		},
		"EC volume": {
			EcVolumeDetails(dash.EcVolumeDetailsData{Shards: []dash.EcShardWithInfo{{Server: name}}}),
			[]url.URL{{Path: "/cluster/volume-servers/" + name}},
		},
		"volumes": {
			ClusterVolumes(dash.ClusterVolumesData{ShowCollectionColumn: true, Volumes: []dash.VolumeWithTopology{volume}}),
			[]url.URL{{Path: "/storage/volumes", RawQuery: collection.Encode()}},
		},
		"volume": {
			VolumeDetails(dash.VolumeDetailsData{Volume: volume, Replicas: []dash.VolumeWithTopology{volume}}),
			[]url.URL{
				{Path: "/storage/volumes", RawQuery: collection.Encode()},
				{Path: "/storage/volumes/7/" + name},
			},
		},
	} {
		t.Run(page, func(t *testing.T) {
			var links []url.URL
			for _, attribute := range regexp.MustCompile(`(?:href|action)="(/[^"]*)"`).FindAllStringSubmatch(renderPage(t, tc.component), -1) {
				link, err := url.Parse(html.UnescapeString(attribute[1]))
				if err != nil {
					t.Fatal(err)
				}
				links = append(links, url.URL{Path: link.Path, RawQuery: link.Query().Encode(), Fragment: link.Fragment})
			}
			for _, want := range tc.want {
				if !slices.Contains(links, want) {
					t.Errorf("no link %+v in %+v", want, links)
				}
			}
		})
	}
}

// Every button of the Buckets page sends its request for the bucket of its row.
func TestBucketButtonsRequestTheirBucket(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed")
	}
	script, err := os.ReadFile("../../static/js/admin.js")
	if err != nil {
		t.Fatal(err)
	}
	input, err := json.Marshal(map[string]string{
		"page": renderPage(t, S3Buckets(dash.S3BucketsData{})), "script": string(script), "name": nameWithURLSyntax,
	})
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(node, "testdata/bucket_requests.js")
	cmd.Stdin = bytes.NewReader(input)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("run the page: %v", err)
	}
	var got struct {
		Requests  []string
		Lifecycle string
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	var requests []string
	for _, request := range got.Requests {
		method, address, _ := strings.Cut(request, " ")
		parsed, err := url.Parse(address)
		if err != nil {
			t.Fatal(err)
		}
		if parsed.RawQuery != "" || parsed.Fragment != "" {
			t.Errorf("the name ends the path of %s", request)
		}
		requests = append(requests, method+" "+strings.Replace(parsed.Path, nameWithURLSyntax, "{bucket}", 1))
	}
	slices.Sort(requests)
	want := []string{
		"DELETE /api/s3/buckets/{bucket}",
		"DELETE /api/s3/buckets/{bucket}",
		"DELETE /api/s3/buckets/{bucket}/lifecycle",
		"GET /api/s3/buckets/{bucket}",
		"GET /api/s3/buckets/{bucket}/lifecycle",
		"GET /api/s3/buckets/{bucket}/policy",
		"GET /api/users",
		"PUT /api/s3/buckets/{bucket}/lifecycle",
		"PUT /api/s3/buckets/{bucket}/owner",
		"PUT /api/s3/buckets/{bucket}/quota",
		"PUT /api/s3/buckets/{bucket}/quota",
	}
	if !slices.Equal(requests, want) {
		t.Errorf("requests\n%s\nwant\n%s", strings.Join(requests, "\n"), strings.Join(want, "\n"))
	}
	if got.Lifecycle == "" || strings.Contains(got.Lifecycle, "<u>") {
		t.Errorf("lifecycle rules are shown as %q", got.Lifecycle)
	}
}

// A value joined to a path in a script is encoded, unless it is a number.
func TestScriptsEncodeValuesInPaths(t *testing.T) {
	files, err := filepath.Glob("*.templ")
	if err != nil {
		t.Fatal(err)
	}
	scripts, err := filepath.Glob("../../static/js/*.js")
	if err != nil {
		t.Fatal(err)
	}
	const prefix = `/(?:api|admin|storage|object-store|cluster|files|plugin)\b`
	inPath := regexp.MustCompile("`" + prefix + "[^`\\s]*`" + `|'` + prefix + `[^'\s<]*[/=]' *\+ *[\w.]+`)
	value := regexp.MustCompile(`\$\{([^}(]*)|\+ *([\w.]+)$`)
	encoded := regexp.MustCompile(`^(encodeURIComponent|encodePath|encoded[A-Z]\w*|volumeId|query\.toString)$`)
	checked := 0
	for _, file := range append(files, scripts...) {
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(file, ".min.") {
			continue
		}
		for _, path := range inPath.FindAllString(string(source), -1) {
			for _, joined := range value.FindAllStringSubmatch(path, -1) {
				checked++
				if name := joined[1] + joined[2]; !encoded.MatchString(name) {
					t.Errorf("%s: %s is not encoded in %s", filepath.Base(file), name, path)
				}
			}
		}
	}
	if checked == 0 {
		t.Error("no paths found")
	}
}
