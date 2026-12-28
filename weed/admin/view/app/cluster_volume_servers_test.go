package app

import (
	"bytes"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/html"
)

func TestVolumeServerDetailsButtonCarriesPublicURL(t *testing.T) {
	for _, tc := range []struct {
		publicURL, want string
	}{
		{"10.0.0.1:8080", "10.0.0.1:8080"},
		{"volume.example.com", "volume.example.com"},
		{"", "10.0.0.2:8080"},
	} {
		data := dash.ClusterVolumeServersData{
			VolumeServers:      []dash.VolumeServer{{ID: "n", Address: "10.0.0.2:8080", PublicURL: tc.publicURL}},
			TotalVolumeServers: 1,
		}
		var rendered bytes.Buffer
		require.NoError(t, ClusterVolumeServers(data).Render(t.Context(), &rendered))
		doc, err := html.Parse(&rendered)
		require.NoError(t, err)
		var got []string
		var walk func(*html.Node)
		walk = func(node *html.Node) {
			for _, attr := range node.Attr {
				if attr.Key == "data-public-url" {
					got = append(got, attr.Val)
				}
			}
			for child := node.FirstChild; child != nil; child = child.NextSibling {
				walk(child)
			}
		}
		walk(doc)
		require.Equal(t, []string{tc.want}, got)
	}
}
