package s3notification

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEventMatches(t *testing.T) {
	cases := []struct {
		configured, event string
		want              bool
	}{
		{"s3:ObjectCreated:*", "s3:ObjectCreated:Put", true},
		{"s3:ObjectCreated:*", "s3:ObjectCreated:CompleteMultipartUpload", true},
		{"s3:ObjectCreated:*", "s3:ObjectRemoved:Delete", false},
		{"s3:ObjectCreated:*", "s3:ObjectCreated:", false},
		{"s3:ObjectCreated:*", "s3:ObjectCreatedX:Put", false},
		{"s3:ObjectRemoved:*", "s3:ObjectRemoved:DeleteMarkerCreated", true},
		{"s3:LifecycleExpiration:*", "s3:LifecycleExpiration:Delete", true},
		{"s3:MultipartUpload:*", "s3:MultipartUpload:PartUploaded", true},
		{"s3:ObjectCreated:Put", "s3:ObjectCreated:Put", true},
		{"s3:ObjectCreated:Put", "s3:ObjectCreated:Post", false},
		{"s3:ObjectCreated:Put", "ObjectCreated:Put", false},
		{"s3:ObjectAcl:Put", "s3:ObjectAcl:Put", true},
		{"s3:ObjectTagging:*", "s3:ObjectTagging:Delete", true},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, eventMatches(tc.configured, tc.event), "%s vs %s", tc.configured, tc.event)
	}
}

func TestMatch(t *testing.T) {
	doc := `<NotificationConfiguration>
  <TopicConfiguration>
    <Id>jpg-created</Id>
    <Topic>arn:aws:sns:::images</Topic>
    <Event>s3:ObjectCreated:*</Event>
    <Filter><S3Key>
      <FilterRule><Name>prefix</Name><Value>photos/</Value></FilterRule>
      <FilterRule><Name>suffix</Name><Value>.jpg</Value></FilterRule>
    </S3Key></Filter>
  </TopicConfiguration>
  <QueueConfiguration>
    <Id>all-removals</Id>
    <Queue>arn:aws:sqs:::audit</Queue>
    <Event>s3:ObjectRemoved:*</Event>
  </QueueConfiguration>
  <QueueConfiguration>
    <Id>logs</Id>
    <Queue>arn:aws:sqs:::audit</Queue>
    <Event>s3:ObjectCreated:*</Event>
    <Filter><S3Key><FilterRule><Name>Prefix</Name><Value>logs/</Value></FilterRule></S3Key></Filter>
  </QueueConfiguration>
  <CloudFunctionConfiguration>
    <Id>csv</Id>
    <CloudFunction>arn:aws:lambda:us-east-1:1:function:etl</CloudFunction>
    <Event>s3:ObjectCreated:CompleteMultipartUpload</Event>
    <Filter><S3Key>
      <FilterRule><Name>prefix</Name><Value>exports/</Value></FilterRule>
      <FilterRule><Name>suffix</Name><Value>.csv</Value></FilterRule>
    </S3Key></Filter>
  </CloudFunctionConfiguration>
</NotificationConfiguration>`
	config, err := ParseConfiguration([]byte(doc))
	require.NoError(t, err)

	cases := []struct {
		name, event, key string
		want             []Match
	}{
		{"prefix and suffix", "s3:ObjectCreated:Put", "photos/a.jpg",
			[]Match{{"jpg-created", "images"}}},
		{"wildcard covers copy", "s3:ObjectCreated:Copy", "photos/a.jpg",
			[]Match{{"jpg-created", "images"}}},
		{"suffix misses", "s3:ObjectCreated:Copy", "photos/a.png", nil},
		{"prefix misses", "s3:ObjectCreated:Copy", "other/photos/a.jpg", nil},
		{"prefix is case sensitive", "s3:ObjectCreated:Copy", "Photos/a.jpg", nil},
		{"removal", "s3:ObjectRemoved:DeleteMarkerCreated", "photos/a.jpg",
			[]Match{{"all-removals", "audit"}}},
		{"second rule to one target", "s3:ObjectCreated:Put", "logs/app.log",
			[]Match{{"logs", "audit"}}},
		{"multipart csv", "s3:ObjectCreated:CompleteMultipartUpload", "exports/x.csv",
			[]Match{{"csv", "etl"}}},
		{"csv put is not multipart", "s3:ObjectCreated:Put", "exports/x.csv", nil},
		{"prefix equals key", "s3:ObjectCreated:Post", "logs/",
			[]Match{{"logs", "audit"}}},
		{"no rule for event", "s3:ObjectTagging:Put", "photos/a.jpg", nil},
		{"unknown event", "s3:Nope", "photos/a.jpg", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, config.Match(tc.event, tc.key))
		})
	}
}

func TestMatchEdgeCases(t *testing.T) {
	var none *Configuration
	require.Nil(t, none.Match("s3:ObjectCreated:Put", "k"))

	empty, err := ParseConfiguration([]byte(`<NotificationConfiguration/>`))
	require.NoError(t, err)
	require.Nil(t, empty.Match("s3:ObjectCreated:Put", "k"))

	// Prefix and suffix are checked independently, so they may overlap in a short key.
	overlap, err := ParseConfiguration([]byte(filterDoc(filterRule("prefix", "ab"), filterRule("suffix", "bc"))))
	require.NoError(t, err)
	require.Len(t, overlap.Match("s3:ObjectCreated:Put", "abc"), 1)
	require.Empty(t, overlap.Match("s3:ObjectCreated:Put", "ab"))

	// A rule without an Id still reports one.
	unnamed, err := ParseConfiguration([]byte(queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectCreated:*</Event>`)))
	require.NoError(t, err)
	matches := unnamed.Match("s3:ObjectCreated:Put", "k")
	require.Len(t, matches, 1)
	require.NotEmpty(t, matches[0].ID)
	require.Equal(t, "t", matches[0].Target)
}

func TestMatchDecodesFilterValues(t *testing.T) {
	config, err := ParseConfiguration([]byte(filterDoc(filterRule("prefix", "reports+2026%2Fq1/"), filterRule("suffix", "%2B.csv"))))
	require.NoError(t, err)
	require.Len(t, config.Match("s3:ObjectCreated:Put", "reports 2026/q1/a+.csv"), 1)
	require.Empty(t, config.Match("s3:ObjectCreated:Put", "reports+2026%2Fq1/a+.csv"))

	literal, err := ParseConfiguration([]byte(filterDoc(filterRule("prefix", "100%/"))))
	require.NoError(t, err)
	require.Len(t, literal.Match("s3:ObjectCreated:Put", "100%/a"), 1)
}
