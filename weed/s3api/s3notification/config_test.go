package s3notification

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
)

const fullConfiguration = `<?xml version="1.0" encoding="UTF-8"?>
<NotificationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <TopicConfiguration>
    <Id>images</Id>
    <Topic>arn:aws:sns:us-east-1:123456789012:orders</Topic>
    <Event>s3:ObjectCreated:*</Event>
    <Event>s3:ObjectRemoved:Delete</Event>
    <Filter><S3Key>
      <FilterRule><Name>prefix</Name><Value>images/</Value></FilterRule>
      <FilterRule><Name>Suffix</Name><Value>.jpg</Value></FilterRule>
    </S3Key></Filter>
  </TopicConfiguration>
  <QueueConfiguration>
    <Id>all</Id>
    <Queue>arn:aws:sqs:::raw</Queue>
    <Event>s3:ObjectCreated:Put</Event>
    <Filter><S3Key><FilterRule><Name>prefix</Name><Value>raw/</Value></FilterRule></S3Key></Filter>
  </QueueConfiguration>
  <CloudFunctionConfiguration>
    <Id>fn</Id>
    <CloudFunction>arn:aws:lambda:us-east-1:123456789012:function:raw</CloudFunction>
    <InvocationRole>arn:aws:iam::123456789012:role/x</InvocationRole>
    <Event>s3:ObjectTagging:*</Event>
    <Filter><S3Key><FilterRule><Name>suffix</Name><Value>.csv</Value></FilterRule></S3Key></Filter>
  </CloudFunctionConfiguration>
</NotificationConfiguration>`

func TestParseConfiguration(t *testing.T) {
	config, err := ParseConfiguration([]byte(fullConfiguration))
	require.NoError(t, err)
	require.Equal(t, []Rule{
		{
			ID:          "images",
			Destination: "arn:aws:sns:us-east-1:123456789012:orders",
			Target:      "orders",
			Events:      []string{"s3:ObjectCreated:*", "s3:ObjectRemoved:Delete"},
			Prefix:      "images/",
			Suffix:      ".jpg",
		},
		{ID: "all", Destination: "arn:aws:sqs:::raw", Target: "raw", Events: []string{"s3:ObjectCreated:Put"}, Prefix: "raw/"},
		{
			ID:          "fn",
			Destination: "arn:aws:lambda:us-east-1:123456789012:function:raw",
			Target:      "raw",
			Events:      []string{"s3:ObjectTagging:*"},
			Suffix:      ".csv",
		},
	}, config.Rules)
}

func TestParseConfigurationEmpty(t *testing.T) {
	for _, doc := range []string{
		`<NotificationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>`,
		`<NotificationConfiguration></NotificationConfiguration>`,
	} {
		config, err := ParseConfiguration([]byte(doc))
		require.NoError(t, err)
		require.Empty(t, config.Rules)
	}
}

func TestParseConfigurationAcceptsEveryKnownEvent(t *testing.T) {
	var b strings.Builder
	b.WriteString(`<NotificationConfiguration><QueueConfiguration><Queue>arn:aws:sqs:::t</Queue>`)
	for event := range supportedEvents {
		fmt.Fprintf(&b, "<Event>%s</Event>", event)
	}
	b.WriteString(`</QueueConfiguration></NotificationConfiguration>`)
	config, err := ParseConfiguration([]byte(b.String()))
	require.NoError(t, err)
	require.Len(t, config.Rules[0].Events, len(supportedEvents))

	// Names for things that never happen here are still accepted.
	for _, event := range []string{"s3:ObjectRestore:Completed", "s3:Replication:*", "s3:IntelligentTiering", "s3:LifecycleTransition", "s3:ReducedRedundancyLostObject"} {
		require.True(t, IsSupportedEvent(event), event)
	}
}

func queueDoc(inner string) string {
	return `<NotificationConfiguration><QueueConfiguration>` + inner + `</QueueConfiguration></NotificationConfiguration>`
}

func filterDoc(rules ...string) string {
	return queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectCreated:*</Event><Filter><S3Key>` + strings.Join(rules, "") + `</S3Key></Filter>`)
}

func filterRule(name, value string) string {
	return `<FilterRule><Name>` + name + `</Name><Value>` + value + `</Value></FilterRule>`
}

func manyQueues(n int) string {
	var b strings.Builder
	b.WriteString(`<NotificationConfiguration>`)
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, `<QueueConfiguration><Id>q%d</Id><Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectCreated:*</Event>`+
			`<Filter><S3Key><FilterRule><Name>prefix</Name><Value>q%d/</Value></FilterRule></S3Key></Filter></QueueConfiguration>`, i, i)
	}
	b.WriteString(`</NotificationConfiguration>`)
	return b.String()
}

func TestParseConfigurationRejects(t *testing.T) {
	cases := []struct {
		name string
		doc  string
		code s3err.ErrorCode
	}{
		{"malformed", `<NotificationConfiguration>`, s3err.ErrMalformedXML},
		{"wrong root", `<NotAConfiguration/>`, s3err.ErrMalformedXML},
		{"second root", queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectCreated:*</Event>`) + `<NotificationConfiguration/>`, s3err.ErrMalformedXML},
		{"trailing text", queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectCreated:*</Event>`) + `junk`, s3err.ErrMalformedXML},
		{"trailing broken markup", queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectCreated:*</Event>`) + `<`, s3err.ErrMalformedXML},
		{"unknown child", `<NotificationConfiguration><LambdaFunctionConfiguration/></NotificationConfiguration>`, s3err.ErrMalformedXML},
		{"eventbridge", `<NotificationConfiguration><EventBridgeConfiguration/></NotificationConfiguration>`, s3err.ErrNotImplemented},
		{"misspelled filter", queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectCreated:*</Event><Filtr><S3Key>` + filterRule("prefix", "a") + `</S3Key></Filtr>`), s3err.ErrMalformedXML},
		{"misspelled s3key", queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectCreated:*</Event><Filter><S3Ky>` + filterRule("prefix", "a") + `</S3Ky></Filter>`), s3err.ErrMalformedXML},
		{"misspelled filter rule", filterDoc(`<FiltrRule><Name>prefix</Name><Value>a</Value></FiltrRule>`), s3err.ErrMalformedXML},
		{"misspelled value", filterDoc(`<FilterRule><Name>prefix</Name><Valu>private/</Valu></FilterRule>`), s3err.ErrMalformedXML},
		{"topic in a queue rule", queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Topic>arn:aws:sns:::u</Topic><Event>s3:ObjectCreated:*</Event>`), s3err.ErrMalformedXML},
		{"no destination", queueDoc(`<Event>s3:ObjectCreated:*</Event>`), s3err.ErrMalformedXML},
		{"no event", queueDoc(`<Queue>arn:aws:sqs:::t</Queue>`), s3err.ErrMalformedXML},
		{"not an arn", queueDoc(`<Queue>t</Queue><Event>s3:ObjectCreated:*</Event>`), s3err.ErrInvalidArgument},
		{"short arn", queueDoc(`<Queue>arn:aws:sqs:t</Queue><Event>s3:ObjectCreated:*</Event>`), s3err.ErrInvalidArgument},
		{"empty arn resource", queueDoc(`<Queue>arn:aws:sqs:::</Queue><Event>s3:ObjectCreated:*</Event>`), s3err.ErrInvalidArgument},
		{"unknown event", queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectCreated:Rename</Event>`), s3err.ErrInvalidArgument},
		{"global wildcard", queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Event>s3:*</Event>`), s3err.ErrInvalidArgument},
		{"test event", queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Event>s3:TestEvent</Event>`), s3err.ErrInvalidArgument},
		{"record-style name", queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Event>ObjectCreated:Put</Event>`), s3err.ErrInvalidArgument},
		{"wrong case", queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Event>s3:objectcreated:put</Event>`), s3err.ErrInvalidArgument},
		{"two prefixes", filterDoc(filterRule("prefix", "a"), filterRule("Prefix", "b")), s3err.ErrInvalidArgument},
		{"two suffixes", filterDoc(filterRule("suffix", "a"), filterRule("suffix", "b")), s3err.ErrInvalidArgument},
		{"bad rule name", filterDoc(filterRule("contains", "a")), s3err.ErrInvalidArgument},
		{"long value", filterDoc(filterRule("prefix", strings.Repeat("a", 1025))), s3err.ErrInvalidArgument},
		{"duplicate id", `<NotificationConfiguration>` +
			`<TopicConfiguration><Id>x</Id><Topic>arn:aws:sns:::t</Topic><Event>s3:ObjectCreated:*</Event></TopicConfiguration>` +
			`<QueueConfiguration><Id>x</Id><Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectRemoved:*</Event></QueueConfiguration>` +
			`</NotificationConfiguration>`, s3err.ErrInvalidArgument},
		{"too many", manyQueues(MaxConfigurations + 1), s3err.ErrInvalidArgument},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseConfiguration([]byte(tc.doc))
			var configErr *ConfigError
			require.True(t, errors.As(err, &configErr), "err = %v", err)
			require.Equal(t, tc.code, configErr.Code, configErr.Error())
		})
	}
}

func TestParseConfigurationAllowsTrailingMisc(t *testing.T) {
	doc := queueDoc(`<Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectCreated:*</Event>`) + "\n<!-- note -->\n<?pi x?>\n"
	_, err := ParseConfiguration([]byte(doc))
	require.NoError(t, err)
}

func TestParseConfigurationLimits(t *testing.T) {
	config, err := ParseConfiguration([]byte(manyQueues(MaxConfigurations)))
	require.NoError(t, err)
	require.Len(t, config.Rules, MaxConfigurations)

	config, err = ParseConfiguration([]byte(filterDoc(`<FilterRule><Name>suffix</Name><Value/></FilterRule>`)))
	require.NoError(t, err)
	require.Empty(t, config.Rules[0].Suffix)

	config, err = ParseConfiguration([]byte(filterDoc(filterRule("prefix", strings.Repeat("a", 1024)), filterRule("suffix", ""))))
	require.NoError(t, err)
	require.Len(t, config.Rules[0].Prefix, 1024)

}

func TestParseConfigurationOverlap(t *testing.T) {
	rule := func(dest, events, prefix, suffix string) string {
		var filter string
		if prefix != "" || suffix != "" {
			filter = `<Filter><S3Key>` + filterRule("prefix", prefix) + filterRule("suffix", suffix) + `</S3Key></Filter>`
		}
		return `<QueueConfiguration><Queue>arn:aws:sqs:::` + dest + `</Queue>` + events + filter + `</QueueConfiguration>`
	}
	doc := func(rules ...string) string {
		return `<NotificationConfiguration>` + strings.Join(rules, "") + `</NotificationConfiguration>`
	}
	created, put, removed := `<Event>s3:ObjectCreated:*</Event>`, `<Event>s3:ObjectCreated:Put</Event>`, `<Event>s3:ObjectRemoved:*</Event>`
	cases := []struct {
		name    string
		doc     string
		overlap bool
	}{
		{"same event, no filters", doc(rule("a", created, "", ""), rule("b", created, "", "")), true},
		{"wildcard covers the other", doc(rule("a", created, "", ""), rule("a", put, "", "")), true},
		{"nested prefixes", doc(rule("a", put, "logs/", ""), rule("b", put, "logs/app/", "")), true},
		{"nested suffixes", doc(rule("a", put, "", ".jpg"), rule("b", put, "", "a.jpg")), true},
		{"prefix and suffix rules", doc(rule("a", put, "images/", ""), rule("b", put, "", ".jpg")), true},
		{"shared event in a list", doc(rule("a", removed+put, "", ""), rule("b", created, "", "")), true},
		{"different events", doc(rule("a", created, "", ""), rule("b", removed, "", "")), false},
		{"disjoint prefixes", doc(rule("a", created, "images/", ""), rule("b", created, "logs/", "")), false},
		{"disjoint suffixes", doc(rule("a", created, "", ".jpg"), rule("b", created, "", ".png")), false},
		{"sibling events", doc(rule("a", put, "", ""), rule("b", `<Event>s3:ObjectCreated:Copy</Event>`, "", "")), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseConfiguration([]byte(tc.doc))
			if !tc.overlap {
				require.NoError(t, err)
				return
			}
			var configErr *ConfigError
			require.True(t, errors.As(err, &configErr), "err = %v", err)
			require.Equal(t, s3err.ErrInvalidArgument, configErr.Code)
			require.Contains(t, configErr.Message, "ambiguously defined")
		})
	}
}

func TestParseConfigurationGeneratesMissingIds(t *testing.T) {
	doc := `<NotificationConfiguration>` +
		`<QueueConfiguration><Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectCreated:Put</Event></QueueConfiguration>` +
		`<QueueConfiguration><Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectCreated:Copy</Event></QueueConfiguration>` +
		`<QueueConfiguration><Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectRemoved:*</Event></QueueConfiguration>` +
		`<QueueConfiguration><Id>named</Id><Queue>arn:aws:sqs:::t</Queue><Event>s3:ObjectRestore:*</Event></QueueConfiguration>` +
		`</NotificationConfiguration>`
	first, err := ParseConfiguration([]byte(doc))
	require.NoError(t, err)
	seen := map[string]bool{}
	for _, rule := range first.Rules {
		require.NotEmpty(t, rule.ID)
		require.False(t, seen[rule.ID], "duplicate id %s", rule.ID)
		seen[rule.ID] = true
	}
	require.Equal(t, "named", first.Rules[3].ID)

	again, err := ParseConfiguration([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, first.Rules, again.Rules)

	// A rule keeps its id when another one is added before it.
	reordered := strings.Replace(doc, `<NotificationConfiguration>`, `<NotificationConfiguration>`+
		`<TopicConfiguration><Topic>arn:aws:sns:::u</Topic><Event>s3:ObjectTagging:*</Event></TopicConfiguration>`, 1)
	moved, err := ParseConfiguration([]byte(reordered))
	require.NoError(t, err)
	require.Equal(t, first.Rules[2].ID, moved.Rules[3].ID)
}

func TestValidateDestinations(t *testing.T) {
	reg, err := ParseTargets([]byte(testTargets))
	require.NoError(t, err)

	doc := func(arns ...string) *Configuration {
		var b strings.Builder
		b.WriteString(`<NotificationConfiguration>`)
		for i, arn := range arns {
			fmt.Fprintf(&b, `<QueueConfiguration><Queue>%s</Queue><Event>s3:ObjectCreated:*</Event>`+
				`<Filter><S3Key><FilterRule><Name>prefix</Name><Value>p%d/</Value></FilterRule></S3Key></Filter></QueueConfiguration>`, arn, i)
		}
		b.WriteString(`</NotificationConfiguration>`)
		config, err := ParseConfiguration([]byte(b.String()))
		require.NoError(t, err)
		return config
	}

	require.NoError(t, doc("arn:aws:sqs:::orders", "arn:aws:sns:us-west-2:1:events.raw").ValidateDestinations(reg, "orders-eu"))
	require.NoError(t, doc().ValidateDestinations(nil, "orders-eu"))

	for _, tc := range []struct{ arn, bucket string }{
		{"arn:aws:sqs:::orders", "other"},
		{"arn:aws:sqs:::off", "orders-eu"},
		{"arn:aws:sqs:::nobody", "orders-eu"},
		{"arn:aws:sqs:::missing", "orders-eu"},
	} {
		err := doc("arn:aws:sqs:::events.raw", tc.arn).ValidateDestinations(reg, tc.bucket)
		var configErr *ConfigError
		require.True(t, errors.As(err, &configErr), tc.arn)
		require.Equal(t, s3err.ErrInvalidArgument, configErr.Code)
		require.Contains(t, configErr.Message, tc.arn)
		require.NotContains(t, configErr.Message, "events.raw")
	}

	err = doc("arn:aws:sqs:::orders").ValidateDestinations(nil, "orders-eu")
	require.Error(t, err)
}
