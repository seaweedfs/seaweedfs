package s3notification

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const testTargets = `{
  "targets": [
    {"name": "orders", "type": "webhook", "enabled": true, "endpoint": "https://hooks.internal/orders",
     "bearer_token": "s3cr3t-token", "allowed_buckets": ["orders-*", "audit"]},
    {"name": "events.raw", "type": "topic", "enabled": true, "allowed_buckets": ["*"]},
    {"name": "off", "type": "topic", "enabled": false, "allowed_buckets": ["*"]},
    {"name": "nobody", "type": "topic", "enabled": true},
    {"name": "k", "type": "kafka", "enabled": true, "hosts": ["k1:9092"], "topic": "t",
     "sasl_enabled": true, "sasl_password": "pw", "allowed_buckets": ["*"]},
    {"name": "sqs", "type": "aws_sqs", "region": "us-east-1", "sqs_queue_name": "q", "aws_access_key_id": "k", "aws_secret_access_key": "x"},
    {"name": "gcp", "type": "google_pub_sub", "project_id": "p", "topic": "t"},
    {"name": "cdk", "type": "pubsub", "topic_url": "mem://topic"}
  ]
}`

func TestParseTargets(t *testing.T) {
	reg, err := ParseTargets([]byte(testTargets))
	require.NoError(t, err)
	require.Equal(t, []string{"orders", "events.raw", "off", "nobody", "k", "sqs", "gcp", "cdk"}, reg.Names())

	orders, ok := reg.Lookup("orders")
	require.True(t, ok)
	require.Equal(t, TargetTypeWebhook, orders.Type)
	require.Equal(t, "s3cr3t-token", orders.BearerToken)
	require.Equal(t, "notify-orders", orders.TopicName())

	k, _ := reg.Lookup("k")
	require.Equal(t, []string{"k1:9092"}, k.Hosts)
	require.True(t, k.SASLEnabled)
}

func TestRegistryResolve(t *testing.T) {
	reg, err := ParseTargets([]byte(testTargets))
	require.NoError(t, err)

	cases := []struct {
		target, bucket string
		want           bool
	}{
		{"orders", "orders-eu", true},
		{"orders", "audit", true},
		{"orders", "orders", false},
		{"orders", "audit2", false},
		{"events.raw", "anything", true},
		{"off", "anything", false},
		{"nobody", "anything", false},
		{"missing", "anything", false},
	}
	for _, tc := range cases {
		_, got := reg.Resolve(tc.target, tc.bucket)
		require.Equal(t, tc.want, got, "%s for %s", tc.target, tc.bucket)
	}

	var none *Registry
	_, ok := none.Resolve("orders", "orders-eu")
	require.False(t, ok)
	require.Empty(t, none.Names())
}

func TestParseTargetsEmpty(t *testing.T) {
	for _, content := range []string{"", "  \n", `{}`, `{"targets": []}`} {
		reg, err := ParseTargets([]byte(content))
		require.NoError(t, err, content)
		require.Empty(t, reg.Names())
	}
}

func TestParseTargetsRejects(t *testing.T) {
	cases := map[string]string{
		"duplicate name":      `{"targets":[{"name":"a","type":"topic"},{"name":"a","type":"topic"}]}`,
		"unknown type":        `{"targets":[{"name":"a","type":"lambda"}]}`,
		"missing type":        `{"targets":[{"name":"a"}]}`,
		"empty name":          `{"targets":[{"name":"","type":"topic"}]}`,
		"name with colon":     `{"targets":[{"name":"a:b","type":"topic"}]}`,
		"name with slash":     `{"targets":[{"name":"a/b","type":"topic"}]}`,
		"name too long":       `{"targets":[{"name":"` + strings.Repeat("a", 65) + `","type":"topic"}]}`,
		"unknown field":       `{"targets":[{"name":"a","type":"topic","endpoints":"x"}]}`,
		"unknown top field":   `{"target":[]}`,
		"null target":         `{"targets":[null]}`,
		"webhook no endpoint": `{"targets":[{"name":"a","type":"webhook"}]}`,
		"webhook bad scheme":  `{"targets":[{"name":"a","type":"webhook","endpoint":"ftp://h/x"}]}`,
		"webhook no host":     `{"targets":[{"name":"a","type":"webhook","endpoint":"https:///x"}]}`,
		"kafka no hosts":      `{"targets":[{"name":"a","type":"kafka","topic":"t"}]}`,
		"kafka no topic":      `{"targets":[{"name":"a","type":"kafka","hosts":["h"]}]}`,
		"kafka bad mechanism": `{"targets":[{"name":"a","type":"kafka","hosts":["h"],"topic":"t","sasl_enabled":true,"sasl_mechanism":"GSSAPI"}]}`,
		"kafka cert no key":   `{"targets":[{"name":"a","type":"kafka","hosts":["h"],"topic":"t","tls_enabled":true,"tls_client_cert":"/c.pem"}]}`,
		"sqs no region":       `{"targets":[{"name":"a","type":"aws_sqs","sqs_queue_name":"q"}]}`,
		"sqs no queue":        `{"targets":[{"name":"a","type":"aws_sqs","region":"r"}]}`,
		"sqs bad endpoint":    `{"targets":[{"name":"a","type":"aws_sqs","region":"r","sqs_queue_name":"q","endpoint":"mq:9324"}]}`,
		"sqs key no secret":   `{"targets":[{"name":"a","type":"aws_sqs","region":"r","sqs_queue_name":"q","aws_access_key_id":"k"}]}`,
		"sqs secret no key":   `{"targets":[{"name":"a","type":"aws_sqs","region":"r","sqs_queue_name":"q","aws_secret_access_key":"s"}]}`,
		"gcp no project":      `{"targets":[{"name":"a","type":"google_pub_sub","topic":"t"}]}`,
		"gcp no topic":        `{"targets":[{"name":"a","type":"google_pub_sub","project_id":"p"}]}`,
		"pubsub no url":       `{"targets":[{"name":"a","type":"pubsub"}]}`,
		"not json":            `targets: []`,
		"trailing data":       `{"targets":[]} {}`,
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParseTargets([]byte(content))
			require.Error(t, err)
		})
	}
}

func TestParseTargetsErrorsOmitSecrets(t *testing.T) {
	const token = "very-secret-token-value"
	cases := []string{
		`{"targets":[{"name":"a","type":"webhook","bearer_token":"` + token + `"}]}`,
		`{"targets":[{"name":"a","type":"webhook","endpoint":"ftp://x","bearer_token":"` + token + `"}]}`,
		`{"targets":[{"name":"a","type":"bogus","bearer_token":"` + token + `"}]}`,
		`{"targets":[{"name":"a","type":"aws_sqs","aws_secret_access_key":"` + token + `"}]}`,
		`{"targets":[{"name":"a","type":"webhook","bearer_token":["` + token + `"]}]}`,
		`{"targets":[{"name":"a","type":"webhook","bearer_token":"` + token + `"`,
	}
	for _, content := range cases {
		_, err := ParseTargets([]byte(content))
		require.Error(t, err)
		require.NotContains(t, err.Error(), token)
	}
}
