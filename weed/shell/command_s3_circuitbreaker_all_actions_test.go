package shell

import (
	"bytes"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"google.golang.org/protobuf/proto"
)

// TestCircuitBreakerShellLimitWithoutActions checks that -type and -values
// without -actions set the limit on every action instead of being dropped.
func TestCircuitBreakerShellLimitWithoutActions(t *testing.T) {
	originalLoadConfig := LoadConfig
	t.Cleanup(func() { LoadConfig = originalLoadConfig })
	LoadConfig = func(commandEnv *CommandEnv, dir string, file string, buf *bytes.Buffer) error {
		return nil
	}

	allActions := func(limitType string, value int64) map[string]int64 {
		actions := make(map[string]int64, len(s3_constants.AllowedActions))
		for _, action := range s3_constants.AllowedActions {
			actions[s3_constants.Concat(action, limitType)] = value
		}
		return actions
	}

	for _, tt := range []struct {
		args string
		want *s3_pb.S3CircuitBreakerConfig
	}{
		{
			args: "-global -type Count -values 500",
			want: &s3_pb.S3CircuitBreakerConfig{
				Global: &s3_pb.S3CircuitBreakerOptions{Enabled: true, Actions: allActions(s3_constants.LimitTypeCount, 500)},
			},
		},
		{
			args: "-buckets x -type MB -values 2",
			want: &s3_pb.S3CircuitBreakerConfig{
				Buckets: map[string]*s3_pb.S3CircuitBreakerOptions{
					"x": {Enabled: true, Actions: allActions(s3_constants.LimitTypeBytes, 2*1024*1024)},
				},
			},
		},
		{
			// Without a limit, -global still only enables the global config.
			args: "-global",
			want: &s3_pb.S3CircuitBreakerConfig{
				Global: &s3_pb.S3CircuitBreakerOptions{Enabled: true},
			},
		},
	} {
		t.Run(tt.args, func(t *testing.T) {
			var out bytes.Buffer
			if err := (&commandS3CircuitBreaker{}).Do(strings.Fields(tt.args), nil, &out); err != nil {
				t.Fatalf("Do(%s): %v", tt.args, err)
			}
			got := &s3_pb.S3CircuitBreakerConfig{}
			if err := filer.ParseS3ConfigurationFromBytes(withoutSimulationNote(out.Bytes()), got); err != nil {
				t.Fatalf("parse output: %v", err)
			}
			if !proto.Equal(got, tt.want) {
				t.Errorf("Do(%s):\ngot  %v\nwant %v", tt.args, got, tt.want)
			}
		})
	}
}

// TestCircuitBreakerShellLimitNeedsTarget checks that a limit without -global
// or -buckets is refused rather than dropped.
func TestCircuitBreakerShellLimitNeedsTarget(t *testing.T) {
	originalLoadConfig := LoadConfig
	t.Cleanup(func() { LoadConfig = originalLoadConfig })
	LoadConfig = func(commandEnv *CommandEnv, dir string, file string, buf *bytes.Buffer) error {
		return nil
	}
	var out bytes.Buffer
	if err := (&commandS3CircuitBreaker{}).Do(strings.Fields("-type Count -values 500"), nil, &out); err == nil {
		t.Errorf("Do(-type Count -values 500) succeeded, want an error naming -global and -buckets")
	}
}
