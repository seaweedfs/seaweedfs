package engine

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// TestDateTruncHourInHalfHourZone checks that DATE_TRUNC('hour') returns the
// start of the local hour in zones whose offset is not a whole number of hours.
// It must not run in parallel: it changes time.Local.
func TestDateTruncHourInHalfHourZone(t *testing.T) {
	saved := time.Local
	t.Cleanup(func() { time.Local = saved })

	engine := NewTestSQLEngine()
	for _, zone := range []*time.Location{
		time.FixedZone("UTC+05:30", 5*3600+30*60),
		time.FixedZone("UTC+05:45", 5*3600+45*60),
		time.FixedZone("UTC-03:30", -(3*3600 + 30*60)),
	} {
		t.Run(zone.String(), func(t *testing.T) {
			time.Local = zone
			in := time.Date(2023, 6, 15, 14, 37, 45, 123456000, zone)
			result, err := engine.DateTrunc("hour", &schema_pb.Value{
				Kind: &schema_pb.Value_TimestampValue{TimestampValue: &schema_pb.TimestampValue{TimestampMicros: in.UnixMicro()}},
			})
			if err != nil {
				t.Fatalf("DateTrunc failed: %v", err)
			}
			got := time.UnixMicro(result.GetTimestampValue().GetTimestampMicros()).In(zone)
			want := time.Date(2023, 6, 15, 14, 0, 0, 0, zone)
			if !got.Equal(want) {
				t.Errorf("DATE_TRUNC('hour', %v) = %v, want %v", in, got, want)
			}
		})
	}
}

// TestDateTruncHourKeepsRepeatedHour checks the second 01:xx hour of a DST
// fall-back truncates to its own start, not to the first 01:00. It must not
// run in parallel: it changes time.Local.
func TestDateTruncHourKeepsRepeatedHour(t *testing.T) {
	zone, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skipf("time zone data unavailable: %v", err)
	}
	saved := time.Local
	t.Cleanup(func() { time.Local = saved })
	time.Local = zone

	engine := NewTestSQLEngine()
	// 2023-11-05 01:30 EST (UTC-5) is the second 01:30 of that night.
	in := time.Date(2023, 11, 5, 6, 30, 0, 0, time.UTC)
	result, err := engine.DateTrunc("hour", &schema_pb.Value{
		Kind: &schema_pb.Value_TimestampValue{TimestampValue: &schema_pb.TimestampValue{TimestampMicros: in.UnixMicro()}},
	})
	if err != nil {
		t.Fatalf("DateTrunc failed: %v", err)
	}
	got := time.UnixMicro(result.GetTimestampValue().GetTimestampMicros()).UTC()
	want := time.Date(2023, 11, 5, 6, 0, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Errorf("DATE_TRUNC('hour', %v) = %v, want %v", in, got, want)
	}
}
