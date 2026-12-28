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

// TestDateTruncOfUTCString checks that a string parsed as UTC is truncated in
// local time, like a timestamp, so truncating the result again leaves it
// unchanged. It must not run in parallel: it changes time.Local.
func TestDateTruncOfUTCString(t *testing.T) {
	saved := time.Local
	t.Cleanup(func() { time.Local = saved })
	time.Local = time.FixedZone("UTC+05:30", 5*3600+30*60)

	engine := NewTestSQLEngine()
	for _, tc := range []struct {
		precision, in string
		want          time.Time
	}{
		// 14:37 UTC is 20:07 local; the hour starts at 20:00 local.
		{"hour", "2023-06-15T14:37:00Z", time.Date(2023, 6, 15, 14, 30, 0, 0, time.UTC)},
		// 20:07 UTC is 01:37 local on June 16; the day starts at 00:00 local.
		{"day", "2023-06-15T20:07:00Z", time.Date(2023, 6, 15, 18, 30, 0, 0, time.UTC)},
	} {
		t.Run(tc.precision, func(t *testing.T) {
			result, err := engine.DateTrunc(tc.precision, &schema_pb.Value{
				Kind: &schema_pb.Value_StringValue{StringValue: tc.in},
			})
			if err != nil {
				t.Fatalf("DateTrunc failed: %v", err)
			}
			got := time.UnixMicro(result.GetTimestampValue().GetTimestampMicros()).UTC()
			if !got.Equal(tc.want) {
				t.Errorf("DATE_TRUNC('%s', '%s') = %v, want %v", tc.precision, tc.in, got, tc.want)
			}
			again, err := engine.DateTrunc(tc.precision, result)
			if err != nil {
				t.Fatalf("DateTrunc failed: %v", err)
			}
			if twice := time.UnixMicro(again.GetTimestampValue().GetTimestampMicros()).UTC(); !twice.Equal(got) {
				t.Errorf("DATE_TRUNC('%s', %v) = %v, want it unchanged", tc.precision, got, twice)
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

// TestDateTruncHourAcrossOffsetChange checks hours in which the zone offset
// changes: the result is the start of the hour under the offset in effect, at
// or before the input, and truncating it again leaves it unchanged. It also
// checks an hour with a zone boundary but no offset change. It must not run
// in parallel: it changes time.Local.
func TestDateTruncHourAcrossOffsetChange(t *testing.T) {
	saved := time.Local
	t.Cleanup(func() { time.Local = saved })
	engine := NewTestSQLEngine()

	for _, tc := range []struct {
		name, zone string
		in, want   time.Time
	}{
		// Lord Howe Island falls back 30 minutes at 02:00 +11:00; the second
		// 01:45 (+10:30) is in the half hour that starts at 01:30 +10:30.
		{"Lord Howe fall-back", "Australia/Lord_Howe", time.Date(2023, 4, 1, 15, 15, 0, 0, time.UTC), time.Date(2023, 4, 1, 15, 0, 0, 0, time.UTC)},
		// Lord Howe springs forward from 02:00 to 02:30 +11:00.
		{"Lord Howe spring-forward", "Australia/Lord_Howe", time.Date(2023, 9, 30, 15, 45, 0, 0, time.UTC), time.Date(2023, 9, 30, 15, 30, 0, 0, time.UTC)},
		// Chatham springs forward from 02:45 to 03:45 +13:45.
		{"Chatham spring-forward", "Pacific/Chatham", time.Date(2023, 9, 23, 14, 5, 0, 0, time.UTC), time.Date(2023, 9, 23, 14, 0, 0, 0, time.UTC)},
		// Monrovia moved from -00:44:30 to GMT at 00:44:30 UTC.
		{"Monrovia seconds offset", "Africa/Monrovia", time.Date(1972, 1, 7, 0, 45, 0, 0, time.UTC), time.Date(1972, 1, 7, 0, 44, 30, 0, time.UTC)},
		// Past its last listed transition, St. John's follows a DST rule, and
		// time zone boundaries also fall at the start of each UTC year, 20:30
		// -03:30, inside the hour that starts at 20:00 with no offset change.
		{"St. John's year boundary", "America/St_Johns", time.Date(2041, 1, 1, 0, 1, 0, 0, time.UTC), time.Date(2040, 12, 31, 23, 30, 0, 0, time.UTC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			zone, err := time.LoadLocation(tc.zone)
			if err != nil {
				t.Skipf("time zone data unavailable: %v", err)
			}
			time.Local = zone
			trunc := func(in time.Time) time.Time {
				result, err := engine.DateTrunc("hour", &schema_pb.Value{
					Kind: &schema_pb.Value_TimestampValue{TimestampValue: &schema_pb.TimestampValue{TimestampMicros: in.UnixMicro()}},
				})
				if err != nil {
					t.Fatalf("DateTrunc failed: %v", err)
				}
				return time.UnixMicro(result.GetTimestampValue().GetTimestampMicros()).In(zone)
			}
			got := trunc(tc.in)
			if !got.Equal(tc.want) {
				t.Errorf("DATE_TRUNC('hour', %v) = %v, want %v", tc.in.In(zone), got, tc.want.In(zone))
			}
			if again := trunc(got); !again.Equal(got) {
				t.Errorf("DATE_TRUNC('hour', %v) = %v, want it unchanged", got, again)
			}
		})
	}
}

// TestDateTruncWhenMidnightIsSkippedOrRepeated checks day and coarser
// truncation on a day whose midnight a DST change skips or repeats: the day
// starts at the change or at the first midnight, and truncating the result
// again leaves it unchanged. It must not run in parallel: it changes time.Local.
func TestDateTruncWhenMidnightIsSkippedOrRepeated(t *testing.T) {
	saved := time.Local
	t.Cleanup(func() { time.Local = saved })
	engine := NewTestSQLEngine()

	for _, tc := range []struct {
		name, zone, precision string
		in, want              time.Time
	}{
		// São Paulo sprang forward from 00:00 to 01:00 -02:00 on 2018-11-04.
		{"Sao Paulo day", "America/Sao_Paulo", "day", time.Date(2018, 11, 4, 12, 0, 0, 0, time.UTC), time.Date(2018, 11, 4, 3, 0, 0, 0, time.UTC)},
		// Havana springs forward from 00:00 to 01:00 -04:00 on 2023-03-12.
		{"Havana day", "America/Havana", "day", time.Date(2023, 3, 12, 15, 0, 0, 0, time.UTC), time.Date(2023, 3, 12, 5, 0, 0, 0, time.UTC)},
		// Asunción sprang forward from 00:00 to 01:00 -03:00 on 2023-10-01.
		{"Asuncion month", "America/Asuncion", "month", time.Date(2023, 10, 15, 15, 0, 0, 0, time.UTC), time.Date(2023, 10, 1, 4, 0, 0, 0, time.UTC)},
		// Santiago springs forward from 00:00 to 01:00 -03:00 on 2023-09-03.
		{"Santiago day", "America/Santiago", "day", time.Date(2023, 9, 3, 15, 0, 0, 0, time.UTC), time.Date(2023, 9, 3, 4, 0, 0, 0, time.UTC)},
		// Beirut springs forward from 00:00 to 01:00 +03:00 on 2023-03-26.
		{"Beirut day", "Asia/Beirut", "day", time.Date(2023, 3, 26, 12, 0, 0, 0, time.UTC), time.Date(2023, 3, 25, 22, 0, 0, 0, time.UTC)},
		// Amman fell back from 01:00 +03:00 to 00:00 +02:00 on 2021-10-29, so
		// the day starts at the first midnight, before either 00:30.
		{"Amman first 00:30", "Asia/Amman", "day", time.Date(2021, 10, 28, 21, 30, 0, 0, time.UTC), time.Date(2021, 10, 28, 21, 0, 0, 0, time.UTC)},
		{"Amman second 00:30", "Asia/Amman", "day", time.Date(2021, 10, 28, 22, 30, 0, 0, time.UTC), time.Date(2021, 10, 28, 21, 0, 0, 0, time.UTC)},
		// Havana falls back from 01:00 -04:00 to 00:00 -05:00 on 2023-11-05.
		{"Havana second 00:30", "America/Havana", "day", time.Date(2023, 11, 5, 5, 30, 0, 0, time.UTC), time.Date(2023, 11, 5, 4, 0, 0, 0, time.UTC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			zone, err := time.LoadLocation(tc.zone)
			if err != nil {
				t.Skipf("time zone data unavailable: %v", err)
			}
			time.Local = zone
			trunc := func(in time.Time) time.Time {
				result, err := engine.DateTrunc(tc.precision, &schema_pb.Value{
					Kind: &schema_pb.Value_TimestampValue{TimestampValue: &schema_pb.TimestampValue{TimestampMicros: in.UnixMicro()}},
				})
				if err != nil {
					t.Fatalf("DateTrunc failed: %v", err)
				}
				return time.UnixMicro(result.GetTimestampValue().GetTimestampMicros()).In(zone)
			}
			got := trunc(tc.in)
			if !got.Equal(tc.want) {
				t.Errorf("DATE_TRUNC('%s', %v) = %v, want %v", tc.precision, tc.in.In(zone), got, tc.want.In(zone))
			}
			if again := trunc(got); !again.Equal(got) {
				t.Errorf("DATE_TRUNC('%s', %v) = %v, want it unchanged", tc.precision, got, again)
			}
		})
	}
}
