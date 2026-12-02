package storage

import (
	"testing"
	"time"
)

// A round that uploaded bytes in less time than the clock resolves (its
// payload time reads zero) is still a rate sample: its rate is taken at the
// clock's resolution, a lower bound, never missing and never infinite. A
// round that uploaded nothing gives no rate, as before.
func TestPrecopyRateSampleAtTheClocksResolution(t *testing.T) {
	l := &chunkLayerImpl{}
	l.samplePrecopy(chunkCutStats{CASNs: 5, CASResult: "ok", UploadedBytes: 16384, PayloadNs: 0}, 1000)
	if len(l.precopySamples) != 1 {
		t.Fatalf("%d samples, want 1", len(l.precopySamples))
	}
	rate := l.precopySamples[0].rate
	if most := 16384 / precopyPayloadClockFloor.Seconds(); rate <= 0 || rate > most {
		t.Fatalf("a sub-resolution upload's rate is %.0f B/s, want above 0 and at most %.0f (its bytes over the clock's resolution)", rate, most)
	}
	l.samplePrecopy(chunkCutStats{CASNs: 5, CASResult: "ok", UploadedBytes: 0, PayloadNs: 0}, 1000)
	if r := l.precopySamples[1].rate; r != 0 {
		t.Fatalf("a round that uploaded nothing gave rate %.0f, want none", r)
	}
	if precopyPayloadClockFloor < time.Microsecond || precopyPayloadClockFloor > 10*time.Millisecond {
		t.Fatalf("the clock floor %s is outside any clock's resolution", precopyPayloadClockFloor)
	}
}
