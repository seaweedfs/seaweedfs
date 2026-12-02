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
	l.samplePrecopy(chunkCutStats{CASNs: 5, CASResult: "ok", UploadedBytes: 16384, PayloadNs: 0}, 1000, 0)
	if len(l.precopySamples) != 1 {
		t.Fatalf("%d samples, want 1", len(l.precopySamples))
	}
	rate := l.precopySamples[0].rate
	if most := 16384 / precopyPayloadClockFloor.Seconds(); rate <= 0 || rate > most {
		t.Fatalf("a sub-resolution upload's rate is %.0f B/s, want above 0 and at most %.0f (its bytes over the clock's resolution)", rate, most)
	}
	l.samplePrecopy(chunkCutStats{CASNs: 5, CASResult: "ok", UploadedBytes: 0, PayloadNs: 0}, 1000, 0)
	if r := l.precopySamples[1].rate; r != 0 {
		t.Fatalf("a round that uploaded nothing gave rate %.0f, want none", r)
	}
	if precopyPayloadClockFloor < time.Microsecond || precopyPayloadClockFloor > 10*time.Millisecond {
		t.Fatalf("the clock floor %s is outside any clock's resolution", precopyPayloadClockFloor)
	}
}

// The payload time sums several intervals (staging, the copy, the upload).
// Three intervals that each ended below the clock's resolution read zero
// although together they took up to three ticks: the rate divides by three
// ticks, never one, so it stays a lower bound. An interval longer than a
// tick counts as measured.
func TestPrecopyRateFloorsEachPayloadInterval(t *testing.T) {
	const bytes = 1 << 20
	var st chunkCutStats
	st.CASNs, st.CASResult, st.UploadedBytes = 5, "ok", bytes
	var floor int64
	for i := 0; i < 3; i++ {
		floor += flooredPayload(0) // a sub-tick interval, read as zero
	}
	l := &chunkLayerImpl{}
	l.samplePrecopy(st, 1000, floor)
	if most := bytes / (3 * precopyPayloadClockFloor).Seconds(); l.precopySamples[0].rate > most+1 {
		t.Fatalf("three sub-tick intervals gave rate %.0f B/s, want at most %.0f (bytes over three ticks)", l.precopySamples[0].rate, most)
	}
	var measured chunkCutStats
	measured.CASNs, measured.CASResult, measured.UploadedBytes = 5, "ok", bytes
	measured.PayloadNs = int64(5 * time.Millisecond)
	l.samplePrecopy(measured, 1000, flooredPayload(measured.PayloadNs))
	if want := bytes / (5 * time.Millisecond).Seconds(); l.precopySamples[1].rate < want-1 || l.precopySamples[1].rate > want+1 {
		t.Fatalf("a measured 5 ms interval gave rate %.0f B/s, want %.0f", l.precopySamples[1].rate, want)
	}
	if measured.PayloadNs != int64(5*time.Millisecond) || st.PayloadNs != 0 {
		t.Fatalf("the reported payload time changed: %d and %d", measured.PayloadNs, st.PayloadNs)
	}
}
