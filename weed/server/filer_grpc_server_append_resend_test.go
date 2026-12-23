package weed_server

import (
	"context"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A mount sends an append again when its reply was lost. The filer may have
// stored it: its chunks are not added twice, and those that are new since go
// behind them.
func TestAppendThatIsSentAgainIsStoredOnce(t *testing.T) {
	fs, store := newAppendConditionServer(t, false)
	send := func(ids ...string) *filer_pb.AppendToEntryResponse {
		t.Helper()
		var chunks []*filer_pb.FileChunk
		for i, id := range ids {
			chunks = append(chunks, &filer_pb.FileChunk{FileId: id, Offset: int64(i) * 10, Size: 10})
		}
		resp, err := fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{
			Directory: "/data", EntryName: "app.log", Chunks: chunks, MustExist: true, ExpectedInode: 5})
		if err != nil || !resp.GetConditionsChecked() {
			t.Fatalf("append %v: %v, %v", ids, resp, err)
		}
		return resp
	}
	const a, b, c, d = "3,01637037d6", "3,02637037d6", "3,03637037d6", "3,04637037d6"
	for _, step := range []struct {
		name string
		send []string
		want []string
	}{
		{"an append", []string{a, b}, []string{a, b}},
		{"the same again", []string{a, b}, []string{a, b}},
		{"again, with a record written since", []string{a, b, c}, []string{a, b, c}},
		// Taking a chunk out of the middle would move what follows it.
		{"chunks that are there, but not first", []string{d, a}, []string{a, b, c, d, a}},
	} {
		resp := send(step.send...)
		if got := storedChunks(t, store); !slices.Equal(got, append([]string{"2,0b02"}, step.want...)) {
			t.Fatalf("%s: stored %v, want %v after 2,0b02", step.name, got, step.want)
		}
		// A filer that forwarded the append waits for this position.
		if resp.GetLogTsNs() == 0 {
			t.Fatalf("%s: the reply has no log position", step.name)
		}
	}
}

func TestFilerAdvertisesAppendResend(t *testing.T) {
	resp, err := newCheckWithMasterFilerServer().GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(resp.GetCapabilities(), filer_pb.CapabilityAppendResend) {
		t.Fatalf("capabilities %v lack %q", resp.GetCapabilities(), filer_pb.CapabilityAppendResend)
	}
}
