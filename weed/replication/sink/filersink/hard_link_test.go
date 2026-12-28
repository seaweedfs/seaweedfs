package filersink

import (
	"bytes"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
)

func sinkBetween(from, to string) *FilerSink {
	return &FilerSink{filerSource: &source.FilerSource{Dir: from}, dir: to}
}

func TestTargetLinkId(t *testing.T) {
	id := filer.NewHardLinkId()
	if got := sinkBetween("/data", "/data/").targetLinkId(id); !bytes.Equal(got, id) {
		t.Errorf("at the same path: %x, want %x", got, id)
	}
	there := sinkBetween("/data", "/copy").targetLinkId(id)
	if bytes.Equal(there, id) || !filer.IsHardLinkId(there) {
		t.Errorf("in another directory: %x for %x", there, id)
	}
	if other := sinkBetween("/data", "/copy2").targetLinkId(id); bytes.Equal(other, there) {
		t.Errorf("two copies share %x", other)
	}
	if back := sinkBetween("/copy", "/data").targetLinkId(there); !bytes.Equal(back, id) {
		t.Errorf("synced back: %x, want %x", back, id)
	}
	on := sinkBetween("/copy", "/third").targetLinkId(there)
	if back := sinkBetween("/third", "/data").targetLinkId(on); !bytes.Equal(back, id) {
		t.Errorf("around three clusters: %x, want %x", back, id)
	}
	dated := sinkBetween("/data", "/data")
	dated.isIncremental = true
	if got := dated.targetLinkId(id); got != nil {
		t.Errorf("dated copies share %x", got)
	}
}
