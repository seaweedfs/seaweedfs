package durable

import (
	"context"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"strings"
	"testing"
)

func TestNewSnapshotNameProviderRefusedBeforeStore(t *testing.T) {
	for _, name := range []string{"", "bad/name", "../x", strings.Repeat("n", 300), ".", ".."} {
		var p *DurableProvider
		_, err := p.SnapshotVolume(context.Background(), "v1", name, layout.SnapshotMeta{})
		var ce *chunkstore.CatalogError
		if !errors.As(err, &ce) || ce.Code != chunkstore.CodeInvalidName {
			t.Fatalf("%q: %v", name, err)
		}
	}
}
