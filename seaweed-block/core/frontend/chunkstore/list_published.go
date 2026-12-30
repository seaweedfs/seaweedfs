package chunkstore

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// PublishedImage is one published image, as its record shows it.
type PublishedImage struct {
	Name     string
	ID       layout.VolumeID
	Gen      uint64
	Geometry layout.Geometry
}

// ListPublishedImages returns the published images, in name order (Block
// 1.2). A READ of the records' directory, names/, by eachNamed: nothing is
// written and nothing under ids/ is listed. A record that cannot be read fails
// the listing by its name: an image is never silently left out. The answer is
// what the records showed when each was read: an image is permanent in 1.2, so
// an image listed stays one; a volume published after its read is not in it.
func (c *BCatalog) ListPublishedImages(ctx context.Context) ([]PublishedImage, error) {
	var out []PublishedImage
	var bad error
	err := c.eachNamed(ctx, "", func(r NamedRow) bool {
		if r.Err != nil {
			bad = fmt.Errorf("the record of %q: %w", r.Name, r.Err)
			return false
		}
		if r.State == layout.StatePublished {
			out = append(out, PublishedImage{Name: r.Name, ID: r.ID, Gen: r.Gen, Geometry: r.Geometry})
		}
		return true
	})
	if err == nil {
		err = bad
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}
