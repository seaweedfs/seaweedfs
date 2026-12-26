package chunkstore

import (
	"context"
	"fmt"
	"path"
	"sort"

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
// 1.2). A READ: it lists the records' directory, names/, and reads each
// record there as a cold open by name does; nothing is written and nothing
// under ids/ is listed. A record that cannot be read fails the listing by
// its name: an image is never silently left out. The answer is what the
// records showed when each was read: an image is permanent in 1.2, so an
// image listed stays one; a volume published after its read is not in it.
func (c *BCatalog) ListPublishedImages(ctx context.Context) ([]PublishedImage, error) {
	names, err := c.listAll(ctx, path.Join(c.base, layout.NamedRecordDir))
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	var out []PublishedImage
	for _, name := range names {
		ref, h, err := c.OpenNamed(ctx, name)
		if err != nil {
			return nil, fmt.Errorf("the record of %q: %w", name, err)
		}
		if h.State == layout.StatePublished {
			out = append(out, PublishedImage{Name: name, ID: ref.ID, Gen: h.Gen, Geometry: ref.geo})
		}
	}
	return out, nil
}
