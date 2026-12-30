package chunkstore

import (
	"context"
	"fmt"
	"path"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// namedListPage is the number of names one listing request asks for.
const namedListPage = 1000

// NamedRow is one name under names/ as its record showed it. Err is set when
// the entry at the name cannot be read as a record: then only Name is.
type NamedRow struct {
	Name     string
	ID       layout.VolumeID
	Gen      uint64
	State    string
	Holder   string
	Geometry layout.Geometry
	Head     layout.Head
	Err      error
}

// ListNamed returns the named volumes after the name after, in name order: at
// most limit rows that keep wants (nil: all), and in next the name to go on
// after, empty at the end. A row that cannot be read is always returned, with
// its Err, whatever keep says. A READ of names/ alone: the records come with
// the listing, none is read by itself, nothing is written. Each row is what
// its record showed when its page was read.
func (c *BCatalog) ListNamed(ctx context.Context, after string, limit int, keep func(NamedRow) bool) (rows []NamedRow, next string, err error) {
	if limit < 1 {
		return nil, "", fmt.Errorf("chunkstore: a list of %d names", limit)
	}
	err = c.eachNamed(ctx, after, func(r NamedRow) bool {
		if r.Err == nil && keep != nil && !keep(r) {
			return true
		}
		if len(rows) == limit { // one more row is there: go on after the last one returned
			next = rows[limit-1].Name
			return false
		}
		rows = append(rows, r)
		return true
	})
	if err != nil {
		return nil, "", err
	}
	return rows, next, nil
}

// eachNamed calls row for every name after the name after, in name order,
// until row says false.
func (c *BCatalog) eachNamed(ctx context.Context, after string, row func(NamedRow) bool) error {
	dir := path.Join(c.base, layout.NamedRecordDir)
	for {
		es, err := c.f.ListEntries(ctx, dir, "", after, namedListPage)
		if err != nil {
			return err
		}
		for _, e := range es {
			if !row(namedRow(e)) {
				return nil
			}
		}
		if len(es) < namedListPage {
			return nil
		}
		if after, err = nextPageAfter(dir, after, es); err != nil {
			return err
		}
	}
}

// namedRow reads a listed entry as OpenNamed reads a looked-up one.
func namedRow(e *filerpb.Entry) NamedRow {
	if _, err := layout.NamedRecordEntry(e.Name); err != nil {
		return NamedRow{Name: e.Name, Err: err}
	}
	h, opened, err := decodeNamedHeadEntry(e, nil)
	if err != nil {
		return NamedRow{Name: e.Name, Err: err}
	}
	return NamedRow{Name: e.Name, ID: opened.ID, Gen: h.Gen, State: h.State, Holder: h.Holder, Geometry: opened.Geometry, Head: h}
}
