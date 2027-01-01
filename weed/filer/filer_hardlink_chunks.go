package filer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// hardLinkStillHeld reports whether replaced, the entry a write has just
// replaced at its path, was one of several hard links to a file another name
// still reads: replaced carried a hard link, its replacement is not that same
// link, and the file's shared record outlived the drop of replaced's name.
//
// Ask it after the write. The store drops the replaced name's link as part of
// the write, so the shared record is gone exactly when replaced was the last
// link, whatever link count replaced carried when it was read.
func (f *Filer) hardLinkStillHeld(ctx context.Context, replaced, replacement *Entry) bool {
	return replacesHardLink(replaced, replacement) && !f.hardLinkIsOrphaned(ctx, replaced)
}

// replacesHardLink reports whether replacement unlinks a hard-linked
// replaced; the same file written through one of its names does not: the
// store rewrote the shared record, and no name reads what the write left out.
func replacesHardLink(replaced, replacement *Entry) bool {
	if replaced == nil || len(replaced.HardLinkId) == 0 {
		return false
	}
	return replacement == nil || !bytes.Equal(replaced.HardLinkId, replacement.HardLinkId)
}

// KeepHardLinkedChunks takes out of garbage, the chunks a write is about to
// delete, every chunk of replaced's file while another hard link still reads
// it. The chunks come from the shared record, since replaced may be a stale
// row when its lookup could not read the record.
//
// When the record or the manifests cannot be read nothing is deleted: a
// leaked chunk can be collected later, a deleted one that a name still reads
// is lost.
func (f *Filer) KeepHardLinkedChunks(ctx context.Context, replaced, replacement *Entry, garbage []*filer_pb.FileChunk) []*filer_pb.FileChunk {
	if len(garbage) == 0 || !replacesHardLink(replaced, replacement) {
		return garbage
	}
	value, err := f.Store.KvGet(WithKvPath(ctx, replaced.FullPath), replaced.HardLinkId)
	if errors.Is(err, ErrKvNotFound) {
		return garbage
	}
	shared := &Entry{}
	if err == nil {
		err = shared.DecodeAttributesAndChunks(value)
	}
	if err == nil {
		var kept []*filer_pb.FileChunk
		kept, err = withoutChunksOf(ctx, f.MasterClient.GetLookupFileIdFunction(), f.MasterClient, append(shared.GetChunks(), replaced.GetChunks()...), garbage)
		if err == nil {
			return kept
		}
	}
	glog.ErrorfCtx(ctx, "keep %d chunk(s) of %s, which another hard link may still read: %v", len(garbage), replaced.FullPath, err)
	return nil
}

// takeDirectoryOffLink takes the hard link off entry, a directory: it is not
// counted as a name of a file, so it may hold an object only in chunks of its own.
func (f *Filer) takeDirectoryOffLink(ctx context.Context, entry *Entry) error {
	if !entry.IsDirectory() || len(entry.HardLinkId) == 0 {
		return nil
	}
	if len(entry.GetChunks()) > 0 {
		value, err := f.Store.KvGet(WithKvPath(ctx, entry.FullPath), entry.HardLinkId)
		if err != nil && !errors.Is(err, ErrKvNotFound) {
			return fmt.Errorf("read hard link %x of %s: %w", entry.HardLinkId, entry.FullPath, err)
		}
		if err == nil {
			shared := &Entry{}
			if err = shared.DecodeAttributesAndChunks(value); err != nil {
				return err
			}
			// The chunks can be listed in a manifest that only this entry has.
			data, manifests, err := ResolveChunkManifest(ctx, f.MasterClient.GetLookupFileIdFunction(), entry.GetChunks(), 0, math.MaxInt64, f.MasterClient, false)
			if err != nil {
				return fmt.Errorf("read the chunks of %s: %w", entry.FullPath, err)
			}
			all := append(data, manifests...)
			own, err := withoutChunksOf(ctx, f.MasterClient.GetLookupFileIdFunction(), f.MasterClient, shared.GetChunks(), all)
			if err != nil {
				return fmt.Errorf("compare %s with hard link %x: %w", entry.FullPath, entry.HardLinkId, err)
			}
			if len(own) < len(all) {
				return fmt.Errorf("directory %s has chunks of the hard-linked file %x", entry.FullPath, entry.HardLinkId)
			}
		}
	}
	entry.HardLinkId, entry.HardLinkCounter = nil, 0
	return nil
}

// withoutChunksOf returns garbage without chunks, without the manifests among
// them, and without every chunk those manifests list, nested ones included.
func withoutChunksOf(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, invalidator CacheInvalidator, chunks, garbage []*filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
	data, manifests, err := ResolveChunkManifest(ctx, lookupFileIdFn, chunks, 0, math.MaxInt64, invalidator, false)
	if err != nil {
		return nil, err
	}
	return DoMinusChunks(garbage, append(data, manifests...)), nil
}
