package weed_server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A file is created in the folder where a lookup, an update or a delete with the same
// spelling of the folder finds it.
func TestCreatesCleanTheirFolder(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	file := func() *filer_pb.Entry {
		return &filer_pb.Entry{Name: "new", Attributes: raceFileAttributes(), Content: []byte("text")}
	}
	creates := map[string]func(ctx context.Context, client filer_pb.SeaweedFilerClient, from, folder string) error{
		"create": func(ctx context.Context, client filer_pb.SeaweedFilerClient, _, folder string) error {
			return filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{Directory: folder, Entry: file()})
		},
		"exclusive create": func(ctx context.Context, client filer_pb.SeaweedFilerClient, _, folder string) error {
			return filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{Directory: folder, Entry: file(), OExcl: true})
		},
		"transaction": func(ctx context.Context, client filer_pb.SeaweedFilerClient, _, folder string) error {
			resp, err := client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{LockKey: path.Clean(folder) + "/new", Mutations: []*filer_pb.ObjectMutation{
				{Type: filer_pb.ObjectMutation_PUT, Directory: folder, Entry: file()},
			}})
			if err == nil && resp.Error != "" {
				err = errors.New(resp.Error)
			}
			return err
		},
		"append": func(ctx context.Context, client filer_pb.SeaweedFilerClient, _, folder string) error {
			_, err := client.AppendToEntry(ctx, &filer_pb.AppendToEntryRequest{Directory: folder, EntryName: "new", Chunks: raceChunk("3,0100000001")})
			return err
		},
		"link": func(ctx context.Context, client filer_pb.SeaweedFilerClient, from, folder string) error {
			resp, err := client.LinkEntry(ctx, &filer_pb.LinkEntryRequest{OldDirectory: from, OldName: "x", Inode: 77, NewDirectory: folder, NewName: "new"})
			if err == nil && resp.GetCreated().GetError() != "" {
				err = errors.New(resp.Created.Error)
			}
			return err
		},
		"rename": func(ctx context.Context, client filer_pb.SeaweedFilerClient, from, folder string) error {
			_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: from, OldName: "x", NewDirectory: folder, NewName: "new"})
			return err
		},
		"stream rename": func(ctx context.Context, client filer_pb.SeaweedFilerClient, from, folder string) error {
			stream, err := client.StreamRenameEntry(ctx, &filer_pb.StreamRenameEntryRequest{OldDirectory: from, OldName: "x", NewDirectory: folder, NewName: "new"})
			for err == nil {
				_, err = stream.Recv()
			}
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		},
	}
	for name, create := range creates {
		for spelling, cleaned := range map[string]bool{"%s/": true, "%s//": true, "/%s": true, "%s//sub": true, "%s/./sub": false, "%s/sub/..": false} {
			t.Run(name+" in "+spelling, func(t *testing.T) {
				r := h.newFile(77)
				folder := fmt.Sprintf(spelling, r.dir)
				var listed []string
				err := r.call(h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
					if err := create(ctx, client, r.dir, folder); err != nil {
						return err
					}
					found, err := client.LookupDirectoryEntry(ctx, &filer_pb.LookupDirectoryEntryRequest{Directory: folder, Name: "new"})
					require.NoError(t, err)
					require.Equal(t, "new", found.Entry.Name)
					return filer_pb.SeaweedList(ctx, client, path.Clean(folder), "new", func(entry *filer_pb.Entry, _ bool) error {
						listed = append(listed, entry.Name)
						return nil
					}, "", false, 2)
				})
				if !cleaned {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				require.Equal(t, []string{"new"}, listed)
			})
		}
	}
}

// The mutations of one transaction name the same entry, however the folder is written.
func TestTransactionMutationsShareTheCleanFolder(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newFile(77)
	err := r.call(h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		folder := r.dir + "//sub"
		resp, err := client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{LockKey: r.dir + "/sub/new", Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_PUT, Directory: folder, Entry: &filer_pb.Entry{Name: "new", Attributes: raceFileAttributes(), Content: []byte("text")}},
			{Type: filer_pb.ObjectMutation_DELETE, Directory: folder, Name: "new"},
		}})
		require.NoError(t, err)
		require.Empty(t, resp.Error)

		// So do its conditions.
		ifAbsent := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}}}
		put := func(key string) *filer_pb.ObjectMutation {
			return &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: key, Entry: &filer_pb.Entry{Name: "kept", Attributes: raceFileAttributes(), Content: []byte("text")}}
		}
		guarded := put(folder)
		guarded.Condition, guarded.ConditionKey = ifAbsent, folder+"/kept"
		for i, req := range []*filer_pb.ObjectTransactionRequest{
			{LockKey: folder + "/kept", Mutations: []*filer_pb.ObjectMutation{put(folder)}},
			{LockKey: folder + "/kept", Condition: ifAbsent, Mutations: []*filer_pb.ObjectMutation{put(folder)}},
			{LockKey: r.dir + "/sub/kept", Condition: ifAbsent, ConditionKey: folder + "/kept", Mutations: []*filer_pb.ObjectMutation{put(folder)}},
			{LockKey: r.dir + "/sub/kept", Mutations: []*filer_pb.ObjectMutation{guarded}},
		} {
			resp, err := client.ObjectTransaction(ctx, req)
			require.NoError(t, err)
			require.Equal(t, i > 0, resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED, "%d: %v", i, resp)
		}

		// And the folder that a recompute scans.
		for _, file := range []*filer_pb.CreateEntryRequest{
			{Directory: r.dir + "/sub", Entry: &filer_pb.Entry{Name: "obj.versions", IsDirectory: true, Attributes: raceFileAttributes()}},
			{Directory: r.dir + "/sub/obj.versions", Entry: &filer_pb.Entry{Name: "v_1", Attributes: raceFileAttributes(), Extended: map[string][]byte{"vid": []byte("1")}}},
		} {
			require.NoError(t, filer_pb.CreateEntry(ctx, client, file))
		}
		resp, err = client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{LockKey: folder + "/obj", Mutations: []*filer_pb.ObjectMutation{{
			Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: folder, Name: "obj.versions",
			Recompute: &filer_pb.Recompute{ScanDir: folder + "/obj.versions", Descending: true, CopyExtended: map[string]string{"latest-vid": "vid"}},
		}}})
		require.NoError(t, err)
		require.Empty(t, resp.Error)
		pointer, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: r.dir + "/sub", Name: "obj.versions"})
		require.NoError(t, err)
		require.Equal(t, "1", string(pointer.Entry.Extended["latest-vid"]))

		_, err = filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: r.dir + "/sub", Name: "new"})
		return err
	})
	require.ErrorIs(t, err, filer_pb.ErrNotFound)
}
