package filer

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

func TestLongPathNeedsItsDirectory(t *testing.T) {
	f, stub := newTestFilerWithStubStore(t)
	ctx := context.Background()
	dir := util.FullPath("/deep" + strings.Repeat("/a", maxPathForNewParents/2))
	create := func(entry *Entry, skipParents bool) error {
		return f.CreateEntry(ctx, entry, nil, false, false, nil, skipParents, f.MaxFilenameLength)
	}
	file := func(name string) *Entry { return &Entry{FullPath: dir.Child(name), Attr: Attr{Mode: 0o644}} }

	require.ErrorIs(t, create(file("child"), false), filer_pb.ErrEntryNameTooLong)
	_, err := f.ReplaceFileForRename(ctx, file("child"), f.MaxFilenameLength)
	require.ErrorIs(t, err, filer_pb.ErrEntryNameTooLong)
	require.ErrorIs(t, f.EnsureParentDirectories(ctx, file("child"), false), filer_pb.ErrEntryNameTooLong)
	for _, p := range []util.FullPath{file("child").FullPath, dir, "/deep"} {
		_, err := stub.FindEntry(ctx, p)
		require.ErrorIs(t, err, filer_pb.ErrNotFound, "nothing is left of a refused create")
	}

	// a directory made step by step, as a mount does, takes files
	require.NoError(t, create(&Entry{FullPath: dir, Attr: Attr{Mode: os.ModeDir | 0o755}}, true))
	require.NoError(t, create(file("child"), false))
	_, err = f.ReplaceFileForRename(ctx, file("child"), f.MaxFilenameLength)
	require.NoError(t, err)
}

func TestLongestPathWithNewParents(t *testing.T) {
	f, stub := newTestFilerWithStubStore(t)
	ctx := context.Background()
	p := util.FullPath("/deep" + strings.Repeat("/a", (maxPathForNewParents-len("/deep"))/2))
	require.NoError(t, f.CreateEntry(ctx, &Entry{FullPath: p, Attr: Attr{Mode: 0o644}}, nil, false, false, nil, false, f.MaxFilenameLength))
	_, err := stub.FindEntry(ctx, "/deep/a/a")
	require.NoError(t, err)
}
