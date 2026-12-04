package s3api

import (
	"bytes"
	"context"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stsKeyTestFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu      sync.Mutex
	entries map[string]*filer_pb.Entry
	// createdBehind is stored by the first CreateEntry before it answers
	// "already exists", as if another gateway had won the create.
	createdBehind []byte
	// hiddenLookups is how many lookups after a refused create still miss,
	// as if the winner's key had not yet reached this filer.
	hiddenLookups int
	refused       bool
	creates       int
}

func (f *stsKeyTestFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry, ok := f.entries[req.Directory+"/"+req.Name]
	if f.refused && f.hiddenLookups > 0 {
		f.hiddenLookups--
		ok = false
	}
	if !ok {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
}

func (f *stsKeyTestFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates++
	path := req.Directory + "/" + req.Entry.Name
	if f.createdBehind != nil {
		f.entries[path] = &filer_pb.Entry{Name: req.Entry.Name, Content: f.createdBehind}
		f.createdBehind = nil
	}
	if _, exists := f.entries[path]; exists && req.OExcl {
		f.refused = true
		return &filer_pb.CreateEntryResponse{Error: "entry already exists", ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}, nil
	}
	f.entries[path] = req.Entry
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *stsKeyTestFiler) stored() []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	if entry, ok := f.entries[stsSigningKeyDir+"/"+stsSigningKeyName]; ok {
		return entry.Content
	}
	return nil
}

func startSTSKeyTestFiler(t *testing.T, f *stsKeyTestFiler) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := pb.NewGrpcServer()
	filer_pb.RegisterSeaweedFilerServer(server, f)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)
	host, port, err := net.SplitHostPort(lis.Addr().String())
	require.NoError(t, err)
	grpcPort, err := strconv.Atoi(port)
	require.NoError(t, err)
	return string(pb.NewServerAddress(host, 1, grpcPort))
}

func TestLoadOrCreateSTSSigningKey(t *testing.T) {
	f := &stsKeyTestFiler{entries: map[string]*filer_pb.Entry{}}
	address := startSTSKeyTestFiler(t, f)

	first, err := loadOrCreateSTSSigningKey(address)
	require.NoError(t, err)
	assert.Len(t, first, stsSigningKeySize)
	assert.Equal(t, first, f.stored())

	second, err := loadOrCreateSTSSigningKey(address)
	require.NoError(t, err)
	assert.Equal(t, first, second)
	assert.Equal(t, 1, f.creates)
}

func TestLoadOrCreateSTSSigningKeyLosesCreateRace(t *testing.T) {
	winner := bytes.Repeat([]byte{7}, stsSigningKeySize)
	f := &stsKeyTestFiler{entries: map[string]*filer_pb.Entry{}, createdBehind: winner}
	address := startSTSKeyTestFiler(t, f)

	key, err := loadOrCreateSTSSigningKey(address)
	require.NoError(t, err)
	assert.Equal(t, winner, key)
	assert.Equal(t, winner, f.stored())
}

func TestLoadOrCreateSTSSigningKeyWaitsForWinnersKey(t *testing.T) {
	saved := stsSigningKeyRetryInterval
	stsSigningKeyRetryInterval = time.Millisecond
	t.Cleanup(func() { stsSigningKeyRetryInterval = saved })

	winner := bytes.Repeat([]byte{9}, stsSigningKeySize)
	f := &stsKeyTestFiler{entries: map[string]*filer_pb.Entry{}, createdBehind: winner, hiddenLookups: 3}
	address := startSTSKeyTestFiler(t, f)

	key, err := loadOrCreateSTSSigningKey(address)
	require.NoError(t, err)
	assert.Equal(t, winner, key)
	assert.Equal(t, 0, f.hiddenLookups)
}

func TestLoadOrCreateSTSSigningKeyRefusesUnloadedKEK(t *testing.T) {
	f := &stsKeyTestFiler{entries: map[string]*filer_pb.Entry{
		defaultKEKPath: {Name: SSES3KEKFileName, Content: []byte("wrapped")},
	}}
	address := startSTSKeyTestFiler(t, f)

	_, err := loadOrCreateSTSSigningKey(address)
	require.Error(t, err)
	assert.Nil(t, f.stored())
	assert.Equal(t, 0, f.creates)
}

func TestLoadOrCreateSTSSigningKeyRefusesConfiguredSSEKey(t *testing.T) {
	t.Setenv("WEED_S3_SSE_KEY", "unloaded")
	f := &stsKeyTestFiler{entries: map[string]*filer_pb.Entry{}}
	address := startSTSKeyTestFiler(t, f)

	_, err := loadOrCreateSTSSigningKey(address)
	require.Error(t, err)
	assert.Nil(t, f.stored())
	assert.Equal(t, 0, f.creates)
}

func TestLoadIAMManagerFromConfig_NoFileKeepsSigningKeyOnFiler(t *testing.T) {
	if len(GetSSES3KeyManager().GetMasterKey()) > 0 {
		t.Skip("an SSE-S3 master key takes precedence")
	}
	f := &stsKeyTestFiler{entries: map[string]*filer_pb.Entry{}}
	address := startSTSKeyTestFiler(t, f)

	manager, err := loadIAMManagerFromConfig("", func() string { return address }, func() string { return "" })
	require.NoError(t, err)
	require.NotNil(t, manager.GetSTSService())
	assert.Len(t, f.stored(), stsSigningKeySize)

	_, err = loadIAMManagerFromConfig("", func() string { return address }, func() string { return "" })
	require.NoError(t, err)
	assert.Equal(t, 1, f.creates)
}
