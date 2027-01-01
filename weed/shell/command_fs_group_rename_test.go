package shell

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

type kvFilerServer struct {
	stubFilerServer
	mu sync.Mutex
	kv map[string]string
}

func (s *kvFilerServer) KvPut(_ context.Context, req *filer_pb.KvPutRequest) (*filer_pb.KvPutResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kv[string(req.Key)] = string(req.Value)
	return &filer_pb.KvPutResponse{}, nil
}

func (s *kvFilerServer) group() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.kv[filer.FilerStoreGroup]
}

func TestFsGroupRename(t *testing.T) {
	unnamed, west := &kvFilerServer{kv: map[string]string{}}, &kvFilerServer{kv: map[string]string{}}
	master := &filerGroupMaster{filers: map[string]string{
		"":     string(startFiler(t, unnamed)),
		"west": string(startFiler(t, west)),
	}}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 3*time.Second)
	defer cancel()
	env.SetNoLock(true)
	run := func(args ...string) error {
		return (&commandFsGroupRename{}).Do(args, env, &bytes.Buffer{})
	}

	require.ErrorContains(t, run("-apply"), "-to")
	require.NoError(t, run("-to=east"))
	require.Empty(t, unnamed.group(), "changed without -apply")
	require.ErrorContains(t, run("-to=west", "-apply"), "-join")
	require.Empty(t, unnamed.group())
	require.NoError(t, run("-to=east", "-apply"))
	require.Equal(t, `"east"`, unnamed.group())
	require.NoError(t, run("-to=", "-apply"))
	require.Equal(t, `""`, unnamed.group())
	require.NoError(t, run("-to=west", "-join", "-apply"))
	require.Equal(t, `"west"`, unnamed.group())
	require.Empty(t, west.group(), "a filer of another group is left alone")
}
