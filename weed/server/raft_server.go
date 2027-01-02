package weed_server

import (
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"os"
	"path"
	"sort"
	"sync"
	"time"

	transport "github.com/Jille/raft-grpc-transport"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"

	"github.com/seaweedfs/seaweedfs/weed/pb"

	hashicorpRaft "github.com/hashicorp/raft"
	"github.com/seaweedfs/raft"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

type RaftServerOption struct {
	GrpcDialOption    grpc.DialOption
	Peers             map[string]pb.ServerAddress
	ServerAddr        pb.ServerAddress
	DataDir           string
	Topo              *topology.Topology
	RaftResumeState   bool
	SingleMaster      bool
	HeartbeatInterval time.Duration
	ElectionTimeout   time.Duration
}

type RaftServer struct {
	peers            map[string]pb.ServerAddress // initial peers to join with
	raftServer       raft.Server
	RaftHashicorp    *hashicorpRaft.Raft
	TransportManager *transport.Manager
	dataDir          string
	serverAddr       pb.ServerAddress
	topo             *topology.Topology
	forgetsState     bool // on a restart
	*raft.GrpcServer
}

type StateMachine struct {
	raft.StateMachine
	topo *topology.Topology
}

var _ hashicorpRaft.FSM = &StateMachine{}

func (s StateMachine) Save() ([]byte, error) {
	state := topology.MaxVolumeIdCommand{
		MaxVolumeId: s.topo.GetMaxVolumeId(),
		TopologyId:  s.topo.GetTopologyId(),
		StartedAt:   s.topo.GetStartedAt(),
	}
	if frozen, frozenAt := s.topo.GrowthFreezeState(); frozen {
		state.GrowthFrozen = new(bool)
		*state.GrowthFrozen = true
		state.GrowthFrozenAt = frozenAt
	}
	state.FileIdCeiling = s.topo.FileIdCeiling()
	state.BucketShards = s.topo.BucketShards.Table()
	state.BucketNames = s.topo.BucketNames.Table()
	glog.V(1).Infof("Save raft state %+v", state)
	return json.Marshal(state)
}

func (s StateMachine) Recovery(data []byte) error {
	state := topology.MaxVolumeIdCommand{}
	err := json.Unmarshal(data, &state)
	if err != nil {
		return err
	}
	glog.V(1).Infof("Recovery raft state %+v", state)
	s.topo.UpAdjustMaxVolumeId(state.MaxVolumeId)
	if state.TopologyId != "" {
		s.topo.SetTopologyId(state.TopologyId)
		glog.V(0).Infof("Recovered TopologyId: %s", state.TopologyId)
	}
	if state.GrowthFrozen != nil {
		s.topo.SetGrowthFrozen(*state.GrowthFrozen, state.GrowthFrozenAt, state.GrowthUnfreezeFor)
	}
	s.topo.SetStartedAt(state.StartedAt)
	s.topo.RaiseFileIdCeiling(state.FileIdCeiling, "")
	s.topo.BucketShards.Restore(state.BucketShards)
	s.topo.BucketNames.Restore(state.BucketNames)
	if err := s.topo.PersistMaxVolumeId(state.MaxVolumeId); err != nil {
		glog.Warningf("persist max volume id %d: %v", state.MaxVolumeId, err)
	}
	return nil
}

func (s *StateMachine) Apply(l *hashicorpRaft.Log) interface{} {
	before := s.topo.GetMaxVolumeId()
	state := topology.MaxVolumeIdCommand{}
	err := json.Unmarshal(l.Data, &state)
	if err != nil {
		return err
	}
	s.topo.UpAdjustMaxVolumeId(state.MaxVolumeId)
	if state.TopologyId != "" {
		prevTopologyId := s.topo.GetTopologyId()
		s.topo.SetTopologyId(state.TopologyId)
		// Log when recovering TopologyId from Raft log replay, or setting it for the first time.
		if prevTopologyId == "" {
			glog.V(0).Infof("Set TopologyId from raft log: %s", state.TopologyId)
		}
	}
	if state.GrowthFrozen != nil {
		s.topo.SetGrowthFrozen(*state.GrowthFrozen, state.GrowthFrozenAt, state.GrowthUnfreezeFor)
	}
	s.topo.SetStartedAt(state.StartedAt)
	s.topo.RaiseFileIdCeiling(state.FileIdCeiling, state.FileIdCeilingBy)
	s.topo.BucketShards.Apply(&state)
	s.topo.BucketNames.Apply(state.BucketNamesChange)
	if err := s.topo.PersistMaxVolumeId(state.MaxVolumeId); err != nil {
		glog.Warningf("persist max volume id %d: %v", state.MaxVolumeId, err)
	}

	glog.V(1).Infoln("max volume id", before, "==>", s.topo.GetMaxVolumeId())
	return nil
}

func (s *StateMachine) Snapshot() (hashicorpRaft.FSMSnapshot, error) {
	frozen, frozenAt := s.topo.GrowthFreezeState()
	state := &topology.MaxVolumeIdCommand{
		MaxVolumeId:    s.topo.GetMaxVolumeId(),
		TopologyId:     s.topo.GetTopologyId(),
		GrowthFrozen:   &frozen,
		GrowthFrozenAt: frozenAt,
		StartedAt:      s.topo.GetStartedAt(),
	}
	state.FileIdCeiling = s.topo.FileIdCeiling()
	state.BucketShards = s.topo.BucketShards.Table()
	state.BucketNames = s.topo.BucketNames.Table()
	return state, nil
}

func (s *StateMachine) Restore(r io.ReadCloser) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if err := s.Recovery(b); err != nil {
		return err
	}
	return nil
}

var registerMaxVolumeIdCommandOnce sync.Once

func registerMaxVolumeIdCommand() {
	registerMaxVolumeIdCommandOnce.Do(func() {
		raft.RegisterCommand(&topology.MaxVolumeIdCommand{})
	})
}

func NewRaftServer(option *RaftServerOption) (*RaftServer, error) {
	s := &RaftServer{
		peers:      option.Peers,
		serverAddr: option.ServerAddr,
		dataDir:    option.DataDir,
		topo:       option.Topo,
	}

	if glog.V(4) {
		raft.SetLogLevel(2)
	}

	registerMaxVolumeIdCommand()

	var err error
	// gRPC backs off for up to two minutes between dials of a peer that is
	// down, far longer than the election timeout the peer has once it is back
	// up to hear from the leader. Dial raft peers every few seconds.
	transporter := &topology.RaftTransporter{Transporter: raft.NewGrpcTransporter(option.GrpcDialOption, grpc.WithConnectParams(grpc.ConnectParams{
		Backoff:           backoff.Config{BaseDelay: time.Second, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 3 * time.Second},
		MinConnectTimeout: 5 * time.Second,
	}))}
	glog.V(0).Infof("Starting RaftServer with %v", option.ServerAddr)

	s.forgetsState = !option.RaftResumeState
	if s.forgetsState {
		// Recover the TopologyId from the snapshot before clearing state.
		// The TopologyId is a cluster identity used for license validation
		// and must survive raft state cleanup.
		recoverTopologyIdFromSnapshot(s.dataDir, option.Topo)

		// clear previous log to ensure fresh start
		os.RemoveAll(path.Join(s.dataDir, "log"))
		// always clear previous metadata
		os.RemoveAll(path.Join(s.dataDir, "conf"))
		os.RemoveAll(path.Join(s.dataDir, "snapshot"))
		// clear persisted vote state (currentTerm/votedFor) so that stale
		// terms from previous runs cannot cause election conflicts when the
		// log has been wiped.
		os.Remove(path.Join(s.dataDir, "state"))
	}
	if err := os.MkdirAll(path.Join(s.dataDir, "snapshot"), os.ModePerm); err != nil {
		return nil, err
	}
	option.Topo.SetMaxVolumeIdFile(path.Join(s.dataDir, "max_volume_id"))

	stateMachine := StateMachine{topo: option.Topo}
	s.raftServer, err = raft.NewServer(string(s.serverAddr), s.dataDir, transporter, stateMachine, option.Topo, s.serverAddr.ToGrpcAddress())
	if err != nil {
		glog.V(0).Infoln(err)
		return nil, err
	}
	heartbeatInterval := time.Duration(float64(option.HeartbeatInterval) * (rand.Float64()*0.25 + 1))
	s.raftServer.SetHeartbeatInterval(heartbeatInterval)
	s.raftServer.SetElectionTimeout(option.ElectionTimeout)
	if err := s.raftServer.LoadSnapshot(); err != nil {
		return nil, err
	}

	// Peers go in before Start: a server resuming its log campaigns early
	// only when they include every peer of its last run.
	if err := s.raftServer.Init(); err != nil {
		return nil, err
	}

	// In single-master mode resuming state, the log is not empty so the
	// normal self-join path won't promote to leader. The server will
	// self-elect after the election timeout, so use a tiny timeout to
	// make this near-instant, then restore the original after election.
	fastResume := option.SingleMaster && option.RaftResumeState && !s.raftServer.IsLogEmpty()
	if fastResume {
		s.raftServer.SetElectionTimeout(time.Millisecond)
	}
	for name, peer := range s.peers {
		if err := s.raftServer.AddPeer(name, peer.ToGrpcAddress()); err != nil {
			return nil, err
		}
	}

	// Remove deleted peers
	for existsPeerName := range s.raftServer.Peers() {
		if existingPeer, found := s.peers[existsPeerName]; !found {
			if err := s.raftServer.RemovePeer(existsPeerName); err != nil {
				glog.V(0).Infoln(err)
				return nil, err
			} else {
				glog.V(0).Infof("removing old peer: %s", existingPeer)
			}
		}
	}

	// From here on, peers come from the log and the snapshots of a leader.
	s.raftServer.AddEventListener(raft.AddPeerEventType, func(e raft.Event) {
		if name, ok := e.Value().(string); ok {
			s.keepOneNameOfPeer(name)
		}
	})

	if err := s.raftServer.Start(); err != nil {
		return nil, err
	}

	if fastResume {
		go func() {
			defer s.raftServer.SetElectionTimeout(option.ElectionTimeout)
			ticker := time.NewTicker(100 * time.Millisecond)
			defer ticker.Stop()
			timeout := time.After(option.ElectionTimeout)
			for s.raftServer.Leader() == "" {
				select {
				case <-timeout:
					glog.Warningf("Fast resume timed out waiting for leader election, restoring election timeout to %v", option.ElectionTimeout)
					return
				case <-ticker.C:
				}
			}
			glog.V(0).Infof("Resumed as leader with election timeout restored to %v", option.ElectionTimeout)
		}()
	}

	s.GrpcServer = raft.NewGrpcServer(s.raftServer)

	glog.V(0).Infof("current cluster leader: %v", s.raftServer.Leader())

	return s, nil
}

// keepOneNameOfPeer has a peer that was just added go by the name this master
// knows it under. Masters before 4.12 call themselves host:port, later ones
// host:port.grpcPort, and a leader's log and snapshots name the masters as they
// called themselves. A peer that is in under both names counts twice, so the
// others are short of a quorum when it is down, and a master that is a peer of
// its own steps down as soon as it leads.
//
// It runs where raft adds the peer: raft saves its peers after each change, and
// two changes at the same time get in each other's way there.
func (s *RaftServer) keepOneNameOfPeer(name string) {
	address := pb.ServerAddress(name).ToGrpcAddress()
	for _, known := range s.peers {
		if string(known) == name || known.ToGrpcAddress() != address {
			continue
		}
		peers := s.raftServer.Peers()
		added, kept := peers[name], peers[string(known)]
		if added == nil || added.ConnectionString != address || kept != nil && kept.ConnectionString != address {
			continue // one of them was admitted with another address than its name says
		}
		glog.V(0).Infof("raft peer %s goes by %s here", name, string(known))
		// a snapshot replaces the peers, so the known name may be gone
		if err := s.raftServer.AddPeer(string(known), address); err != nil {
			glog.Warningf("add raft peer %s: %v", string(known), err)
		}
		if err := s.raftServer.RemovePeer(name); err != nil {
			glog.Warningf("remove raft peer %s: %v", name, err)
		}
	}
}

func (s *RaftServer) Peers() (members []string) {
	if s.raftServer != nil {
		peers := s.raftServer.Peers()
		for _, p := range peers {
			members = append(members, p.Name)
		}
	} else if s.RaftHashicorp != nil {
		cfg := s.RaftHashicorp.GetConfiguration()
		for _, p := range cfg.Configuration().Servers {
			members = append(members, string(p.ID))
		}
	}
	return
}

// recoverTopologyIdFromSnapshot reads the TopologyId from the latest
// seaweedfs/raft snapshot before state cleanup.
func recoverTopologyIdFromSnapshot(dataDir string, topo *topology.Topology) {
	snapshotDir := path.Join(dataDir, "snapshot")
	dir, err := os.Open(snapshotDir)
	if err != nil {
		return
	}
	defer dir.Close()
	filenames, err := dir.Readdirnames(-1)
	if err != nil || len(filenames) == 0 {
		return
	}

	sort.Strings(filenames)
	file, err := os.Open(path.Join(snapshotDir, filenames[len(filenames)-1]))
	if err != nil {
		return
	}
	defer file.Close()

	// Snapshot format: 8-hex-digit CRC32 checksum, newline, JSON body.
	var checksum uint32
	if _, err := fmt.Fscanf(file, "%08x\n", &checksum); err != nil {
		return
	}
	b, err := io.ReadAll(file)
	if err != nil || crc32.ChecksumIEEE(b) != checksum {
		return
	}

	// The snapshot JSON wraps the FSM state in a "state" field.
	var snap struct {
		State json.RawMessage `json:"state"`
	}
	if err := json.Unmarshal(b, &snap); err != nil || len(snap.State) == 0 {
		return
	}
	recoverTopologyIdFromState(snap.State, topo)
}

// HasExistingState returns true when the raft log already contains entries,
// indicating this server was previously joined and does not need a new
// JoinCommand on startup.
func (s *RaftServer) HasExistingState() bool {
	if s.raftServer != nil {
		return !s.raftServer.IsLogEmpty()
	}
	if s.RaftHashicorp != nil {
		return s.RaftHashicorp.LastIndex() > 0
	}
	return false
}

// Bootstrap mints a new raft cluster out of the configured peers. Only call it
// when no leader exists anywhere: a master that starts with no raft state and
// finds a leader must be admitted by that leader instead, or the two clusters
// never merge. Committed state is never bootstrapped over — hashicorp refuses,
// and goraft callers reach here only past HasExistingState.
func (s *RaftServer) Bootstrap() error {
	glog.V(0).Infoln("Initializing new cluster")

	if s.RaftHashicorp != nil {
		return s.RaftHashicorp.BootstrapCluster(s.AddPeersConfiguration()).Error()
	}
	if s.raftServer == nil {
		return nil
	}
	_, err := s.raftServer.Do(&raft.DefaultJoinCommand{
		Name:             s.raftServer.Name(),
		ConnectionString: s.serverAddr.ToGrpcAddress(),
	})
	return err
}
