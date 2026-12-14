package csi

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	transportISCSI = "iscsi"
	transportNVMe  = "nvme"
	transportFile  = ".transport"
	volumeFile     = ".volume"
	targetFile     = ".target"
	// replicationFactorFile records the volume context's replicationFactor
	// at stage, so a mounted volume's replication factor is a node fact.
	replicationFactorFile = ".replication-factor"
)

var (
	stage2MultipathPublishWait = 90 * time.Second
	stage2MultipathPublishPoll = time.Second
)

type ISCSIUtil interface {
	Discovery(ctx context.Context, portal string) error
	ConfigureCHAP(ctx context.Context, iqn, portal string, auth ISCSIAuth) error
	Login(ctx context.Context, iqn, portal string) error
	Logout(ctx context.Context, iqn string) error
	GetDeviceByIQN(ctx context.Context, iqn, portal string) (string, error)
	GetMultipathDeviceByIQN(ctx context.Context, iqn string, minPaths int) (string, error)
	IsLoggedIn(ctx context.Context, iqn, portal string) (bool, error)
	// SessionPortals lists one entry per session for iqn: its portal when the
	// session is logged in, "" when it is not or cannot be read.
	SessionPortals(ctx context.Context, iqn string) ([]string, error)
	RescanDevice(ctx context.Context, iqn string) error
}

type NVMeUtil interface {
	Connect(ctx context.Context, transport FrontendTransport, addr, nqn string) error
	Disconnect(ctx context.Context, nqn string) error
	DisconnectPath(ctx context.Context, controller string) error
	GetDeviceByNQN(ctx context.Context, nqn string) (string, error)
	IsConnected(ctx context.Context, nqn string) (bool, error)
	IsPathConnected(ctx context.Context, nqn string, transport FrontendTransport, addr string) (bool, error)
	ListPaths(ctx context.Context, nqn string) ([]NVMeConnectedPath, error)
}

type NVMeConnectedPath struct {
	Addr       string
	Controller string
	Transport  FrontendTransport
	// State is the controller state as the kernel reports it, lower case
	// ("live", "connecting", ...); empty when not reported.
	State string
}

type ISCSIAuth struct {
	Username string
	Secret   string
}

type MountUtil interface {
	FormatAndMount(ctx context.Context, device, target, fsType string) error
	BindMount(ctx context.Context, source, target string, readOnly bool) error
	Unmount(ctx context.Context, target string) error
	IsMounted(ctx context.Context, target string) (bool, error)
	// DeviceMountPoints lists where the block device, or a partition of it,
	// is mounted in this mount namespace; an unreadable source is an error.
	DeviceMountPoints(ctx context.Context, device string) ([]string, error)
	// MountedTarget reports, from kernel sources only, the transport and
	// target (IQN or NQN) of the block device mounted at target. A device
	// whose target is unreadable or not unique is an error.
	MountedTarget(ctx context.Context, target string) (transport, iqnOrNQN string, err error)
}

type stagedVolumeInfo struct {
	iqn           string
	iscsiAddr     string
	iscsiAddrs    []string
	multipath     bool
	nqn           string
	nvmeAddr      string
	nvmeAddrs     []string
	nvmeTransport FrontendTransport
	transport     string
	fsType        string
	stagingPath   string
	// replicationFactor is the volume context value recorded at stage.
	replicationFactor string
}

type NodeServer struct {
	csipb.UnimplementedNodeServer
	nodeID    string
	iqnPrefix string
	iscsiUtil ISCSIUtil
	nvmeUtil  NVMeUtil
	mountUtil MountUtil
	lookup    PublishTargetLookup
	events    EventReporter
	logger    *log.Logger

	stagedMu sync.Mutex
	staged   map[string]*stagedVolumeInfo

	volumeOps volumeOpLocks

	// state keeps a record per staged volume outside every volume; nil when
	// no state directory is configured. stateErr is why it could not open.
	state     *nodeStateStore
	stateErr  error
	nqnPrefix string
}

type NodeConfig struct {
	NodeID        string
	IQNPrefix     string
	ISCSIUtil     ISCSIUtil
	NVMeUtil      NVMeUtil
	MountUtil     MountUtil
	Lookup        PublishTargetLookup
	EventReporter EventReporter
	Logger        *log.Logger
	// StateDir holds the node's records of staged volumes; it must persist
	// across plugin restarts.
	StateDir string
	// NQNPrefix derives a volume's NQN as NQNPrefix:<volume id> when no
	// record names it.
	NQNPrefix string
}

type MountedNVMeReconnectResult struct {
	Checked     int
	Reconnected int
	Pruned      int
	Failed      int
}

type mountedNVMeReconcileOutcome struct {
	connectedNewPath bool
	prunedStalePath  bool
}

func NewNodeServer(cfg NodeConfig) *NodeServer {
	lg := cfg.Logger
	if lg == nil {
		lg = log.Default()
	}
	s := &NodeServer{
		nodeID:    cfg.NodeID,
		iqnPrefix: cfg.IQNPrefix,
		nqnPrefix: cfg.NQNPrefix,
		iscsiUtil: cfg.ISCSIUtil,
		nvmeUtil:  cfg.NVMeUtil,
		mountUtil: cfg.MountUtil,
		lookup:    cfg.Lookup,
		events:    cfg.EventReporter,
		logger:    lg,
		staged:    make(map[string]*stagedVolumeInfo),
	}
	if cfg.StateDir != "" {
		s.state, s.stateErr = newNodeStateStore(cfg.StateDir)
	}
	return s
}

func (s *NodeServer) NodeStageVolume(ctx context.Context, req *csipb.NodeStageVolumeRequest) (*csipb.NodeStageVolumeResponse, error) {
	volumeID := req.GetVolumeId()
	stagingPath := req.GetStagingTargetPath()
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if stagingPath == "" {
		return nil, status.Error(codes.InvalidArgument, "staging target path is required")
	}
	if req.GetVolumeCapability() == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability is required")
	}
	if s.mountUtil == nil {
		return nil, status.Error(codes.FailedPrecondition, "node attach utilities are not configured")
	}
	unlock, err := s.volumeOps.lock(ctx, volumeID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	mounted, err := s.mountUtil.IsMounted(ctx, stagingPath)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "check mount: %v", err)
	}
	if mounted {
		if err := s.validateMountedStagingVolume(volumeID, stagingPath); err != nil {
			return nil, err
		}
		rf, err := s.mountedReplicationFactor(req.GetVolumeContext(), volumeID, stagingPath)
		if err != nil {
			return nil, err
		}
		if !singleReplicaVolume(rf) {
			if err := s.checkMountedReplicatedPaths(ctx, volumeID, stagingPath, rf); err != nil {
				return nil, err
			}
			s.logger.Printf("NodeStageVolume: %s already mounted at %s", volumeID, stagingPath)
			return &csipb.NodeStageVolumeResponse{}, nil
		}
		transport := transportFromContext(req.GetPublishContext(), req.GetVolumeContext())
		if transport == "" {
			transport = readTransportFile(stagingPath)
		}
		if transport == transportNVMe || readTransportFile(stagingPath) == transportNVMe {
			if _, err := s.reconcileMountedNVMePaths(ctx, req, volumeID, stagingPath); err != nil {
				return nil, err
			}
		}
		s.logger.Printf("NodeStageVolume: %s already mounted at %s", volumeID, stagingPath)
		return &csipb.NodeStageVolumeResponse{}, nil
	}

	if err := s.refuseAnotherStagingPath(ctx, req.GetVolumeContext(), volumeID, stagingPath); err != nil {
		return nil, err
	}
	transport := transportFromContext(req.GetPublishContext(), req.GetVolumeContext())
	if transport == transportNVMe {
		return s.stageNVMe(ctx, req, volumeID, stagingPath)
	}
	return s.stageISCSI(ctx, req, volumeID, stagingPath)
}

func (s *NodeServer) stageISCSI(ctx context.Context, req *csipb.NodeStageVolumeRequest, volumeID, stagingPath string) (*csipb.NodeStageVolumeResponse, error) {
	if s.iscsiUtil == nil {
		return nil, status.Error(codes.FailedPrecondition, "iSCSI attach utility is not configured")
	}
	publish := s.refreshPublishContext(ctx, volumeID, req.GetPublishContext())
	publishContext := publish.Context
	multipathRequested := iscsiMultipathFromContext(req.GetPublishContext()) || iscsiMultipathFromContext(req.GetVolumeContext())
	replicationFactor := req.GetVolumeContext()["replicationFactor"]
	if (multipathRequested || iscsiMultipathFromContext(publishContext)) && !singleReplicaVolume(replicationFactor) {
		return nil, refuseMultipathForReplicated(replicationFactor)
	}
	if multipathRequested || iscsiMultipathFromContext(publishContext) {
		publish = s.waitForISCSIMultipathPublishContext(ctx, volumeID, publish, 2)
		publishContext = publish.Context
	}
	if multipathRequested && !iscsiMultipathFromContext(publishContext) {
		publishContext = cloneStringMap(publishContext)
		publishContext["stage2_multipath"] = "true"
		publish.Context = publishContext
	}
	portal, iqn := iscsiFromContext(publishContext)
	portals := iscsiPortalsFromContext(publishContext)
	auth := iscsiAuthFromContext(req.GetSecrets())
	if auth == (ISCSIAuth{}) {
		auth = iscsiAuthFromContext(publishContext)
	}
	if portal == "" || iqn == "" {
		portal, iqn = iscsiFromContext(req.GetVolumeContext())
		portals = iscsiPortalsFromContext(req.GetVolumeContext())
		if auth == (ISCSIAuth{}) {
			auth = iscsiAuthFromContext(req.GetVolumeContext())
		}
	}
	if portal == "" || iqn == "" {
		return nil, status.Error(codes.FailedPrecondition, "no iSCSI publish target")
	}
	if len(portals) == 0 {
		portals = []string{portal}
	}
	multipath := iscsiMultipathFromContext(publishContext)
	if !multipath {
		multipath = iscsiMultipathFromContext(req.GetVolumeContext())
	}
	if multipath && len(portals) < 2 {
		return nil, status.Errorf(codes.FailedPrecondition, "iSCSI multipath requires at least two portals, got %d", len(portals))
	}
	if len(portals) > 1 && !singleReplicaVolume(replicationFactor) {
		return nil, refuseMultipathForReplicated(replicationFactor)
	}
	if err := validateISCSIAuth(auth); err != nil {
		return nil, err
	}

	if !singleReplicaVolume(replicationFactor) {
		// A fresh stage of a replicated volume never drops an existing
		// session for its IQN: whatever made it may still use it. A session
		// to exactly this portal is reused; any other, or one that cannot be
		// read, refuses the stage.
		sessions, err := s.iscsiUtil.SessionPortals(ctx, iqn)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "list iscsi sessions: %v", err)
		}
		if !replicatedSessionsAdmit(sessions, portal, false) {
			return nil, refuseLeftoverPaths(volumeID, replicationFactor, iqn)
		}
	}
	loginStarted := false
	for _, p := range portals {
		loggedIn, err := s.iscsiUtil.IsLoggedIn(ctx, iqn, p)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "check iscsi login: %v", err)
		}
		if loggedIn && !s.hasStagedIdentity(volumeID, stagingPath) {
			if singleReplicaVolume(replicationFactor) {
				return nil, status.Errorf(codes.FailedPrecondition, "iSCSI session for %q at %s is already logged in without staged volume identity", iqn, p)
			}
			// A replicated volume reuses its session to exactly this portal
			// (a retry after a stage that logged in and then failed).
			s.logger.Printf("NodeStageVolume: %s reusing the iSCSI session for %q at %s without staging identity", volumeID, iqn, p)
		}
		if loggedIn {
			continue
		}
		if err := s.iscsiUtil.Discovery(ctx, p); err != nil {
			return nil, status.Errorf(codes.Internal, "iscsi discovery: %v", err)
		}
		if auth.Secret != "" {
			if err := s.iscsiUtil.ConfigureCHAP(ctx, iqn, p, auth); err != nil {
				return nil, status.Errorf(codes.Internal, "iscsi chap config: %v", err)
			}
		}
		if err := s.iscsiUtil.Login(ctx, iqn, p); err != nil {
			return nil, status.Errorf(codes.Internal, "iscsi login: %v", err)
		}
		loginStarted = true
	}

	if !singleReplicaVolume(replicationFactor) {
		// Sessions can arrive or go beside the login: check again, and
		// refuse rather than log anything out.
		sessions, err := s.iscsiUtil.SessionPortals(ctx, iqn)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "list iscsi sessions after login: %v", err)
		}
		if !replicatedSessionsAdmit(sessions, portal, true) {
			return nil, refuseLeftoverPaths(volumeID, replicationFactor, iqn)
		}
	}
	success := false
	defer func() {
		// A replicated volume's session is never logged out on failure: a
		// session to the same IQN may not be this call's alone. The retry
		// reuses it.
		if !success && loginStarted && singleReplicaVolume(replicationFactor) {
			_ = s.iscsiUtil.Logout(context.Background(), iqn)
		}
	}()

	device := ""
	var err error
	if multipath {
		device, err = s.iscsiUtil.GetMultipathDeviceByIQN(ctx, iqn, len(portals))
	} else {
		device, err = s.iscsiUtil.GetDeviceByIQN(ctx, iqn, portal)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get device: %v", err)
	}
	if device == "" {
		return nil, status.Error(codes.Internal, "get device: empty path")
	}
	if err := os.MkdirAll(stagingPath, 0o750); err != nil {
		return nil, status.Errorf(codes.Internal, "create staging dir: %v", err)
	}
	fsType := "ext4"
	if mnt := req.GetVolumeCapability().GetMount(); mnt != nil && mnt.FsType != "" {
		fsType = mnt.FsType
	}
	if err := s.refuseDeviceMountedElsewhere(ctx, volumeID, replicationFactor, device); err != nil {
		return nil, err
	}
	if err := s.mountUtil.FormatAndMount(ctx, device, stagingPath, fsType); err != nil {
		return nil, status.Errorf(codes.Internal, "format and mount: %v", err)
	}
	if err := writeTransportFile(stagingPath, transportISCSI); err != nil {
		s.logger.Printf("NodeStageVolume: %s: %v (non-fatal)", volumeID, err)
	}
	if err := writeVolumeFile(stagingPath, volumeID); err != nil {
		s.logger.Printf("NodeStageVolume: %s: %v (non-fatal)", volumeID, err)
	}
	if err := writeTargetFile(stagingPath, iqn); err != nil {
		s.logger.Printf("NodeStageVolume: %s: %v (non-fatal)", volumeID, err)
	}
	if err := writeReplicationFactorFile(stagingPath, replicationFactor); err != nil {
		s.logger.Printf("NodeStageVolume: %s: %v (non-fatal)", volumeID, err)
	}

	s.stagedMu.Lock()
	s.staged[volumeID] = &stagedVolumeInfo{
		iqn:         iqn,
		iscsiAddr:   portal,
		iscsiAddrs:  append([]string(nil), portals...),
		multipath:   multipath,
		transport:   transportISCSI,
		fsType:      fsType,
		stagingPath: stagingPath,

		replicationFactor: replicationFactor,
	}
	s.stagedMu.Unlock()

	s.logger.Printf("NodeStageVolume: %s staged transport=iscsi portal=%s portals=%s target=%s multipath=%v staging=%s", volumeID, portal, strings.Join(portals, ","), iqn, multipath, stagingPath)
	success = true
	s.reportCSIReattachObserved(ctx, volumeID, transportISCSI, portal, publish)
	return &csipb.NodeStageVolumeResponse{}, nil
}

func (s *NodeServer) stageNVMe(ctx context.Context, req *csipb.NodeStageVolumeRequest, volumeID, stagingPath string) (*csipb.NodeStageVolumeResponse, error) {
	if s.nvmeUtil == nil {
		return nil, status.Error(codes.FailedPrecondition, "NVMe attach utility is not configured")
	}
	publish := s.refreshPublishContext(ctx, volumeID, req.GetPublishContext())
	publishContext := publish.Context
	multipathRequested := iscsiMultipathFromContext(publishContext) || iscsiMultipathFromContext(req.GetPublishContext()) || iscsiMultipathFromContext(req.GetVolumeContext())
	replicationFactor := req.GetVolumeContext()["replicationFactor"]
	if multipathRequested && !singleReplicaVolume(replicationFactor) {
		return nil, refuseMultipathForReplicated(replicationFactor)
	}
	if multipathRequested {
		publish = s.waitForNVMeMultipathPublishContext(ctx, volumeID, publish, 2)
		publishContext = publish.Context
	}
	addr, nqn := nvmeFromContext(publishContext)
	addrs := nvmeAddrsFromContext(publishContext)
	if addr == "" || nqn == "" {
		addr, nqn = nvmeFromContext(req.GetVolumeContext())
		addrs = nvmeAddrsFromContext(req.GetVolumeContext())
	}
	if addr == "" || nqn == "" {
		return nil, status.Error(codes.FailedPrecondition, "no NVMe publish target")
	}
	if len(addrs) > 1 && !singleReplicaVolume(replicationFactor) {
		return nil, refuseMultipathForReplicated(replicationFactor)
	}
	nvmeTransport, err := nvmeTransportFromContexts(publishContext, req.GetVolumeContext())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if len(addrs) == 0 {
		addrs = []string{addr}
	}
	if multipathRequested && len(addrs) < 2 {
		return nil, status.Errorf(codes.FailedPrecondition, "NVMe multipath requires at least two portals, got %d", len(addrs))
	}
	connectAllPaths := multipathRequested || len(addrs) > 1
	connected, err := s.nvmeUtil.IsConnected(ctx, nqn)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "check nvme connect: %v", err)
	}
	if connected && !s.hasStagedIdentity(volumeID, stagingPath) {
		s.logger.Printf("NodeStageVolume: %s NVMe subsystem %q already connected without marker at %s; recreating staging identity", volumeID, nqn, stagingPath)
	}
	pathsBeforeConnect, err := s.nvmeUtil.ListPaths(ctx, nqn)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list nvme paths before connect: %v", err)
	}
	if !singleReplicaVolume(replicationFactor) {
		// A fresh stage of a replicated volume never drops an existing path
		// for its NQN: whatever made it may still use it. A path to exactly
		// this address and transport is reused; any other, or one that
		// cannot be identified, refuses the stage.
		if !replicatedPathsAdmit(pathsBeforeConnect, addr, nvmeTransport, false) {
			return nil, refuseLeftoverPaths(volumeID, replicationFactor, nqn)
		}
	}
	existingControllers := make(map[string]struct{}, len(pathsBeforeConnect))
	for _, path := range pathsBeforeConnect {
		if path.Controller == "" {
			continue
		}
		existingControllers[path.Controller] = struct{}{}
	}
	attemptedPaths := make(map[string]struct{}, len(addrs))
	connectStarted := false
	success := false
	defer func() {
		// A replicated volume's paths are never disconnected on failure: a
		// path to the same NQN may not be this call's alone. The retry
		// reuses it.
		if success || !connectStarted || !singleReplicaVolume(replicationFactor) {
			return
		}
		paths, listErr := s.nvmeUtil.ListPaths(context.Background(), nqn)
		if listErr != nil {
			s.logger.Printf("NodeStageVolume: %s rollback list NVMe paths failed: %v", volumeID, listErr)
			return
		}
		for _, path := range paths {
			if path.Controller == "" {
				continue
			}
			if _, existed := existingControllers[path.Controller]; existed {
				continue
			}
			if path.Transport != nvmeTransport {
				continue
			}
			if _, attempted := attemptedPaths[path.Addr]; !attempted {
				continue
			}
			if disconnectErr := s.nvmeUtil.DisconnectPath(context.Background(), path.Controller); disconnectErr != nil {
				s.logger.Printf("NodeStageVolume: %s rollback disconnect NVMe path %s failed: %v", volumeID, path.Controller, disconnectErr)
			}
		}
	}()
	if connectAllPaths {
		for _, pathAddr := range addrs {
			pathConnected, err := s.nvmeUtil.IsPathConnected(ctx, nqn, nvmeTransport, pathAddr)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "check nvme path connect: %v", err)
			}
			if !pathConnected {
				attemptedPaths[pathAddr] = struct{}{}
				connectStarted = true
				if err := s.nvmeUtil.Connect(ctx, nvmeTransport, pathAddr, nqn); err != nil {
					return nil, status.Errorf(codes.Internal, "nvme connect: %v", err)
				}
			}
		}
	} else {
		pathConnected, err := s.nvmeUtil.IsPathConnected(ctx, nqn, nvmeTransport, addr)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "check nvme path connect: %v", err)
		}
		if !pathConnected {
			attemptedPaths[addr] = struct{}{}
			connectStarted = true
			if err := s.nvmeUtil.Connect(ctx, nvmeTransport, addr, nqn); err != nil {
				return nil, status.Errorf(codes.Internal, "nvme connect: %v", err)
			}
		}
	}
	if err := s.waitForNVMePathsConnected(ctx, nqn, nvmeTransport, addrs, 60*time.Second); err != nil {
		return nil, err
	}
	if singleReplicaVolume(replicationFactor) {
		if _, err := s.pruneStaleMountedNVMePaths(ctx, nqn, nvmeTransport, addrs); err != nil {
			return nil, err
		}
	} else {
		// Paths can arrive, go or change state beside the connect: check
		// again, and refuse rather than disconnect anything.
		paths, err := s.nvmeUtil.ListPaths(ctx, nqn)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "list nvme paths after connect: %v", err)
		}
		if !replicatedPathsAdmit(paths, addr, nvmeTransport, true) {
			return nil, refuseLeftoverPaths(volumeID, replicationFactor, nqn)
		}
	}

	device, err := s.nvmeUtil.GetDeviceByNQN(ctx, nqn)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get nvme device: %v", err)
	}
	if device == "" {
		return nil, status.Error(codes.Internal, "get nvme device: empty path")
	}
	if err := os.MkdirAll(stagingPath, 0o750); err != nil {
		return nil, status.Errorf(codes.Internal, "create staging dir: %v", err)
	}
	fsType := "ext4"
	if mnt := req.GetVolumeCapability().GetMount(); mnt != nil && mnt.FsType != "" {
		fsType = mnt.FsType
	}
	if err := s.refuseDeviceMountedElsewhere(ctx, volumeID, replicationFactor, device); err != nil {
		return nil, err
	}
	if err := s.mountUtil.FormatAndMount(ctx, device, stagingPath, fsType); err != nil {
		return nil, status.Errorf(codes.Internal, "format and mount: %v", err)
	}
	if err := writeTransportFile(stagingPath, transportNVMe); err != nil {
		s.logger.Printf("NodeStageVolume: %s: %v (non-fatal)", volumeID, err)
	}
	if err := writeVolumeFile(stagingPath, volumeID); err != nil {
		s.logger.Printf("NodeStageVolume: %s: %v (non-fatal)", volumeID, err)
	}
	if err := writeTargetFile(stagingPath, nqn); err != nil {
		s.logger.Printf("NodeStageVolume: %s: %v (non-fatal)", volumeID, err)
	}
	if err := writeReplicationFactorFile(stagingPath, replicationFactor); err != nil {
		s.logger.Printf("NodeStageVolume: %s: %v (non-fatal)", volumeID, err)
	}
	s.stagedMu.Lock()
	s.staged[volumeID] = &stagedVolumeInfo{
		nqn:           nqn,
		nvmeAddr:      addr,
		nvmeAddrs:     append([]string(nil), addrs...),
		nvmeTransport: nvmeTransport,
		multipath:     len(addrs) > 1,
		transport:     transportNVMe,
		fsType:        fsType,
		stagingPath:   stagingPath,

		replicationFactor: replicationFactor,
	}
	s.stagedMu.Unlock()

	s.logger.Printf("NodeStageVolume: %s staged transport=nvme fabric=%s portal=%s portals=%s target=%s multipath=%v staging=%s", volumeID, nvmeTransport, addr, strings.Join(addrs, ","), nqn, len(addrs) > 1, stagingPath)
	success = true
	s.reportCSIReattachObserved(ctx, volumeID, transportNVMe, addr, publish)
	return &csipb.NodeStageVolumeResponse{}, nil
}

func (s *NodeServer) ReconcileMountedNVMeVolumes(ctx context.Context) (MountedNVMeReconnectResult, error) {
	if s.mountUtil == nil {
		return MountedNVMeReconnectResult{}, status.Error(codes.FailedPrecondition, "mount utility is not configured")
	}
	var volumeIDs []string
	s.stagedMu.Lock()
	for volumeID, info := range s.staged {
		if info == nil || info.transport != transportNVMe || info.stagingPath == "" {
			continue
		}
		volumeIDs = append(volumeIDs, volumeID)
	}
	s.stagedMu.Unlock()

	var result MountedNVMeReconnectResult
	for _, volumeID := range volumeIDs {
		checked, outcome, err := s.reconcileOneMountedNVMeVolume(ctx, volumeID)
		if checked {
			result.Checked++
		}
		if err != nil {
			result.Failed++
			return result, err
		}
		if outcome.connectedNewPath {
			result.Reconnected++
		}
		if outcome.prunedStalePath {
			result.Pruned++
		}
	}
	return result, nil
}

// reconcileOneMountedNVMeVolume reconnects one mounted single-replica NVMe
// volume under the volume's operation lock: its staged state is read, checked
// and acted on with no Unstage or Stage in between.
func (s *NodeServer) reconcileOneMountedNVMeVolume(ctx context.Context, volumeID string) (bool, mountedNVMeReconcileOutcome, error) {
	// The pass holds the volume's lock: its own deadline gives the lock back
	// if the kernel hangs, and the next interval retries.
	ctx, cancel := context.WithTimeout(ctx, mountedNVMeReconcileTimeout)
	defer cancel()
	unlock, err := s.volumeOps.lock(ctx, volumeID)
	if err != nil {
		return false, mountedNVMeReconcileOutcome{}, err
	}
	defer unlock()
	s.stagedMu.Lock()
	current := s.staged[volumeID]
	var info stagedVolumeInfo
	if current != nil {
		info = *current
	}
	s.stagedMu.Unlock()
	if current == nil || info.transport != transportNVMe || info.stagingPath == "" {
		return false, mountedNVMeReconcileOutcome{}, nil
	}
	mounted, err := s.mountUtil.IsMounted(ctx, info.stagingPath)
	if err != nil {
		return false, mountedNVMeReconcileOutcome{}, status.Errorf(codes.Internal, "check mount: %v", err)
	}
	if !mounted {
		return false, mountedNVMeReconcileOutcome{}, nil
	}
	if rf, err := s.mountedReplicationFactor(nil, volumeID, info.stagingPath); err != nil || !singleReplicaVolume(rf) {
		// A replicated volume is not reconnected while mounted: after an
		// unplanned failover the guest would continue on the promoted
		// replica as the same disk.
		return false, mountedNVMeReconcileOutcome{}, nil
	}
	if err := s.validateMountedStagingVolume(volumeID, info.stagingPath); err != nil {
		return false, mountedNVMeReconcileOutcome{}, err
	}
	publishContext := map[string]string{
		"protocol":      transportNVMe,
		"nvmeTransport": string(normalizeFrontendTransport(ProtocolNVMe, info.nvmeTransport)),
		"nvmeAddr":      info.nvmeAddr,
		"nqn":           info.nqn,
	}
	if len(info.nvmeAddrs) > 0 {
		publishContext["nvmeAddrs"] = strings.Join(info.nvmeAddrs, ",")
	}
	if info.multipath || len(info.nvmeAddrs) > 1 {
		publishContext["stage2_multipath"] = "true"
	}
	outcome, err := s.reconcileMountedNVMePaths(ctx, &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: info.stagingPath,
		PublishContext:    publishContext,
	}, volumeID, info.stagingPath)
	return true, outcome, err
}

func (s *NodeServer) StartMountedNVMeReconnectOwner(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				result, err := s.ReconcileMountedNVMeVolumes(ctx)
				if err != nil {
					s.logger.Printf("MountedNVMeReconnectOwner: iteration failed checked=%d reconnected=%d pruned=%d failed=%d err=%v", result.Checked, result.Reconnected, result.Pruned, result.Failed, err)
					continue
				}
				if result.Checked > 0 || result.Reconnected > 0 || result.Pruned > 0 {
					s.logger.Printf("MountedNVMeReconnectOwner: iteration checked=%d reconnected=%d pruned=%d failed=%d", result.Checked, result.Reconnected, result.Pruned, result.Failed)
				}
			}
		}
	}()
}

func (s *NodeServer) reconcileMountedNVMePaths(ctx context.Context, req *csipb.NodeStageVolumeRequest, volumeID, stagingPath string) (mountedNVMeReconcileOutcome, error) {
	if s.nvmeUtil == nil {
		return mountedNVMeReconcileOutcome{}, status.Error(codes.FailedPrecondition, "NVMe attach utility is not configured")
	}
	replicationFactor, err := s.mountedReplicationFactor(req.GetVolumeContext(), volumeID, stagingPath)
	if err != nil {
		return mountedNVMeReconcileOutcome{}, err
	}
	if !singleReplicaVolume(replicationFactor) {
		// A mounted replicated volume keeps its paths: after an unplanned
		// failover the guest would continue on the promoted replica as the
		// same disk (checkMountedReplicatedPaths checks it instead).
		return mountedNVMeReconcileOutcome{}, nil
	}
	publish := s.refreshPublishContext(ctx, volumeID, req.GetPublishContext())
	publishContext := publish.Context
	multipathRequested := iscsiMultipathFromContext(publishContext) || iscsiMultipathFromContext(req.GetPublishContext()) || iscsiMultipathFromContext(req.GetVolumeContext())
	if multipathRequested {
		publish = s.waitForNVMeMultipathPublishContext(ctx, volumeID, publish, 2)
		publishContext = publish.Context
	}
	addr, nqn := nvmeFromContext(publishContext)
	addrs := nvmeAddrsFromContext(publishContext)
	if addr == "" || nqn == "" {
		addr, nqn = nvmeFromContext(req.GetVolumeContext())
		addrs = nvmeAddrsFromContext(req.GetVolumeContext())
	}
	if addr == "" || nqn == "" {
		return mountedNVMeReconcileOutcome{}, nil
	}
	nvmeTransport, err := nvmeTransportFromContexts(publishContext, req.GetPublishContext(), req.GetVolumeContext())
	if err != nil {
		return mountedNVMeReconcileOutcome{}, status.Error(codes.InvalidArgument, err.Error())
	}
	stagedTransport, err := nvmeTransportFromContexts(req.GetPublishContext(), req.GetVolumeContext())
	if err != nil {
		return mountedNVMeReconcileOutcome{}, status.Error(codes.InvalidArgument, err.Error())
	}
	if stagedTransport != nvmeTransport {
		return mountedNVMeReconcileOutcome{}, status.Errorf(codes.FailedPrecondition,
			"mounted NVMe transport change requires restage: staged=%s desired=%s", stagedTransport, nvmeTransport)
	}
	if len(addrs) == 0 {
		addrs = []string{addr}
	}
	existingNQN := readTargetFile(stagingPath)
	if existingNQN != "" && existingNQN != nqn {
		return mountedNVMeReconcileOutcome{}, status.Errorf(codes.FailedPrecondition, "mounted NVMe staging target mismatch: got %q want %q", existingNQN, nqn)
	}
	if multipathRequested && len(addrs) < 2 {
		return mountedNVMeReconcileOutcome{}, status.Errorf(codes.FailedPrecondition, "NVMe multipath requires at least two portals, got %d", len(addrs))
	}

	connectAllPaths := multipathRequested || len(addrs) > 1
	outcome := mountedNVMeReconcileOutcome{}
	if connectAllPaths {
		for _, pathAddr := range addrs {
			pathConnected, err := s.nvmeUtil.IsPathConnected(ctx, nqn, nvmeTransport, pathAddr)
			if err != nil {
				return mountedNVMeReconcileOutcome{}, status.Errorf(codes.Internal, "check nvme path connect: %v", err)
			}
			if pathConnected {
				continue
			}
			if err := s.nvmeUtil.Connect(ctx, nvmeTransport, pathAddr, nqn); err != nil {
				return mountedNVMeReconcileOutcome{}, status.Errorf(codes.Internal, "nvme reconnect path: %v", err)
			}
			outcome.connectedNewPath = true
		}
		if err := s.waitForNVMePathsConnected(ctx, nqn, nvmeTransport, addrs, 60*time.Second); err != nil {
			return mountedNVMeReconcileOutcome{}, err
		}
		pruned, err := s.pruneStaleMountedNVMePaths(ctx, nqn, nvmeTransport, addrs)
		if err != nil {
			return mountedNVMeReconcileOutcome{}, err
		}
		outcome.prunedStalePath = pruned
	} else {
		pathConnected, err := s.nvmeUtil.IsPathConnected(ctx, nqn, nvmeTransport, addr)
		if err != nil {
			return mountedNVMeReconcileOutcome{}, status.Errorf(codes.Internal, "check nvme path connect: %v", err)
		}
		if !pathConnected {
			if err := s.nvmeUtil.Connect(ctx, nvmeTransport, addr, nqn); err != nil {
				return mountedNVMeReconcileOutcome{}, status.Errorf(codes.Internal, "nvme reconnect: %v", err)
			}
			outcome.connectedNewPath = true
		}
		if err := s.waitForNVMePathsConnected(ctx, nqn, nvmeTransport, []string{addr}, 60*time.Second); err != nil {
			return mountedNVMeReconcileOutcome{}, err
		}
		pruned, err := s.pruneStaleMountedNVMePaths(ctx, nqn, nvmeTransport, []string{addr})
		if err != nil {
			return mountedNVMeReconcileOutcome{}, err
		}
		outcome.prunedStalePath = pruned
	}

	s.stagedMu.Lock()
	s.staged[volumeID] = &stagedVolumeInfo{
		nqn:           nqn,
		nvmeAddr:      addr,
		nvmeAddrs:     append([]string(nil), addrs...),
		nvmeTransport: nvmeTransport,
		multipath:     len(addrs) > 1,
		transport:     transportNVMe,
		stagingPath:   stagingPath,

		replicationFactor: replicationFactor,
	}
	s.stagedMu.Unlock()
	if outcome.connectedNewPath || outcome.prunedStalePath {
		s.logger.Printf("NodeStageVolume: %s reconciled mounted NVMe paths portals=%s target=%s", volumeID, strings.Join(addrs, ","), nqn)
		s.reportCSIReattachObserved(ctx, volumeID, transportNVMe, addr, publish)
	}
	return outcome, nil
}

func (s *NodeServer) pruneStaleMountedNVMePaths(ctx context.Context, nqn string, transport FrontendTransport, desiredAddrs []string) (bool, error) {
	if s.nvmeUtil == nil || nqn == "" || len(desiredAddrs) == 0 {
		return false, nil
	}
	desired := make(map[string]struct{}, len(desiredAddrs))
	for _, addr := range desiredAddrs {
		if addr != "" {
			desired[addr] = struct{}{}
		}
	}
	paths, err := s.nvmeUtil.ListPaths(ctx, nqn)
	if err != nil {
		return false, status.Errorf(codes.Internal, "list nvme paths: %v", err)
	}
	pruned := false
	for _, path := range paths {
		if path.Addr == "" {
			continue
		}
		if _, ok := desired[path.Addr]; ok && path.Transport == transport {
			continue
		}
		if path.Controller == "" {
			return pruned, status.Errorf(codes.FailedPrecondition, "stale NVMe path %s for %s has no controller for scoped disconnect", path.Addr, nqn)
		}
		if err := s.nvmeUtil.DisconnectPath(ctx, path.Controller); err != nil {
			return pruned, status.Errorf(codes.Internal, "disconnect stale nvme path %s: %v", path.Addr, err)
		}
		pruned = true
	}
	return pruned, nil
}

func (s *NodeServer) waitForNVMePathsConnected(ctx context.Context, nqn string, transport FrontendTransport, addrs []string, timeout time.Duration) error {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	var lastMissing string
	for {
		lastMissing = ""
		for _, pathAddr := range addrs {
			pathConnected, err := s.nvmeUtil.IsPathConnected(ctx, nqn, transport, pathAddr)
			if err != nil {
				return status.Errorf(codes.Internal, "verify nvme path connect: %v", err)
			}
			if !pathConnected {
				lastMissing = pathAddr
				break
			}
		}
		if lastMissing == "" {
			return nil
		}
		select {
		case <-ctx.Done():
			return status.Errorf(codes.Internal, "verify nvme path connect: %v", ctx.Err())
		case <-deadline.C:
			return status.Errorf(codes.FailedPrecondition, "NVMe %q missing %s path %s", nqn, transport, lastMissing)
		case <-ticker.C:
		}
	}
}

func (s *NodeServer) reportCSIReattachObserved(ctx context.Context, volumeID, transport, targetAddr string, publish publishContextResult) {
	if s.events == nil {
		return
	}
	event := ClusterEvent{
		VolumeID:    volumeID,
		NodeName:    s.nodeID,
		Type:        EventTypeCSIReattachObserved,
		Severity:    EventSeverityInfo,
		Reason:      EventTypeCSIReattachObserved,
		NewValue:    targetAddr,
		Message:     fmt.Sprintf("CSI staged %s volume on node %s", transport, s.nodeID),
		EvidenceRef: "csi-node",
	}
	if publish.HasTarget {
		target := publish.Target
		event.ReplicaID = target.ReplicaID
		event.Epoch = target.Epoch
		event.EndpointVersion = target.EndpointVersion
		switch target.Protocol {
		case ProtocolISCSI:
			if target.ISCSIAddr != "" {
				event.NewValue = target.ISCSIAddr
			}
		case ProtocolNVMe:
			if target.NVMeAddr != "" {
				event.NewValue = target.NVMeAddr
			}
		}
	}
	reportCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.events.ReportEvent(reportCtx, event); err != nil {
		s.logger.Printf("NodeStageVolume: %s report %s failed: %v (non-fatal)", volumeID, EventTypeCSIReattachObserved, err)
	}
}

func (s *NodeServer) NodeUnstageVolume(ctx context.Context, req *csipb.NodeUnstageVolumeRequest) (*csipb.NodeUnstageVolumeResponse, error) {
	volumeID := req.GetVolumeId()
	stagingPath := req.GetStagingTargetPath()
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if stagingPath == "" {
		return nil, status.Error(codes.InvalidArgument, "staging target path is required")
	}
	if s.mountUtil == nil {
		return nil, status.Error(codes.FailedPrecondition, "mount utility is not configured")
	}
	unlock, err := s.volumeOps.lock(ctx, volumeID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	s.stagedMu.Lock()
	info := s.staged[volumeID]
	s.stagedMu.Unlock()

	iqn := ""
	if info != nil {
		iqn = info.iqn
	} else if s.iqnPrefix != "" {
		iqn = s.iqnPrefix + ":" + sanitizeIQN(volumeID)
	}
	transport := readTransportFile(stagingPath)
	if info != nil && info.transport != "" {
		transport = info.transport
	}
	if transport == "" {
		transport = transportISCSI
	}
	nqn := ""
	if info != nil {
		nqn = info.nqn
	} else if transport == transportNVMe {
		nqn = readTargetFile(stagingPath)
	}

	var firstErr error
	if err := s.mountUtil.Unmount(ctx, stagingPath); err != nil {
		firstErr = err
	}
	if transport == transportISCSI && iqn != "" && s.iscsiUtil != nil {
		if err := s.iscsiUtil.Logout(ctx, iqn); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if transport == transportNVMe && nqn != "" && s.nvmeUtil != nil {
		if err := s.nvmeUtil.Disconnect(ctx, nqn); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		return nil, status.Errorf(codes.Internal, "unstage: %v", firstErr)
	}

	_ = os.Remove(filepath.Join(stagingPath, transportFile))
	_ = os.Remove(filepath.Join(stagingPath, volumeFile))
	_ = os.Remove(filepath.Join(stagingPath, targetFile))
	_ = os.Remove(filepath.Join(stagingPath, replicationFactorFile))
	s.stagedMu.Lock()
	delete(s.staged, volumeID)
	s.stagedMu.Unlock()
	return &csipb.NodeUnstageVolumeResponse{}, nil
}

func (s *NodeServer) NodePublishVolume(ctx context.Context, req *csipb.NodePublishVolumeRequest) (*csipb.NodePublishVolumeResponse, error) {
	volumeID := req.GetVolumeId()
	targetPath := req.GetTargetPath()
	stagingPath := req.GetStagingTargetPath()
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if targetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "target path is required")
	}
	if stagingPath == "" {
		return nil, status.Error(codes.InvalidArgument, "staging target path is required")
	}
	if s.mountUtil == nil {
		return nil, status.Error(codes.FailedPrecondition, "mount utility is not configured")
	}
	// Held from the check through the bind: no Unstage + Stage of the volume
	// lands between them.
	unlock, err := s.volumeOps.lock(ctx, volumeID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if err := s.validatePublishStagingVolume(volumeID, stagingPath); err != nil {
		return nil, err
	}
	rf, err := s.mountedReplicationFactor(req.GetVolumeContext(), volumeID, stagingPath)
	if err != nil {
		return nil, err
	}
	if !singleReplicaVolume(rf) {
		if err := s.checkMountedReplicatedPaths(ctx, volumeID, stagingPath, rf); err != nil {
			return nil, err
		}
	}
	mounted, err := s.mountUtil.IsMounted(ctx, targetPath)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "check mount: %v", err)
	}
	if mounted {
		return &csipb.NodePublishVolumeResponse{}, nil
	}
	if err := os.MkdirAll(targetPath, 0o750); err != nil {
		return nil, status.Errorf(codes.Internal, "create target dir: %v", err)
	}
	if err := s.mountUtil.BindMount(ctx, stagingPath, targetPath, req.GetReadonly()); err != nil {
		return nil, status.Errorf(codes.Internal, "bind mount: %v", err)
	}
	return &csipb.NodePublishVolumeResponse{}, nil
}

func (s *NodeServer) NodeUnpublishVolume(ctx context.Context, req *csipb.NodeUnpublishVolumeRequest) (*csipb.NodeUnpublishVolumeResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if req.GetTargetPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "target path is required")
	}
	if s.mountUtil == nil {
		return nil, status.Error(codes.FailedPrecondition, "mount utility is not configured")
	}
	mounted, err := s.mountUtil.IsMounted(ctx, req.GetTargetPath())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "check mount: %v", err)
	}
	if mounted {
		if err := s.mountUtil.Unmount(ctx, req.GetTargetPath()); err != nil {
			return nil, status.Errorf(codes.Internal, "unmount: %v", err)
		}
	}
	_ = os.RemoveAll(req.GetTargetPath())
	return &csipb.NodeUnpublishVolumeResponse{}, nil
}

func (s *NodeServer) NodeGetCapabilities(context.Context, *csipb.NodeGetCapabilitiesRequest) (*csipb.NodeGetCapabilitiesResponse, error) {
	caps := []csipb.NodeServiceCapability_RPC_Type{
		csipb.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
	}
	out := make([]*csipb.NodeServiceCapability, 0, len(caps))
	for _, capType := range caps {
		out = append(out, &csipb.NodeServiceCapability{
			Type: &csipb.NodeServiceCapability_Rpc{
				Rpc: &csipb.NodeServiceCapability_RPC{Type: capType},
			},
		})
	}
	return &csipb.NodeGetCapabilitiesResponse{Capabilities: out}, nil
}

func (s *NodeServer) NodeGetInfo(context.Context, *csipb.NodeGetInfoRequest) (*csipb.NodeGetInfoResponse, error) {
	return &csipb.NodeGetInfoResponse{
		NodeId:            s.nodeID,
		MaxVolumesPerNode: 256,
		AccessibleTopology: &csipb.Topology{Segments: map[string]string{
			fmt.Sprintf("topology.%s/node", DriverName): s.nodeID,
		}},
	}, nil
}

func iscsiFromContext(ctx map[string]string) (portal, iqn string) {
	if ctx == nil {
		return "", ""
	}
	portals := iscsiPortalsFromContext(ctx)
	if len(portals) > 0 {
		return portals[0], ctx["iqn"]
	}
	return ctx["iscsiAddr"], ctx["iqn"]
}

func iscsiPortalsFromContext(ctx map[string]string) []string {
	if ctx == nil {
		return nil
	}
	raw := ctx["iscsiAddrs"]
	if raw == "" {
		raw = ctx["iscsiAddr"]
	}
	var out []string
	seen := map[string]bool{}
	for _, part := range strings.Split(raw, ",") {
		portal := strings.TrimSpace(part)
		if portal == "" || seen[portal] {
			continue
		}
		seen[portal] = true
		out = append(out, portal)
	}
	return out
}

func iscsiMultipathFromContext(ctx map[string]string) bool {
	if ctx == nil {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(ctx["stage2_multipath"])) {
	case "1", "true", "yes", "required":
		return true
	default:
		return false
	}
}

func nvmeFromContext(ctx map[string]string) (addr, nqn string) {
	if ctx == nil {
		return "", ""
	}
	addrs := nvmeAddrsFromContext(ctx)
	if len(addrs) > 0 {
		return addrs[0], ctx["nqn"]
	}
	return ctx["nvmeAddr"], ctx["nqn"]
}

func nvmeAddrsFromContext(ctx map[string]string) []string {
	if ctx == nil {
		return nil
	}
	raw := ctx["nvmeAddrs"]
	if raw == "" {
		raw = ctx["nvmeAddr"]
	}
	var out []string
	seen := map[string]bool{}
	for _, part := range strings.Split(raw, ",") {
		addr := strings.TrimSpace(part)
		if addr == "" || seen[addr] {
			continue
		}
		seen[addr] = true
		out = append(out, addr)
	}
	return out
}

func nvmeTransportFromContexts(contexts ...map[string]string) (FrontendTransport, error) {
	transport := FrontendTransport("")
	for _, ctx := range contexts {
		if ctx != nil && ctx["nvmeTransport"] != "" {
			transport = FrontendTransport(ctx["nvmeTransport"])
			break
		}
	}
	transport = normalizeFrontendTransport(ProtocolNVMe, transport)
	switch transport {
	case FrontendTransportTCP, FrontendTransportRDMA:
		return transport, nil
	default:
		return "", fmt.Errorf("invalid NVMe transport %q; want tcp or rdma", transport)
	}
}

func transportFromContext(contexts ...map[string]string) string {
	for _, ctx := range contexts {
		if ctx == nil {
			continue
		}
		switch ctx["protocol"] {
		case transportNVMe:
			return transportNVMe
		case transportISCSI:
			return transportISCSI
		}
	}
	for _, ctx := range contexts {
		if _, ok := ctx["nvmeAddr"]; ok && ctx["nqn"] != "" {
			return transportNVMe
		}
	}
	return transportISCSI
}

func iscsiAuthFromContext(ctx map[string]string) ISCSIAuth {
	if ctx == nil {
		return ISCSIAuth{}
	}
	return ISCSIAuth{
		Username: ctx["chapUsername"],
		Secret:   ctx["chapSecret"],
	}
}

type publishContextResult struct {
	Context   map[string]string
	Target    PublishTarget
	HasTarget bool
}

func (s *NodeServer) refreshPublishContext(ctx context.Context, volumeID string, fallback map[string]string) publishContextResult {
	result := publishContextResult{Context: fallback}
	if s.lookup == nil || volumeID == "" {
		return result
	}
	target, err := s.lookup.LookupPublishTarget(ctx, volumeID, s.nodeID)
	if err != nil {
		s.logger.Printf("NodeStageVolume: %s publish target refresh failed: %v", volumeID, err)
		return result
	}
	refreshed := publishContext(target)
	if len(refreshed) == 0 {
		s.logger.Printf("NodeStageVolume: %s publish target refresh returned no attachable frontend", volumeID)
		return result
	}
	return publishContextResult{Context: refreshed, Target: target, HasTarget: true}
}

func (s *NodeServer) waitForISCSIMultipathPublishContext(ctx context.Context, volumeID string, current publishContextResult, minPortals int) publishContextResult {
	if hasISCSIMultipathPortals(current.Context, minPortals) {
		return current
	}
	if s.lookup == nil || volumeID == "" {
		return current
	}
	deadline := time.NewTimer(stage2MultipathPublishWait)
	defer deadline.Stop()
	ticker := time.NewTicker(stage2MultipathPublishPoll)
	defer ticker.Stop()

	for {
		target, err := s.lookup.LookupPublishTarget(ctx, volumeID, s.nodeID)
		if err != nil {
			s.logger.Printf("NodeStageVolume: %s multipath publish target wait failed: %v", volumeID, err)
		} else if refreshed := publishContext(target); len(refreshed) > 0 {
			current = publishContextResult{Context: refreshed, Target: target, HasTarget: true}
			if hasISCSIMultipathPortals(current.Context, minPortals) {
				s.logger.Printf("NodeStageVolume: %s multipath publish target ready portals=%s", volumeID, strings.Join(iscsiPortalsFromContext(current.Context), ","))
				return current
			}
			if iscsiMultipathFromContext(current.Context) {
				s.logger.Printf("NodeStageVolume: %s waiting for multipath publish target portals=%d want>=%d", volumeID, len(iscsiPortalsFromContext(current.Context)), minPortals)
			}
		}

		select {
		case <-ctx.Done():
			return current
		case <-deadline.C:
			return current
		case <-ticker.C:
		}
	}
}

func hasISCSIMultipathPortals(ctx map[string]string, minPortals int) bool {
	return iscsiMultipathFromContext(ctx) && len(iscsiPortalsFromContext(ctx)) >= minPortals
}

func (s *NodeServer) waitForNVMeMultipathPublishContext(ctx context.Context, volumeID string, current publishContextResult, minPortals int) publishContextResult {
	if hasNVMeMultipathPortals(current.Context, minPortals) {
		return current
	}
	if s.lookup == nil {
		return current
	}
	deadline := time.NewTimer(stage2MultipathPublishWait)
	defer deadline.Stop()
	ticker := time.NewTicker(stage2MultipathPublishPoll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return current
		case <-deadline.C:
			return current
		case <-ticker.C:
			target, err := s.lookup.LookupPublishTarget(ctx, volumeID, s.nodeID)
			if err != nil {
				continue
			}
			if refreshed := publishContext(target); len(refreshed) > 0 {
				current = publishContextResult{Context: refreshed, Target: target, HasTarget: true}
				if hasNVMeMultipathPortals(current.Context, minPortals) {
					return current
				}
			}
		}
	}
}

func hasNVMeMultipathPortals(ctx map[string]string, minPortals int) bool {
	return iscsiMultipathFromContext(ctx) && len(nvmeAddrsFromContext(ctx)) >= minPortals
}

func cloneStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in)+1)
	for k, v := range in {
		out[k] = v
	}
	return out
}

func (s *NodeServer) validateMountedStagingVolume(volumeID, stagingPath string) error {
	s.stagedMu.Lock()
	info := s.staged[volumeID]
	if info != nil && info.stagingPath == stagingPath {
		s.stagedMu.Unlock()
		return nil
	}
	for otherVolume, otherInfo := range s.staged {
		if otherVolume != volumeID && otherInfo != nil && otherInfo.stagingPath == stagingPath {
			s.stagedMu.Unlock()
			return status.Errorf(codes.FailedPrecondition, "staging path %q is already mounted for volume %q", stagingPath, otherVolume)
		}
	}
	s.stagedMu.Unlock()

	if got := readVolumeFile(stagingPath); got == volumeID {
		return nil
	} else if got != "" {
		return status.Errorf(codes.FailedPrecondition, "staging path %q is already mounted for volume %q", stagingPath, got)
	}
	return status.Errorf(codes.FailedPrecondition, "staging path %q is already mounted without sw-block volume identity", stagingPath)
}

func (s *NodeServer) validatePublishStagingVolume(volumeID, stagingPath string) error {
	s.stagedMu.Lock()
	info := s.staged[volumeID]
	if info != nil && info.stagingPath == stagingPath {
		s.stagedMu.Unlock()
		return nil
	}
	for otherVolume, otherInfo := range s.staged {
		if otherVolume != volumeID && otherInfo != nil && otherInfo.stagingPath == stagingPath {
			s.stagedMu.Unlock()
			return status.Errorf(codes.FailedPrecondition, "staging path %q belongs to volume %q", stagingPath, otherVolume)
		}
	}
	s.stagedMu.Unlock()

	if got := readVolumeFile(stagingPath); got == volumeID {
		return nil
	} else if got != "" {
		return status.Errorf(codes.FailedPrecondition, "staging path %q belongs to volume %q", stagingPath, got)
	}
	return status.Errorf(codes.FailedPrecondition, "staging path %q has no sw-block volume identity", stagingPath)
}

func (s *NodeServer) hasStagedIdentity(volumeID, stagingPath string) bool {
	s.stagedMu.Lock()
	info := s.staged[volumeID]
	if info != nil && info.stagingPath == stagingPath {
		s.stagedMu.Unlock()
		return true
	}
	s.stagedMu.Unlock()
	return readVolumeFile(stagingPath) == volumeID
}

func validateISCSIAuth(auth ISCSIAuth) error {
	if (auth.Username == "") != (auth.Secret == "") {
		return status.Error(codes.FailedPrecondition, "iSCSI CHAP username and secret must be set together")
	}
	return nil
}

func writeTransportFile(stagingPath, transport string) error {
	return os.WriteFile(filepath.Join(stagingPath, transportFile), []byte(transport), 0o600)
}

func writeVolumeFile(stagingPath, volumeID string) error {
	return os.WriteFile(filepath.Join(stagingPath, volumeFile), []byte(volumeID), 0o600)
}

func writeTargetFile(stagingPath, target string) error {
	return os.WriteFile(filepath.Join(stagingPath, targetFile), []byte(target), 0o600)
}

func readVolumeFile(stagingPath string) string {
	b, err := os.ReadFile(filepath.Join(stagingPath, volumeFile))
	if err != nil {
		return ""
	}
	return string(b)
}

func writeReplicationFactorFile(stagingPath, replicationFactor string) error {
	return os.WriteFile(filepath.Join(stagingPath, replicationFactorFile), []byte(replicationFactor), 0o600)
}

// readReplicationFactorFile returns "" with no error when the marker is
// missing (a staging made before it existed); any other read error is
// returned.
func readReplicationFactorFile(stagingPath string) (string, error) {
	b, err := os.ReadFile(filepath.Join(stagingPath, replicationFactorFile))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func readTargetFile(stagingPath string) string {
	b, err := os.ReadFile(filepath.Join(stagingPath, targetFile))
	if err != nil {
		return ""
	}
	return string(b)
}

func readTransportFile(stagingPath string) string {
	b, err := os.ReadFile(filepath.Join(stagingPath, transportFile))
	if err != nil {
		return ""
	}
	s := string(b)
	if s == transportISCSI || s == transportNVMe {
		return s
	}
	return ""
}

func sanitizeIQN(s string) string {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
			out = append(out, c)
		case c >= 'A' && c <= 'Z':
			out = append(out, c+'a'-'A')
		default:
			out = append(out, '-')
		}
	}
	return string(out)
}
