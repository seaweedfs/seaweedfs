package csi

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"syscall"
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
	LogoutPortal(ctx context.Context, iqn, portal string) error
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
	// NativeMultipath reports whether the kernel's native NVMe multipath is
	// on: with it several paths of a subsystem are one block device, without
	// it each path is its own.
	NativeMultipath(ctx context.Context) (bool, error)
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
	// FormatAndMount mounts the fsType filesystem of device at target with
	// mountOptions. A device that reads empty gets one first, from mkfs with
	// mkfsOptions. So does one with an XFS that mkfs.xfs did not finish (see
	// xfsCutOff), when fsType is xfs. Without a filesystem, data on it or a failed read is an error.
	FormatAndMount(ctx context.Context, device, target, fsType string, mkfsOptions, mountOptions []string) error
	BindMount(ctx context.Context, source, target string, readOnly bool) error
	Unmount(ctx context.Context, target string) error
	// IsMounted reports whether something is mounted at target. True with an
	// error: it is, and its root does not answer.
	IsMounted(ctx context.Context, target string) (bool, error)
	// DeviceMountPoints lists where the block device, or a partition of it,
	// is mounted in this mount namespace; an unreadable source is an error.
	DeviceMountPoints(ctx context.Context, device string) ([]string, error)
	// MountedTarget reports, from kernel sources only, the transport and
	// target (IQN or NQN) of the block device mounted at target. A device
	// whose target is unreadable or not unique is an error.
	MountedTarget(ctx context.Context, target string) (transport, iqnOrNQN string, err error)
	// FilesystemUsage reads how full the filesystem holding path is; a path
	// that does not exist is os.ErrNotExist.
	FilesystemUsage(ctx context.Context, path string) (FilesystemUsage, error)
}

// FilesystemUsage is what statfs reports of a filesystem. The available bytes
// are those an unprivileged user can still write, so used and available may
// add up to less than the total.
type FilesystemUsage struct {
	TotalBytes, UsedBytes, AvailableBytes int64
	TotalInodes, UsedInodes, FreeInodes   int64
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
	// unsettled is the staging path of each volume whose stage answered
	// Aborted, until the volume is staged or unstaged.
	unsettled map[string]string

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
		unsettled: make(map[string]string),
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
	// Staging formats the device, which a raw block volume must not be.
	if req.GetVolumeCapability().GetBlock() != nil {
		return nil, status.Error(codes.InvalidArgument, "raw block volumes are not supported")
	}
	if s.mountUtil == nil {
		return nil, status.Error(codes.FailedPrecondition, "node attach utilities are not configured")
	}
	unlock, err := s.volumeOps.lock(ctx, volumeID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	recorded := s.recordedAt(volumeID, stagingPath)
	s.stagedMu.Lock()
	admitted := recorded || s.unsettled[volumeID] == stagingPath
	s.stagedMu.Unlock()
	resp, err := s.stageVolume(ctx, req, volumeID, stagingPath, &admitted)
	s.stagedMu.Lock()
	defer s.stagedMu.Unlock()
	switch {
	case err == nil:
		delete(s.unsettled, volumeID)
	case !admitted:
		if s.unsettled[volumeID] == stagingPath {
			delete(s.unsettled, volumeID)
		}
	case status.Code(err) == codes.Internal:
		// The mount, session or path of this stage, or of the one it retries,
		// may still be on the node. Kubelet takes Internal for the end of the
		// stage and never unstages the volume. After Aborted it does, once no
		// pod here needs the volume.
		s.unsettled[volumeID] = stagingPath
		err = status.Error(codes.Aborted, status.Convert(err).Message())
	}
	return resp, err
}

// stageVolume sets admitted once an unstage at stagingPath can drop no mount,
// session or path of another: the volume is mounted there, the node had no
// session or path before this stage, or the device of the one it had is mounted
// nowhere. It clears it when it finds another's. The caller holds the volume's
// operation lock.
func (s *NodeServer) stageVolume(ctx context.Context, req *csipb.NodeStageVolumeRequest, volumeID, stagingPath string, admitted *bool) (*csipb.NodeStageVolumeResponse, error) {
	mounted, err := s.mountUtil.IsMounted(ctx, stagingPath)
	if err != nil {
		// Also for a retry: the path may have gone to another volume since.
		if other := s.stagedByAnother(volumeID, stagingPath); other != "" {
			*admitted = false
			return nil, status.Errorf(codes.FailedPrecondition, "check mount: %v; staging path %q belongs to volume %q", err, stagingPath, other)
		}
		if mounted && !*admitted {
			_, _, identityErr := s.mountedIdentity(ctx, volumeID, stagingPath, req.GetVolumeContext(), req.GetPublishContext())
			if status.Code(identityErr) == codes.FailedPrecondition {
				return nil, status.Errorf(codes.FailedPrecondition, "check mount: %v; %s", err, status.Convert(identityErr).Message())
			}
			*admitted = true
		}
		return nil, status.Errorf(codes.Internal, "check mount: %v", err)
	}
	if mounted {
		mountedTransport, _, err := s.mountedIdentity(ctx, volumeID, stagingPath, req.GetVolumeContext(), req.GetPublishContext())
		// Its other errors come after the proof that the mount is the volume's.
		*admitted = *admitted || status.Code(err) != codes.FailedPrecondition
		if err != nil {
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
			transport = mountedTransport
		}
		if transport == transportNVMe || mountedTransport == transportNVMe {
			if _, err := s.reconcileMountedNVMePaths(ctx, req, volumeID, stagingPath); err != nil {
				return nil, err
			}
		}
		s.logger.Printf("NodeStageVolume: %s already mounted at %s", volumeID, stagingPath)
		return &csipb.NodeStageVolumeResponse{}, nil
	}

	// A stage that could not record itself refuses before it attaches.
	if s.stateErr != nil {
		return nil, refuseRecord(volumeID, s.stateErr)
	}
	if s.state != nil {
		owner, err := s.state.volumeAtStagingPath(stagingPath)
		if err != nil {
			return nil, refuseRecord(volumeID, err)
		}
		if owner != "" && owner != volumeID {
			return nil, status.Errorf(codes.FailedPrecondition, "staging path %q belongs to volume %q; nothing was changed", stagingPath, owner)
		}
	}
	if err := s.refuseAnotherStagingPath(ctx, req.GetVolumeContext(), volumeID, stagingPath); err != nil {
		return nil, err
	}
	if transportFromContext(req.GetPublishContext(), req.GetVolumeContext()) == transportNVMe {
		return s.stageNVMe(ctx, req, volumeID, stagingPath, admitted)
	}
	return s.stageISCSI(ctx, req, volumeID, stagingPath, admitted)
}

func (s *NodeServer) stageISCSI(ctx context.Context, req *csipb.NodeStageVolumeRequest, volumeID, stagingPath string, admitted *bool) (*csipb.NodeStageVolumeResponse, error) {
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

	sessionsBeforeLogin, err := s.iscsiUtil.SessionPortals(ctx, iqn)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list iscsi sessions: %v", err)
	}
	// A fresh stage of a replicated volume never drops an existing session for
	// its IQN: whatever made it may still use it. A session to exactly this
	// portal is reused; any other, or one that cannot be read, refuses the
	// stage.
	if !singleReplicaVolume(replicationFactor) && !replicatedSessionsAdmit(sessionsBeforeLogin, portal, false) {
		*admitted = false
		return nil, refuseLeftoverPaths(volumeID, replicationFactor, iqn)
	}
	recorded := s.recordedAt(volumeID, stagingPath)
	// Every portal before the first login, so that a refusal leaves nothing on
	// the node.
	loggedIn := make(map[string]bool, len(portals))
	for _, p := range portals {
		on, err := s.iscsiUtil.IsLoggedIn(ctx, iqn, p)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "check iscsi login: %v", err)
		}
		if !on {
			continue
		}
		if !*admitted && singleReplicaVolume(replicationFactor) {
			return nil, status.Errorf(codes.FailedPrecondition, "iSCSI session for %q at %s is already logged in without staged volume identity", iqn, p)
		}
		if !recorded {
			// A replicated volume reuses its session to exactly this portal
			// (a retry after a stage that logged in and then failed).
			s.logger.Printf("NodeStageVolume: %s reusing the iSCSI session for %q at %s without staging identity", volumeID, iqn, p)
		}
		loggedIn[p] = true
	}
	*admitted = *admitted || len(sessionsBeforeLogin) == 0
	var loggedInHere []string
	success := false
	keepPaths := false
	defer func() {
		// A replicated volume's session is never logged out on failure: a
		// session to the same IQN may not be this call's alone. The retry
		// reuses it. Nor is any session logged out that was there before, or
		// while this stage's mount could not be undone.
		if success || !singleReplicaVolume(replicationFactor) || keepPaths {
			return
		}
		for _, p := range loggedInHere {
			if logoutErr := s.iscsiUtil.LogoutPortal(context.Background(), iqn, p); logoutErr != nil {
				s.logger.Printf("NodeStageVolume: %s rollback iSCSI logout at %s failed: %v", volumeID, p, logoutErr)
			}
		}
	}()
	for _, p := range portals {
		if loggedIn[p] {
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
		loggedInHere = append(loggedInHere, p)
	}

	if !singleReplicaVolume(replicationFactor) {
		// Sessions can arrive or go beside the login: check again, and
		// refuse rather than log anything out.
		sessions, err := s.iscsiUtil.SessionPortals(ctx, iqn)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "list iscsi sessions after login: %v", err)
		}
		if !replicatedSessionsAdmit(sessions, portal, true) {
			*admitted = false
			return nil, refuseLeftoverPaths(volumeID, replicationFactor, iqn)
		}
	}

	device := ""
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
	fsType, mkfsOptions, mountOptions := requestedFilesystem(req)
	if err := s.refuseDeviceMountedElsewhere(ctx, volumeID, replicationFactor, device); err != nil {
		*admitted = false
		return nil, err
	}
	// A single-replica session that was there before is at another portal, with
	// a device of its own, which was not looked at.
	*admitted = *admitted || !singleReplicaVolume(replicationFactor)
	if err := s.mountUtil.FormatAndMount(ctx, device, stagingPath, fsType, mkfsOptions, mountOptions); err != nil {
		return nil, status.Errorf(codes.Internal, "format and mount: %v", err)
	}
	keepPaths, err = s.commitStageRecord(ctx, nodeRecord{VolumeID: volumeID, Transport: transportISCSI, Target: iqn,
		StagingPath: stagingPath, ReplicationFactor: replicationFactor})
	if err != nil {
		return nil, err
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

func (s *NodeServer) stageNVMe(ctx context.Context, req *csipb.NodeStageVolumeRequest, volumeID, stagingPath string, admitted *bool) (*csipb.NodeStageVolumeResponse, error) {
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
	if len(addrs) > 1 {
		native, nativeErr := s.nvmeUtil.NativeMultipath(ctx)
		if err := refuseSeveralNVMePortalsWithoutNativeMultipath(volumeID, nqn, addrs, native, nativeErr); err != nil {
			return nil, err
		}
	}
	connected, err := s.nvmeUtil.IsConnected(ctx, nqn)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "check nvme connect: %v", err)
	}
	if connected && !s.recordedAt(volumeID, stagingPath) {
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
			*admitted = false
			return nil, refuseLeftoverPaths(volumeID, replicationFactor, nqn)
		}
	}
	*admitted = *admitted || (!connected && len(pathsBeforeConnect) == 0)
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
	keepPaths := false
	defer func() {
		// A replicated volume's paths are never disconnected on failure: a
		// path to the same NQN may not be this call's alone. The retry
		// reuses it. Nor is any path dropped while this stage's mount could
		// not be undone.
		if success || !connectStarted || !singleReplicaVolume(replicationFactor) || keepPaths {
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
			return nil, status.Error(codes.Internal, status.Convert(err).Message())
		}
	} else {
		// Paths can arrive, go or change state beside the connect: check
		// again, and refuse rather than disconnect anything.
		paths, err := s.nvmeUtil.ListPaths(ctx, nqn)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "list nvme paths after connect: %v", err)
		}
		if !replicatedPathsAdmit(paths, addr, nvmeTransport, true) {
			*admitted = false
			return nil, refuseLeftoverPaths(volumeID, replicationFactor, nqn)
		}
	}

	device, err := s.nvmeUtil.GetDeviceByNQN(ctx, nqn)
	if err != nil {
		// INV-CSI-NVME-DEVICE-UNIQUE-001: refused before any format or mount.
		var notUnique *nvmeDeviceNotUniqueError
		if errors.As(err, &notUnique) {
			return nil, status.Errorf(codes.Internal, "volume %s: %v; nothing was formatted or mounted", volumeID, err)
		}
		return nil, status.Errorf(codes.Internal, "get nvme device: %v", err)
	}
	if device == "" {
		return nil, status.Error(codes.Internal, "get nvme device: empty path")
	}
	if err := os.MkdirAll(stagingPath, 0o750); err != nil {
		return nil, status.Errorf(codes.Internal, "create staging dir: %v", err)
	}
	fsType, mkfsOptions, mountOptions := requestedFilesystem(req)
	if err := s.refuseDeviceMountedElsewhere(ctx, volumeID, replicationFactor, device); err != nil {
		*admitted = false
		return nil, err
	}
	if !*admitted {
		points, err := s.mountUtil.DeviceMountPoints(ctx, device)
		*admitted = err == nil && len(points) == 0
	}
	if err := s.mountUtil.FormatAndMount(ctx, device, stagingPath, fsType, mkfsOptions, mountOptions); err != nil {
		return nil, status.Errorf(codes.Internal, "format and mount: %v", err)
	}
	keepPaths, err = s.commitStageRecord(ctx, nodeRecord{VolumeID: volumeID, Transport: transportNVMe, Target: nqn,
		StagingPath: stagingPath, ReplicationFactor: replicationFactor})
	if err != nil {
		return nil, err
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

// ReconcileMountedNVMeVolumes is one pass over every mounted NVMe volume
// (INV-CSI-NVME-RECONNECT-PASS-INDEPENDENT-001). A volume that is refused or
// fails is counted, its error is kept, and the pass goes on to the next; only
// the end of ctx stops it. Each volume has its own deadline, so a kernel that
// hangs on several can hold one pass that long for each.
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
	var errs []error
	for _, volumeID := range volumeIDs {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		checked, outcome, err := s.reconcileOneMountedNVMeVolume(ctx, volumeID)
		if checked {
			result.Checked++
		}
		if err != nil {
			result.Failed++
			errs = append(errs, fmt.Errorf("volume %s: %w", volumeID, err))
			continue
		}
		if outcome.connectedNewPath {
			result.Reconnected++
		}
		if outcome.prunedStalePath {
			result.Pruned++
		}
	}
	return result, errors.Join(errs...)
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
	if _, _, err := s.mountedIdentity(ctx, volumeID, info.stagingPath, nil, nil); err != nil {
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
	existingNQN := s.knownTarget(volumeID, stagingPath)
	if existingNQN != "" && existingNQN != nqn {
		return mountedNVMeReconcileOutcome{}, status.Errorf(codes.FailedPrecondition, "mounted NVMe staging target mismatch: got %q want %q", existingNQN, nqn)
	}
	if multipathRequested && len(addrs) < 2 {
		return mountedNVMeReconcileOutcome{}, status.Errorf(codes.FailedPrecondition, "NVMe multipath requires at least two portals, got %d", len(addrs))
	}

	connectAllPaths := multipathRequested || len(addrs) > 1
	// The native multipath mode is read ONCE in this pass, and both the
	// refusal of several portals and the choice of branch below rest on that
	// one answer. A fixed kernel mode does not make every read of it agree
	// (the parameter can be unreadable a moment after it read "Y"): a second
	// read could send a request for several portals, admitted by the first,
	// into the single-path branch, which would skip the other portals.
	native, nativeErr := s.nvmeUtil.NativeMultipath(ctx)
	// Before any path is added: the same rule as a fresh stage.
	if err := refuseSeveralNVMePortalsWithoutNativeMultipath(volumeID, nqn, addrs, native, nativeErr); err != nil {
		return mountedNVMeReconcileOutcome{}, err
	}
	outcome := mountedNVMeReconcileOutcome{}
	// Without native NVMe multipath (off, or not known) the mount is on the
	// block device of the path the volume was staged over. Another path is
	// another device, and dropping the staged path takes the mounted device
	// away. So nothing is connected or disconnected under the mount: the one
	// requested portal must be the volume's sole path, and live. Several
	// portals never reach this branch: they were refused just above on the
	// same answer.
	if nativeErr != nil || !native {
		paths, err := s.nvmeUtil.ListPaths(ctx, nqn)
		if err != nil {
			return mountedNVMeReconcileOutcome{}, status.Errorf(codes.Internal, "list mounted nvme paths: %v", err)
		}
		if !replicatedPathsAdmit(paths, addr, nvmeTransport, true) {
			return mountedNVMeReconcileOutcome{}, refuseMountedNVMePathChangeWithoutNativeMultipath(volumeID, nqn, addr, paths, nativeErr)
		}
	} else if connectAllPaths {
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

// refuseSeveralNVMePortalsWithoutNativeMultipath is
// INV-CSI-NVME-PORTALS-NEED-MULTIPATH-001, judged on what was requested and before
// anything is connected: without native NVMe multipath (off, or not known)
// each of several portals would be its own block device of the same disk.
// What sysfs shows at one instant is not enough: a path that is gone at the
// scan would come back later as a second device of the mounted disk. addrs
// holds each requested portal once. native and err are ONE read of the mode
// (NVMeUtil.NativeMultipath), taken by the caller, which decides everything
// else in its pass on the same read.
func refuseSeveralNVMePortalsWithoutNativeMultipath(volumeID, nqn string, addrs []string, native bool, err error) error {
	if len(addrs) < 2 {
		return nil
	}
	if err == nil && native {
		return nil
	}
	state := "off or not available"
	if err != nil {
		state = fmt.Sprintf("not known (%v)", err)
	}
	return status.Errorf(codes.FailedPrecondition,
		"volume %s: %d NVMe portals are requested for %s (%s) and native NVMe multipath is %s on this node; each portal would be its own block device of the same disk: enable native NVMe multipath (nvme_core.multipath=Y) or publish a single portal; nothing was connected",
		volumeID, len(addrs), nqn, strings.Join(addrs, ", "), state)
}

// refuseMountedNVMePathChangeWithoutNativeMultipath: a mounted volume's paths
// are not exactly the one requested portal, live, on a node without native
// NVMe multipath (INV-CSI-NVME-MOUNTED-PATH-FIXED-001). The reconcile changes
// nothing; the volume needs a restage.
func refuseMountedNVMePathChangeWithoutNativeMultipath(volumeID, nqn, addr string, paths []NVMeConnectedPath, nativeErr error) error {
	state := "off or not available"
	if nativeErr != nil {
		state = fmt.Sprintf("not known (%v)", nativeErr)
	}
	found := make([]string, 0, len(paths))
	for _, p := range paths {
		found = append(found, fmt.Sprintf("%s %s", p.Addr, p.State))
	}
	return status.Errorf(codes.FailedPrecondition,
		"volume %s is mounted over NVMe (%s) on a node where native NVMe multipath is %s, and its paths are not exactly the requested portal %s, live (found: %s): a path cannot be added or replaced under a mount in this mode; stop the workload, unstage and restage the volume; nothing was connected or disconnected",
		volumeID, nqn, state, addr, strings.Join(found, ", "))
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
			return status.Errorf(codes.Internal, "NVMe %q missing %s path %s", nqn, transport, lastMissing)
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

	// The target comes from the node's own facts: the retained state, else
	// the record, else the names derived from the volume id. Nothing in the
	// volume's filesystem is read.
	iqn, nqn := "", ""
	if info != nil {
		if !sameStagingPath(info.stagingPath, stagingPath) {
			return nil, status.Errorf(codes.FailedPrecondition, "unstage: volume %s is staged at %q, not %q; nothing was changed", volumeID, info.stagingPath, stagingPath)
		}
		if info.transport == transportNVMe {
			nqn = info.nqn
		} else {
			iqn = info.iqn
		}
	} else {
		rec, state, err := s.record(volumeID)
		switch state {
		case recordUnknown:
			return nil, s.refuseOwnRecord(volumeID, err)
		case recordValid:
			if !sameStagingPath(rec.StagingPath, stagingPath) {
				return nil, status.Errorf(codes.FailedPrecondition, "unstage: volume %s is recorded at staging path %q, not %q; nothing was changed", volumeID, rec.StagingPath, stagingPath)
			}
			if rec.Transport == transportNVMe {
				nqn = rec.Target
			} else {
				iqn = rec.Target
			}
		default:
			iqn = s.derivedTarget(transportISCSI, volumeID)
			nqn = s.derivedTarget(transportNVMe, volumeID)
			if nqn != "" && s.nvmeUtil != nil {
				connected, err := s.nvmeUtil.IsConnected(ctx, nqn)
				if err != nil {
					return nil, status.Errorf(codes.Internal, "unstage: check %s: %v", nqn, err)
				}
				if !connected {
					nqn = ""
				}
			}
			if nqn == "" {
				s.logger.Printf("NodeUnstageVolume: %s: no record and no connected NQN derived from the volume id; no NVMe controller is disconnected", volumeID)
			}
		}
	}

	// A filesystem that is still mounted keeps its session or path, and the
	// record stays for the retry.
	if err := s.mountUtil.Unmount(ctx, stagingPath); err != nil {
		return nil, status.Errorf(codes.Internal, "unstage: unmount %s: %v; no session or path was dropped", stagingPath, err)
	}
	var firstErr error
	if iqn != "" && s.iscsiUtil != nil {
		if err := s.iscsiUtil.Logout(ctx, iqn); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if nqn != "" && s.nvmeUtil != nil {
		if err := s.nvmeUtil.Disconnect(ctx, nqn); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		return nil, status.Errorf(codes.Internal, "unstage: %v", firstErr)
	}

	if s.state != nil {
		if err := s.state.remove(volumeID); err != nil {
			return nil, status.Errorf(codes.Internal, "unstage: %v", err)
		}
	}
	s.stagedMu.Lock()
	delete(s.staged, volumeID)
	delete(s.unsettled, volumeID)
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
	// The retained state and the record say where the volume was staged, not
	// that it is mounted there now.
	stagingMounted, err := s.mountUtil.IsMounted(ctx, stagingPath)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "check staging mount: %v", err)
	}
	if !stagingMounted {
		return nil, status.Errorf(codes.FailedPrecondition, "staging path %q of volume %s is not mounted; stage the volume first", stagingPath, volumeID)
	}
	if _, _, err := s.mountedIdentity(ctx, volumeID, stagingPath, req.GetVolumeContext(), req.GetPublishContext()); err != nil {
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
	// A filesystem that has shut down is unmounted like any other.
	mounted, err := s.mountUtil.IsMounted(ctx, req.GetTargetPath())
	if err != nil && !mounted {
		return nil, status.Errorf(codes.Internal, "check mount: %v", err)
	}
	if mounted {
		if err := s.mountUtil.Unmount(ctx, req.GetTargetPath()); err != nil {
			return nil, status.Errorf(codes.Internal, "unmount: %v", err)
		}
	}
	// Only the empty directory of the mount. Files in it are the volume's: it was
	// mounted here twice, or just after the check above.
	// Rmdir and not os.Remove, which also deletes a file or a link at the path.
	if err := syscall.Rmdir(req.GetTargetPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, status.Errorf(codes.Internal, "remove the target path %s: %v", req.GetTargetPath(), err)
	}
	return &csipb.NodeUnpublishVolumeResponse{}, nil
}

// NodeGetVolumeStats reports how full a mounted volume is. Kubelet asks for the
// path it published and exports the answer as kubelet_volume_stats_*.
func (s *NodeServer) NodeGetVolumeStats(ctx context.Context, req *csipb.NodeGetVolumeStatsRequest) (*csipb.NodeGetVolumeStatsResponse, error) {
	volumeID, path := req.GetVolumeId(), req.GetVolumePath()
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if path == "" {
		return nil, status.Error(codes.InvalidArgument, "volume path is required")
	}
	if s.mountUtil == nil {
		return nil, status.Error(codes.FailedPrecondition, "mount utility is not configured")
	}
	usage, err := s.mountUtil.FilesystemUsage(ctx, path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, status.Errorf(codes.NotFound, "volume %s has no path %q", volumeID, path)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read usage of %s: %v", path, err)
	}
	// Asked after the read: when an unpublish came first, the figures are those
	// of the filesystem under the mount point, and the path is not mounted now.
	// Kubelet asks only for a path whose publish has returned.
	mounted, err := s.mountUtil.IsMounted(ctx, path)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "check mount: %v", err)
	}
	if !mounted {
		return nil, status.Errorf(codes.NotFound, "volume %s is not mounted at %q", volumeID, path)
	}
	return &csipb.NodeGetVolumeStatsResponse{Usage: []*csipb.VolumeUsage{
		{Unit: csipb.VolumeUsage_BYTES, Total: usage.TotalBytes, Used: usage.UsedBytes, Available: usage.AvailableBytes},
		{Unit: csipb.VolumeUsage_INODES, Total: usage.TotalInodes, Used: usage.UsedInodes, Available: usage.FreeInodes},
	}}, nil
}

func (s *NodeServer) NodeGetCapabilities(context.Context, *csipb.NodeGetCapabilitiesRequest) (*csipb.NodeGetCapabilitiesResponse, error) {
	caps := []csipb.NodeServiceCapability_RPC_Type{
		csipb.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
		csipb.NodeServiceCapability_RPC_GET_VOLUME_STATS,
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

// requestedFilesystem is the filesystem a stage asks for: ext4 when the claim
// names no type, the mkfs options of its StorageClass, its mount options.
func requestedFilesystem(req *csipb.NodeStageVolumeRequest) (fsType string, mkfsOptions, mountOptions []string) {
	mnt := req.GetVolumeCapability().GetMount()
	fsType = mnt.GetFsType()
	if fsType == "" {
		fsType = "ext4"
	}
	return fsType, strings.Fields(req.GetVolumeContext()[mkfsOptionsContextKey]), mnt.GetMountFlags()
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

func validateISCSIAuth(auth ISCSIAuth) error {
	if (auth.Username == "") != (auth.Secret == "") {
		return status.Error(codes.FailedPrecondition, "iSCSI CHAP username and secret must be set together")
	}
	return nil
}
