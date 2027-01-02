package wdclient

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/server/constants"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/version"
)

// masterVolumeProvider implements VolumeLocationProvider by querying master
// This is rarely called since master pushes updates proactively via KeepConnected stream
type masterVolumeProvider struct {
	masterClient *MasterClient
}

func isCanceledErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if statusErr, ok := status.FromError(err); ok {
		switch statusErr.Code() {
		case codes.Canceled, codes.DeadlineExceeded:
			return true
		}
	}
	return false
}

func isDeadlineExceededErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	statusErr, ok := status.FromError(err)
	return ok && statusErr.Code() == codes.DeadlineExceeded
}

// LookupVolumeIds queries the master for volume locations (fallback when cache misses).
// Returns partial results with aggregated errors for volumes that failed.
// Retries on codes.Unavailable (e.g. master warming up after restart) with backoff.
func (p *masterVolumeProvider) LookupVolumeIds(ctx context.Context, volumeIds []string) (map[string][]Location, error) {
	var result map[string][]Location
	var lookupErrors []error

	glog.V(2).Infof("Looking up %d volumes from master: %v", len(volumeIds), volumeIds)

	retryErr := util.RetryWithBackoff(ctx, "lookup", 30*time.Second,
		func(err error) bool {
			st, ok := status.FromError(err)
			return ok && st.Code() == codes.Unavailable
		},
		func() error {
			result = make(map[string][]Location)
			lookupErrors = nil
			epoch := p.masterClient.mapEpoch()
			// Taken with the epoch: what the master answers is not cached over
			// locations learned and set aside while it was asked.
			asked := p.masterClient.vidMap.learnedSoFar()

			// Per-attempt timeout bounds both master resolution and the RPC
			// so a single attempt cannot consume the entire retry budget.
			timeoutCtx, cancel := context.WithTimeout(ctx, p.masterClient.grpcTimeout)
			defer cancel()

			master := p.masterClient.GetMaster(timeoutCtx)
			if master == "" {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return status.Errorf(codes.Unavailable, "no master available")
			}

			return pb.WithMasterClient(timeoutCtx, false, master, p.masterClient.grpcDialOption, false, func(client master_pb.SeaweedClient) error {
				resp, err := client.LookupVolume(timeoutCtx, &master_pb.LookupVolumeRequest{
					VolumeOrFileIds: volumeIds,
				})
				if err != nil {
					return err
				}

				for _, vidLoc := range resp.VolumeIdLocations {
					// Preserve per-volume errors from master response
					// These could indicate misconfiguration, volume deletion, etc.
					if vidLoc.Error != "" {
						lookupErrors = append(lookupErrors, fmt.Errorf("volume %s: %s", vidLoc.VolumeOrFileId, vidLoc.Error))
						glog.V(1).Infof("volume %s lookup error from master: %s", vidLoc.VolumeOrFileId, vidLoc.Error)
						continue
					}

					// Parse volume ID from response
					parts := strings.Split(vidLoc.VolumeOrFileId, ",")
					vidOnly := parts[0]
					vid, err := strconv.ParseUint(vidOnly, 10, 32)
					if err != nil {
						lookupErrors = append(lookupErrors, fmt.Errorf("volume %s: invalid volume ID format: %w", vidLoc.VolumeOrFileId, err))
						glog.Warningf("Failed to parse volume id '%s' from master response '%s': %v", vidOnly, vidLoc.VolumeOrFileId, err)
						continue
					}

					var locations []Location
					for _, masterLoc := range vidLoc.Locations {
						loc := Location{
							Url:               masterLoc.Url,
							PublicUrl:         masterLoc.PublicUrl,
							GrpcPort:          int(masterLoc.GrpcPort),
							DataCenter:        masterLoc.DataCenter,
							DataInRemote:      masterLoc.DataInRemote,
							ReadOnly:          masterLoc.ReadOnly,
							ReadOnlyCanDelete: masterLoc.ReadOnlyCanDelete,
						}
						locations = append(locations, loc)
					}
					p.masterClient.fillLocations(uint32(vid), locations, epoch, asked)

					if len(locations) > 0 {
						result[vidOnly] = locations
					}
				}
				return nil
			})
		})
	if retryErr != nil {
		return nil, retryErr
	}

	// Return partial results with detailed errors
	// Callers should check both result map and error
	if len(lookupErrors) > 0 {
		glog.V(2).Infof("MasterClient: looked up %d volumes, found %d, %d errors", len(volumeIds), len(result), len(lookupErrors))
		return result, fmt.Errorf("master volume lookup errors: %w", errors.Join(lookupErrors...))
	}

	glog.V(3).Infof("MasterClient: looked up %d volumes, found %d", len(volumeIds), len(result))
	return result, nil
}

// MasterClient connects to master servers and maintains volume location cache
// It receives real-time updates via KeepConnected streaming and uses vidMapClient for caching
type MasterClient struct {
	*vidMapClient // Embedded cache with shared logic

	FilerGroup        string
	clientType        string
	clientHost        pb.ServerAddress
	rack              string
	currentMaster     pb.ServerAddress
	lastServedMaster  pb.ServerAddress
	currentMasterLock sync.RWMutex
	masters           pb.ServerDiscovery
	mastersLock       sync.Mutex
	// refreshLock serializes SRV refreshes so an older lookup finishing
	// second cannot overwrite a newer saved list.
	refreshLock          sync.Mutex
	grpcDialOption       grpc.DialOption
	grpcTimeout          time.Duration // Timeout for gRPC calls to master
	OnPeerUpdate         func(update *master_pb.ClusterNodeUpdate, startFrom time.Time)
	OnPeerUpdateLock     sync.RWMutex
	OnLockRingUpdate     func(update *master_pb.LockRingUpdate)
	OnLockRingUpdateLock sync.RWMutex
	OnMasterChange       func(previous, current pb.ServerAddress)
	OnMasterChangeLock   sync.RWMutex
	// OnVolumeLocationChange hears, per pushed message, the vids loc added and
	// the vids loc no longer serves in any form.
	OnVolumeLocationChange     func(loc Location, addedVids, deletedVids []uint32)
	OnVolumeLocationChangeLock sync.RWMutex
	// OnVolumeWritableChange hears the vids the master stopped or resumed
	// assigning writes to.
	OnVolumeWritableChange     func(loc Location, unwritableVids, writableVids []uint32)
	OnVolumeWritableChangeLock sync.RWMutex
	// OnVidMapReset fires when a (re)connect makes the master re-tell its view;
	// removals made while disconnected are never pushed.
	OnVidMapReset     func()
	OnVidMapResetLock sync.RWMutex

	// streamLock publishes the stream only after its registration send, so a
	// leave sent afterwards never races that send.
	streamLock      sync.Mutex
	stream          master_pb.Seaweed_KeepConnectedClient
	endStream       context.CancelCauseFunc // ends stream
	leavingLockRing bool
	outOfLockRing   bool // see StayOutOfLockRing

	// announceCh, when non-nil, gates the registration send that adds this
	// client to the master's list, so a server can connect and query masters
	// before it is ready to be routed to.
	announceCh chan struct{}

	lancePort  uint32
	lanceTLS   bool
	s3Endpoint string
	s3Port     uint32
	s3TLS      bool

	// silentMasters holds, by http address, until when tryAllMasters leaves
	// out each master this client left because it stopped answering, while
	// there are other masters to try. Only the goroutine that keeps the
	// client connected uses it.
	silentMasters map[string]time.Time

	// view is the whole view of the volume servers the vid map holds, from
	// the leader's first pulse, which follows the volume locations a leader
	// tells a client that connects, until the map resets for another leader.
	viewLock sync.Mutex
	view     volumeServerView
}

type volumeServerView struct {
	master     pb.ServerAddress
	generation uint64 // the vid map generation the view fills
	wholeSince time.Time
	heardAt    time.Time
	warmedUp   bool
	// removedAt is when the leader last told of volumes leaving a server.
	removedAt map[string]time.Time
}

// viewRemovalGrace is how shortly before the view ends a server may have had
// volumes removed and still count as in it: a leader that shuts down drops
// each server's volumes from its topology, and tells its clients, as it
// closes the server's stream.
const viewRemovalGrace = constants.MasterPulsePeriod

// VolumeServerView is the whole view of the volume servers a master client
// holds.
type VolumeServerView struct {
	// Servers hold volumes or ec shards in the view, or had some removed
	// within viewRemovalGrace before HeardAt.
	Servers []pb.ServerAddress
	// From is the leader that told it, WholeSince when its first pulse
	// arrived, and HeardAt when the client last heard from it.
	From       pb.ServerAddress
	WholeSince time.Time
	HeardAt    time.Time
	// WarmedUp is set once From has told that its warm-up is over.
	WarmedUp bool
}

// VolumeServerView returns the whole view of the volume servers the vid map
// holds, or nothing while it holds none.
func (mc *MasterClient) VolumeServerView() VolumeServerView {
	// Held over the vid map read as well: a removal is noted before the
	// server's locations leave the map, so it is in one read or the other.
	mc.viewLock.Lock()
	defer mc.viewLock.Unlock()
	view := mc.view
	var removed []pb.ServerAddress
	for server, at := range view.removedAt {
		if view.heardAt.Sub(at) <= viewRemovalGrace {
			removed = append(removed, pb.ServerAddress(server))
		}
	}
	if view.heardAt.IsZero() {
		return VolumeServerView{}
	}
	servers, current := mc.vidMapClient.serversLearnedIn(view.generation)
	if current != view.generation {
		return VolumeServerView{}
	}
	for _, server := range removed {
		if !slices.ContainsFunc(servers, server.Equals) {
			servers = append(servers, server)
		}
	}
	return VolumeServerView{Servers: servers, From: view.master, WholeSince: view.wholeSince, HeardAt: view.heardAt, WarmedUp: view.warmedUp}
}

// heardWholeView notes that a message from master after its first pulse,
// which arrived at heardAt, has been applied: the vid map holds the whole view
// master told, as of heardAt. Not as of the end of applying it, however long
// that took, which would age out the removals the message brought. warmedUp is
// whether the message told that master's warm-up is over.
func (mc *MasterClient) heardWholeView(master pb.ServerAddress, heardAt time.Time, warmedUp bool) {
	mc.viewLock.Lock()
	defer mc.viewLock.Unlock()
	if mc.view.heardAt.IsZero() || !mc.view.master.Equals(master) {
		mc.view = volumeServerView{master: master, generation: mc.vidMapClient.currentGeneration(), wholeSince: heardAt}
	}
	mc.view.heardAt = heardAt
	mc.view.warmedUp = mc.view.warmedUp || warmedUp
}

// forgetView drops the whole view, which then counts only once a leader's
// first pulse starts it over.
func (mc *MasterClient) forgetView() {
	mc.viewLock.Lock()
	defer mc.viewLock.Unlock()
	mc.view = volumeServerView{}
}

// noteRemoval notes that the leader of the whole view told of volumes leaving
// server.
func (mc *MasterClient) noteRemoval(server pb.ServerAddress) {
	mc.viewLock.Lock()
	defer mc.viewLock.Unlock()
	if mc.view.heardAt.IsZero() {
		return
	}
	if mc.view.removedAt == nil {
		mc.view.removedAt = make(map[string]time.Time)
	}
	// A removal VolumeServerView no longer counts never counts again, as the
	// view is only heard later.
	for gone, at := range mc.view.removedAt {
		if mc.view.heardAt.Sub(at) > viewRemovalGrace {
			delete(mc.view.removedAt, gone)
		}
	}
	mc.view.removedAt[server.ToHttpAddress()] = time.Now()
}

// SetAnnounceCh sets a channel that must be closed before this client
// registers itself on the master.
func (mc *MasterClient) SetAnnounceCh(ch chan struct{}) {
	mc.announceCh = ch
}

// SetLancePort advertises the port this S3 gateway serves its Lance Namespace
// on, and whether over TLS. Must be called before KeepConnectedToMaster starts.
func (mc *MasterClient) SetLancePort(port uint32, tls bool) {
	mc.lancePort = port
	mc.lanceTLS = tls
}

// SetS3Endpoint advertises the URL this S3 gateway serves the S3 API on. Must
// be called before KeepConnectedToMaster starts.
func (mc *MasterClient) SetS3Endpoint(endpoint string) {
	mc.s3Endpoint = endpoint
}

// SetS3Port advertises the port this S3 gateway itself serves the S3 API on, for
// other gateways. Must be called before KeepConnectedToMaster starts.
func (mc *MasterClient) SetS3Port(port uint32, tls bool) {
	mc.s3Port, mc.s3TLS = port, tls
}

// ListMasters returns the configured master addresses without waiting for a
// connection, for callers that run before KeepConnectedToMaster is connected.
func (mc *MasterClient) ListMasters() []pb.ServerAddress {
	mc.refreshMasters()
	return mc.masterInstances()
}

// ListCachedMasters returns the most recently resolved master addresses
// without a fresh SRV lookup, for callers on a deadline that cannot wait for
// DNS.
func (mc *MasterClient) ListCachedMasters() []pb.ServerAddress {
	return mc.masterInstances()
}

// refreshMasters resolves the SRV record outside mastersLock so a slow DNS
// lookup does not stall masterInstances readers; the lock only covers saving
// the resolved list. refreshLock is held across lookup and save so
// overlapping refreshes keep resolution order.
func (mc *MasterClient) refreshMasters() {
	mc.refreshLock.Lock()
	defer mc.refreshLock.Unlock()
	newList := mc.masters.LookupSrvInstances()
	if newList == nil {
		return
	}
	mc.mastersLock.Lock()
	defer mc.mastersLock.Unlock()
	mc.masters.SetInstances(newList)
}

// masterInstances returns a consistent copy of the configured masters,
// serialized against SRV refreshes.
func (mc *MasterClient) masterInstances() []pb.ServerAddress {
	mc.mastersLock.Lock()
	defer mc.mastersLock.Unlock()
	return mc.masters.GetInstances()
}

func NewMasterClient(grpcDialOption grpc.DialOption, filerGroup string, clientType string, clientHost pb.ServerAddress, clientDataCenter string, rack string, masters pb.ServerDiscovery) *MasterClient {
	mc := &MasterClient{
		FilerGroup:     filerGroup,
		clientType:     clientType,
		clientHost:     clientHost,
		rack:           rack,
		masters:        masters,
		grpcDialOption: grpcDialOption,
		grpcTimeout:    5 * time.Second, // Default: 5 seconds for gRPC calls to master
	}

	// Create provider that references this MasterClient
	provider := &masterVolumeProvider{masterClient: mc}

	// Initialize embedded vidMapClient with the provider and default cache size
	mc.vidMapClient = newVidMapClient(provider, clientDataCenter, DefaultVidMapCacheSize)

	return mc
}

// SetRack is for before the client connects.
func (mc *MasterClient) SetRack(rack string) {
	mc.rack = rack
}

func (mc *MasterClient) SetOnPeerUpdateFn(onPeerUpdate func(update *master_pb.ClusterNodeUpdate, startFrom time.Time)) {
	mc.OnPeerUpdateLock.Lock()
	mc.OnPeerUpdate = onPeerUpdate
	mc.OnPeerUpdateLock.Unlock()
}

func (mc *MasterClient) SetOnLockRingUpdateFn(fn func(update *master_pb.LockRingUpdate)) {
	mc.OnLockRingUpdateLock.Lock()
	mc.OnLockRingUpdate = fn
	mc.OnLockRingUpdateLock.Unlock()
}

func (mc *MasterClient) SetOnMasterChangeFn(fn func(previous, current pb.ServerAddress)) {
	mc.OnMasterChangeLock.Lock()
	mc.OnMasterChange = fn
	mc.OnMasterChangeLock.Unlock()
}

func (mc *MasterClient) SetOnVolumeLocationChangeFn(fn func(loc Location, addedVids, deletedVids []uint32)) {
	mc.OnVolumeLocationChangeLock.Lock()
	mc.OnVolumeLocationChange = fn
	mc.OnVolumeLocationChangeLock.Unlock()
}

func (mc *MasterClient) SetOnVolumeWritableChangeFn(fn func(loc Location, unwritableVids, writableVids []uint32)) {
	mc.OnVolumeWritableChangeLock.Lock()
	mc.OnVolumeWritableChange = fn
	mc.OnVolumeWritableChangeLock.Unlock()
}

func (mc *MasterClient) SetOnVidMapResetFn(fn func()) {
	mc.OnVidMapResetLock.Lock()
	mc.OnVidMapReset = fn
	mc.OnVidMapResetLock.Unlock()
}

// resetVidMap starts a new vid map generation and tells OnVidMapReset.
func (mc *MasterClient) resetVidMap() {
	mc.vidMapClient.resetVidMap()
	mc.viewLock.Lock()
	mc.view = volumeServerView{}
	mc.viewLock.Unlock()
	mc.OnVidMapResetLock.RLock()
	fn := mc.OnVidMapReset
	mc.OnVidMapResetLock.RUnlock()
	if fn != nil {
		fn()
	}
}

// masterSilenceTimeout is how long a client waits for the next message from
// a master before it gives up on that master and reconnects: for the answer
// to its registration, which any master sends at once, and after that while
// the master pulses (an empty response every constants.MasterPulsePeriod while
// it leads). A master that does not pulse is not timed out past that answer.
var masterSilenceTimeout = 3 * constants.MasterPulsePeriod

// errMasterSilent ends a master stream that stayed silent past
// masterSilenceTimeout.
var errMasterSilent = errors.New("master went silent")

// errRegisterAgain ends a master stream for another one to the same master.
var errRegisterAgain = errors.New("registering again")

// heldLeaderCheckInterval is how often a client that has not announced itself
// yet asks whether its master still leads.
const heldLeaderCheckInterval = time.Second

// silentMasterSkip is how long tryAllMasters leaves out a master the client
// left because it stopped answering: one master silence period. Until they
// elect a new leader the followers still name the stopped one, and their
// election timeout (10s by default) started when they last heard from it,
// before this client noticed.
var silentMasterSkip = 3 * constants.MasterPulsePeriod

// leftSilentMaster starts the skip of master, which the client just left
// because it stopped answering. Each such master keeps its own skip, so one
// more going silent does not end the skip of an earlier one; skips that are
// over are dropped.
func (mc *MasterClient) leftSilentMaster(master pb.ServerAddress) {
	now := time.Now()
	for m, until := range mc.silentMasters {
		if !now.Before(until) {
			delete(mc.silentMasters, m)
		}
	}
	if mc.silentMasters == nil {
		mc.silentMasters = make(map[string]time.Time)
	}
	mc.silentMasters[master.ToHttpAddress()] = now.Add(silentMasterSkip)
}

// skipsSilentMaster reports whether tryAllMasters leaves master out as one
// the client left because it stopped answering: until its silentMasterSkip
// is over, and while masters holds one that is not skipped to try.
func (mc *MasterClient) skipsSilentMaster(master pb.ServerAddress, masters []pb.ServerAddress) bool {
	now := time.Now()
	skipping := func(m pb.ServerAddress) bool {
		until, ok := mc.silentMasters[m.ToHttpAddress()]
		return ok && now.Before(until)
	}
	return skipping(master) && slices.ContainsFunc(masters, func(m pb.ServerAddress) bool { return !skipping(m) })
}

func (mc *MasterClient) tryAllMasters(ctx context.Context) {
	var nextHintedLeader, redirectedFrom pb.ServerAddress
	// A canceled client keeps an address for unary queries (see below), so
	// give back the redirecting master if the hinted leader never answered.
	defer func() {
		if ctx.Err() != nil && redirectedFrom != "" && mc.getCurrentMaster() == "" {
			mc.setCurrentMaster(redirectedFrom)
		}
	}()
	// Keyed by the address dialed: a leader hint names the grpc port
	// ("host:port.grpcPort") where the configured list may leave it at the
	// default, so both forms of one master match, while a hint naming another
	// grpc port than the one that failed is still followed.
	failedMasters := make(map[string]struct{})
	failed := func(master pb.ServerAddress) bool {
		_, ok := failedMasters[master.ToGrpcAddress()]
		return ok
	}
	markFailed := func(master pb.ServerAddress) {
		failedMasters[master.ToGrpcAddress()] = struct{}{}
	}
	mc.refreshMasters()
	masterAddrs := mc.masterInstances()
	// Dialing a master that just went silent again would only wait out
	// another timeout, and a follower that has not seen the election yet
	// would lead back to it.
	skip := func(master pb.ServerAddress) bool {
		return failed(master) || mc.skipsSilentMaster(master, masterAddrs)
	}
	for _, master := range masterAddrs {
		if skip(master) {
			continue
		}
		nextHintedLeader = mc.tryConnectToMaster(ctx, master)
		if nextHintedLeader == "" {
			// Its stream ended or never started: a stale hint from another
			// master must not lead back to it this cycle.
			markFailed(master)
		}
		for nextHintedLeader != "" {
			if skip(nextHintedLeader) {
				break // don't follow redirect to a known-unreachable master
			}
			select {
			case <-ctx.Done():
				glog.V(0).Infof("Connection attempt to all masters stopped: %v", ctx.Err())
				return
			default:
				target := nextHintedLeader
				// the redirecting master cannot serve leader-only calls
				if current := mc.getCurrentMaster(); current != "" {
					redirectedFrom = current
				}
				mc.setCurrentMaster("")
				nextHintedLeader = mc.tryConnectToMaster(ctx, target)
				if nextHintedLeader == "" {
					// connection to target failed; remember it so we skip
					// stale redirects pointing back to it this cycle
					markFailed(target)
				}
			}
		}
		// After a canceled disconnect the last master still answers unary
		// queries (e.g. the metadata-log flush during filer shutdown), so
		// only clear the serving address on an unintended disconnect.
		if ctx.Err() == nil {
			mc.setCurrentMaster("")
			redirectedFrom = ""
		}
	}
}

func (mc *MasterClient) tryConnectToMaster(ctx context.Context, master pb.ServerAddress) (nextHintedLeader pb.ServerAddress) {
	glog.V(1).Infof("%s.%s masterClient Connecting to master %v", mc.FilerGroup, mc.clientType, master)
	stats.MasterClientConnectCounter.WithLabelValues("total").Inc()
	connectStartTime := time.Now()
	gprcErr := pb.WithMasterClient(context.Background(), true, master, mc.grpcDialOption, false, func(client master_pb.SeaweedClient) error {
		ctx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)

		stream, err := client.KeepConnected(ctx)
		if err != nil {
			glog.V(1).Infof("%s.%s masterClient failed to keep connected to %s: %v", mc.FilerGroup, mc.clientType, master, err)
			stats.MasterClientConnectCounter.WithLabelValues(stats.FailedToKeepConnected).Inc()
			return err
		}
		glog.V(1).Infof("%s.%s masterClient gRPC stream established to %s in %v", mc.FilerGroup, mc.clientType, master, time.Since(connectStartTime))

		if mc.announceCh != nil {
			select {
			case <-mc.announceCh:
			default:
				// The stream is usable for queries before registration, so
				// callers blocked in GetMaster (e.g. loading a chunked
				// filer.conf during startup) proceed while the announce gate
				// still holds, at the leader once there is one. Otherwise wait for the first answer: a follower
				// only names the leader, and queries sent to it fail with
				// "Not current leader".
				for held := true; held; {
					leader, err := askForLeader(ctx, client)
					if err != nil {
						return err
					}
					if leader != "" && !master.Equals(leader) {
						nextHintedLeader = leader
						return nil
					}
					mc.setCurrentMaster(master)
					select {
					case <-mc.announceCh:
						held = false
					case <-time.After(heldLeaderCheckInterval):
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			}
		}

		mc.streamLock.Lock()
		err = stream.Send(&master_pb.KeepConnectedRequest{
			FilerGroup:    mc.FilerGroup,
			DataCenter:    mc.GetDataCenter(),
			Rack:          mc.rack,
			ClientType:    mc.clientType,
			ClientAddress: string(mc.clientHost),
			Version:       version.Version(),
			LeaveLockRing: mc.leavingLockRing || mc.outOfLockRing,
			LancePort:     mc.lancePort,
			LanceTls:      mc.lanceTLS,
			S3Endpoint:    mc.s3Endpoint,
			S3Port:        mc.s3Port,
			S3Tls:         mc.s3TLS,
		})
		if err == nil {
			mc.stream, mc.endStream = stream, cancel
		}
		mc.streamLock.Unlock()
		if err != nil {
			glog.V(0).Infof("%s.%s masterClient failed to send to %s: %v", mc.FilerGroup, mc.clientType, master, err)
			stats.MasterClientConnectCounter.WithLabelValues(stats.FailedToSend).Inc()
			return err
		}
		defer func() {
			mc.streamLock.Lock()
			if mc.stream == stream {
				mc.stream, mc.endStream = nil, nil
			}
			mc.streamLock.Unlock()
		}()
		glog.V(1).Infof("%s.%s masterClient Connected to %v", mc.FilerGroup, mc.clientType, master)

		// A master that stops answering without closing the connection (a
		// stopped process, a hung host) would hold the stream until gRPC
		// keepalive gives up on the connection, more than a minute later.
		// The clock runs only while waiting for a message: handling one is not
		// silence.
		silenceTimeout := masterSilenceTimeout
		silence := time.AfterFunc(silenceTimeout, func() { cancel(errMasterSilent) })
		defer silence.Stop()
		pulsing := false
		var receivedAt time.Time // when the message recv last returned arrived
		recv := func() (*master_pb.KeepConnectedResponse, error) {
			if pulsing {
				silence.Reset(silenceTimeout)
			}
			resp, err := stream.Recv()
			receivedAt = time.Now()
			silence.Stop()
			if err == nil && proto.Size(resp) == 0 {
				pulsing = true
			}
			return resp, err
		}
		recvFailed := func(err error) error {
			switch {
			case errors.Is(context.Cause(ctx), errMasterSilent):
				glog.V(0).Infof("%s.%s masterClient heard nothing from %s for %v, reconnecting", mc.FilerGroup, mc.clientType, master, silenceTimeout)
				stats.MasterClientConnectCounter.WithLabelValues(stats.FailedToReceive).Inc()
				mc.leftSilentMaster(master)
				if mc.skipsSilentMaster(master, mc.masterInstances()) {
					glog.V(0).Infof("%s.%s masterClient tries the other masters before %s again for %v", mc.FilerGroup, mc.clientType, master, silentMasterSkip)
				}
			case errors.Is(context.Cause(ctx), errRegisterAgain):
				nextHintedLeader = master
			case isCanceledErr(err) || ctx.Err() != nil:
				glog.V(1).Infof("%s.%s masterClient stream closed from %s: %v", mc.FilerGroup, mc.clientType, master, err)
			case status.Code(err) == codes.ResourceExhausted:
				// The master dropped an update to this client, so the vid
				// map misses it: the view no longer counts, not even until
				// the next stream starts it over.
				glog.V(0).Infof("%s.%s masterClient missed updates from %s, reconnecting: %v", mc.FilerGroup, mc.clientType, master, err)
				stats.MasterClientConnectCounter.WithLabelValues(stats.FailedToReceive).Inc()
				mc.forgetView()
			default:
				glog.V(0).Infof("%s.%s masterClient failed to receive from %s: %v", mc.FilerGroup, mc.clientType, master, err)
				stats.MasterClientConnectCounter.WithLabelValues(stats.FailedToReceive).Inc()
			}
			return err
		}

		resp, err := recv()
		if err != nil {
			return recvFailed(err)
		}

		// check if it is the leader to determine whether to reset the vidMap
		if resp.VolumeLocation != nil {
			if resp.VolumeLocation.Leader != "" && !master.Equals(pb.ServerAddress(resp.VolumeLocation.Leader)) {
				glog.V(1).Infof("master %v redirected to leader %v", master, resp.VolumeLocation.Leader)
				nextHintedLeader = pb.ServerAddress(resp.VolumeLocation.Leader)
				stats.MasterClientConnectCounter.WithLabelValues(stats.RedirectedToLeader).Inc()
				return nil
			}
			mc.resetVidMap()
			mc.updateVidMap(resp)
		} else {
			// First message from master is not VolumeLocation (e.g., ClusterNodeUpdate)
			// Still need to reset cache to ensure we don't use stale data from previous master
			mc.resetVidMap()
		}
		if previous := mc.markServingMaster(master); previous != "" {
			mc.OnMasterChangeLock.RLock()
			if mc.OnMasterChange != nil {
				glog.V(0).Infof("%s.%s masterClient master changed %s -> %s", mc.FilerGroup, mc.clientType, previous, master)
				mc.OnMasterChange(previous, master)
			}
			mc.OnMasterChangeLock.RUnlock()
		}

		for {
			resp, err := recv()
			if err != nil {
				return recvFailed(err)
			}

			if resp.VolumeLocation != nil {
				// Check for leader change during the stream
				// If master announces a new leader, reconnect to it
				if currentMaster := mc.GetMaster(ctx); resp.VolumeLocation.Leader != "" && !currentMaster.Equals(pb.ServerAddress(resp.VolumeLocation.Leader)) {
					glog.V(1).Infof("currentMaster %v redirected to leader %v", currentMaster, resp.VolumeLocation.Leader)
					nextHintedLeader = pb.ServerAddress(resp.VolumeLocation.Leader)
					stats.MasterClientConnectCounter.WithLabelValues(stats.RedirectedToLeader).Inc()
					// A master that stopped leading may have dropped an update
					// to this client, or left one undelivered, just before it
					// said so. The leader it names is elected already, so a
					// warm-up that could use this view has taken it.
					mc.forgetView()
					return nil
				}
				mc.updateVidMap(resp)
			}
			if resp.ClusterNodeUpdate != nil {
				update := resp.ClusterNodeUpdate
				if update.NodeType == cluster.FilerType {
					pb.NoteListedFiler(pb.ServerAddress(update.Address))
				}
				mc.OnPeerUpdateLock.RLock()
				if mc.OnPeerUpdate != nil {
					if update.FilerGroup == mc.FilerGroup {
						if update.IsAdd {
							glog.V(0).Infof("+ %s@%s noticed %s.%s %s\n", mc.clientType, mc.clientHost, update.FilerGroup, update.NodeType, update.Address)
						} else {
							glog.V(0).Infof("- %s@%s noticed %s.%s %s\n", mc.clientType, mc.clientHost, update.FilerGroup, update.NodeType, update.Address)
						}
						stats.MasterClientConnectCounter.WithLabelValues(stats.OnPeerUpdate).Inc()
						mc.OnPeerUpdate(update, time.Now())
					}
				}
				mc.OnPeerUpdateLock.RUnlock()
			}
			if resp.LockRingUpdate != nil {
				update := resp.LockRingUpdate
				for _, filer := range update.Servers {
					pb.NoteListedFiler(pb.ServerAddress(filer))
				}
				mc.OnLockRingUpdateLock.RLock()
				if mc.OnLockRingUpdate != nil {
					if update.FilerGroup == mc.FilerGroup {
						glog.V(0).Infof("LockRing: %s@%s received ring update v%d: %v", mc.clientType, mc.clientHost, update.Version, update.Servers)
						mc.OnLockRingUpdate(update)
					}
				}
				mc.OnLockRingUpdateLock.RUnlock()
			}
			// Only once the message is applied does the vid map hold the
			// whole view as of when it arrived.
			if pulsing {
				mc.heardWholeView(master, receivedAt, resp.WarmedUp)
			}
			if err := ctx.Err(); err != nil {
				if isCanceledErr(err) {
					glog.V(1).Infof("Connection attempt to master stopped: %v", err)
				} else {
					glog.V(0).Infof("Connection attempt to master stopped: %v", err)
				}
				return err
			}
		}
	})
	if gprcErr != nil {
		if isCanceledErr(gprcErr) || ctx.Err() != nil {
			glog.V(1).Infof("%s.%s masterClient connection closed to %v: %v", mc.FilerGroup, mc.clientType, master, gprcErr)
			return nextHintedLeader
		}
		stats.MasterClientConnectCounter.WithLabelValues(stats.Failed).Inc()
		glog.V(1).Infof("%s.%s masterClient failed to connect with master %v: %v", mc.FilerGroup, mc.clientType, master, gprcErr)
	}
	return nextHintedLeader
}

// LeaveLockRing asks the master to drop this client from the lock ring while it
// stays connected, and keeps it out of the ring on any later reconnect.
func (mc *MasterClient) LeaveLockRing() error {
	mc.streamLock.Lock()
	defer mc.streamLock.Unlock()
	mc.leavingLockRing = true
	return mc.sendLeaveLocked()
}

// StayOutOfLockRing does the same until it is called with false. A master adds a
// client to the ring when it registers, so that has the client register again.
func (mc *MasterClient) StayOutOfLockRing(out bool) error {
	mc.streamLock.Lock()
	defer mc.streamLock.Unlock()
	if mc.outOfLockRing == out {
		return nil
	}
	mc.outOfLockRing = out
	if out {
		return mc.sendLeaveLocked()
	}
	if mc.endStream != nil {
		mc.endStream(errRegisterAgain)
	}
	return nil
}

// sendLeaveLocked holds streamLock over the send: a stream takes one at a time.
func (mc *MasterClient) sendLeaveLocked() error {
	if mc.stream == nil {
		return nil
	}
	return mc.stream.Send(&master_pb.KeepConnectedRequest{LeaveLockRing: true})
}

// IsRegistered reports whether this client has told a master that it is there,
// on a stream that has not ended.
func (mc *MasterClient) IsRegistered() bool {
	mc.streamLock.Lock()
	defer mc.streamLock.Unlock()
	return mc.stream != nil
}

// addedVids indexes added ids that are also being removed. A volume moved
// between a server's disks is reported both ways in one message, and the server
// still has it -- acting on the removal would drop a good location, whichever
// order the two lists happen to be applied in. Empty unless both lists are
// non-empty, so the full id list a client gets on connect costs nothing.
func addedVids(added, removed []uint32) map[uint32]struct{} {
	if len(added) == 0 || len(removed) == 0 {
		return nil
	}
	index := make(map[uint32]struct{}, len(added))
	for _, vid := range added {
		index[vid] = struct{}{}
	}
	return index
}

// updateVidMap applies a KeepConnectedResponse volume-location message to the
// local vidMap. NewVids adds the entries; RemoteVids names the subset of them
// backed by remote storage, which is added with DataInRemote so read paths can
// prefer the cheap local replica. DeletedVids drops the named entry unless the
// same message also added it back (volume moved between this server's disks).
// EC vid changes go through the parallel addEcLocation / deleteEcLocation pair.
func (mc *MasterClient) updateVidMap(resp *master_pb.KeepConnectedResponse) {
	if resp.VolumeLocation.IsEmptyUrl() {
		glog.V(0).Infof("updateVidMap ignore short heartbeat: %+v", resp)
		return
	}
	// process new volume location
	loc := Location{
		Url:        resp.VolumeLocation.Url,
		PublicUrl:  resp.VolumeLocation.PublicUrl,
		DataCenter: resp.VolumeLocation.DataCenter,
		GrpcPort:   int(resp.VolumeLocation.GrpcPort),
	}
	if len(resp.VolumeLocation.DeletedVids) > 0 || len(resp.VolumeLocation.DeletedEcVids) > 0 {
		mc.noteRemoval(loc.ServerAddress())
	}
	stillOnServer := addedVids(resp.VolumeLocation.NewVids, resp.VolumeLocation.DeletedVids)
	// RemoteVids repeats ids NewVids already carries, so the tier is settled
	// before anything is written rather than adding each one twice.
	var remoteVids map[uint32]struct{}
	if len(resp.VolumeLocation.RemoteVids) > 0 {
		remoteVids = make(map[uint32]struct{}, len(resp.VolumeLocation.RemoteVids))
		for _, vid := range resp.VolumeLocation.RemoteVids {
			remoteVids[vid] = struct{}{}
		}
	}
	var readOnlyVids map[uint32]struct{}
	if len(resp.VolumeLocation.ReadOnlyVids) > 0 {
		readOnlyVids = make(map[uint32]struct{}, len(resp.VolumeLocation.ReadOnlyVids))
		for _, vid := range resp.VolumeLocation.ReadOnlyVids {
			readOnlyVids[vid] = struct{}{}
		}
	}
	var readOnlyCanDeleteVids map[uint32]struct{}
	if len(resp.VolumeLocation.ReadOnlyCanDeleteVids) > 0 {
		readOnlyCanDeleteVids = make(map[uint32]struct{}, len(resp.VolumeLocation.ReadOnlyCanDeleteVids))
		for _, vid := range resp.VolumeLocation.ReadOnlyCanDeleteVids {
			readOnlyCanDeleteVids[vid] = struct{}{}
		}
	}
	for _, newVid := range resp.VolumeLocation.NewVids {
		if _, isRemote := remoteVids[newVid]; isRemote {
			continue
		}
		newLoc := loc
		if _, isReadOnly := readOnlyVids[newVid]; isReadOnly {
			newLoc.ReadOnly = true
		}
		if _, canDelete := readOnlyCanDeleteVids[newVid]; canDelete {
			newLoc.ReadOnlyCanDelete = true
		}
		glog.V(2).Infof("%s.%s: %s masterClient adds volume %d", mc.FilerGroup, mc.clientType, newLoc.Url, newVid)
		mc.addLocation(newVid, newLoc)
	}
	for _, remoteVid := range resp.VolumeLocation.RemoteVids {
		remoteLoc := loc
		remoteLoc.DataInRemote = true
		if _, isReadOnly := readOnlyVids[remoteVid]; isReadOnly {
			remoteLoc.ReadOnly = true
		}
		if _, canDelete := readOnlyCanDeleteVids[remoteVid]; canDelete {
			remoteLoc.ReadOnlyCanDelete = true
		}
		glog.V(2).Infof("%s.%s: %s masterClient adds remote volume %d", mc.FilerGroup, mc.clientType, remoteLoc.Url, remoteVid)
		mc.addLocation(remoteVid, remoteLoc)
	}
	for _, deletedVid := range resp.VolumeLocation.DeletedVids {
		if _, moved := stillOnServer[deletedVid]; moved {
			continue
		}
		glog.V(2).Infof("%s.%s: %s masterClient removes volume %d", mc.FilerGroup, mc.clientType, loc.Url, deletedVid)
		mc.deleteLocation(deletedVid, loc)
	}
	stillOnServerEc := addedVids(resp.VolumeLocation.NewEcVids, resp.VolumeLocation.DeletedEcVids)
	for _, newEcVid := range resp.VolumeLocation.NewEcVids {
		glog.V(2).Infof("%s.%s: %s masterClient adds ec volume %d", mc.FilerGroup, mc.clientType, loc.Url, newEcVid)
		mc.addEcLocation(newEcVid, loc)
	}
	for _, deletedEcVid := range resp.VolumeLocation.DeletedEcVids {
		if _, moved := stillOnServerEc[deletedEcVid]; moved {
			continue
		}
		glog.V(2).Infof("%s.%s: %s masterClient removes ec volume %d", mc.FilerGroup, mc.clientType, loc.Url, deletedEcVid)
		mc.deleteEcLocation(deletedEcVid, loc)
	}
	mc.notifyVolumeLocationChange(loc, resp.VolumeLocation)
	mc.notifyVolumeWritableChange(loc, resp.VolumeLocation)
	glog.V(1).Infof("updateVidMap(%s) %s.%s: %s volume add local: %d, remote: %d, del: %d, add ec: %d del ec: %d",
		resp.VolumeLocation.DataCenter, mc.FilerGroup, mc.clientType, loc.Url,
		len(resp.VolumeLocation.NewVids)-len(resp.VolumeLocation.RemoteVids),
		len(resp.VolumeLocation.RemoteVids),
		len(resp.VolumeLocation.DeletedVids), len(resp.VolumeLocation.NewEcVids),
		len(resp.VolumeLocation.DeletedEcVids))
}

// notifyVolumeLocationChange reports a removal only once loc serves the vid in
// no form, since ec.encode and ec.decode add the new form before removing the
// old one from the same server.
func (mc *MasterClient) notifyVolumeLocationChange(loc Location, vl *master_pb.VolumeLocation) {
	mc.OnVolumeLocationChangeLock.RLock()
	fn := mc.OnVolumeLocationChange
	mc.OnVolumeLocationChangeLock.RUnlock()
	if fn == nil {
		return
	}
	var added, deleted []uint32
	for _, vids := range [][]uint32{vl.NewVids, vl.RemoteVids, vl.NewEcVids} {
		added = append(added, vids...)
	}
	for _, vids := range [][]uint32{vl.DeletedVids, vl.DeletedEcVids} {
		for _, vid := range vids {
			if !mc.vidMap.hasLocation(vid, loc.Url) {
				deleted = append(deleted, vid)
			}
		}
	}
	if len(added) > 0 || len(deleted) > 0 {
		fn(loc, added, deleted)
	}
}

func (mc *MasterClient) notifyVolumeWritableChange(loc Location, vl *master_pb.VolumeLocation) {
	if len(vl.UnwritableVids) == 0 && len(vl.WritableVids) == 0 {
		return
	}
	mc.OnVolumeWritableChangeLock.RLock()
	fn := mc.OnVolumeWritableChange
	mc.OnVolumeWritableChangeLock.RUnlock()
	if fn != nil {
		fn(loc, vl.UnwritableVids, vl.WritableVids)
	}
}

func (mc *MasterClient) WithClient(ctx context.Context, streamingMode bool, fn func(client master_pb.SeaweedClient) error) error {
	getMasterF := func() pb.ServerAddress {
		return mc.GetMaster(ctx)
	}
	return mc.WithClientCustomGetMaster(ctx, getMasterF, streamingMode, fn)
}

// WithClientCustomGetMaster bounds the wait for a master leader by ctx, so a
// caller with a deadline is not parked for the length of an election. The dial
// still gets context.Background(): fn brings its own RPC context, so nothing
// here can attribute a cancellation to the shared connection.
func (mc *MasterClient) WithClientCustomGetMaster(ctx context.Context, getMasterF func() pb.ServerAddress, streamingMode bool, fn func(client master_pb.SeaweedClient) error) error {
	return util.RetryWithBackoff(ctx, "master grpc", util.RetryWaitTime, util.IsTransientError, func() error {
		master := getMasterF()
		if err := ctx.Err(); err != nil {
			return err
		}
		return pb.WithMasterClient(context.Background(), streamingMode, master, mc.grpcDialOption, false, func(client master_pb.SeaweedClient) error {
			return fn(client)
		})
	})
}

func (mc *MasterClient) getCurrentMaster() pb.ServerAddress {
	mc.currentMasterLock.RLock()
	defer mc.currentMasterLock.RUnlock()
	return mc.currentMaster
}

func (mc *MasterClient) setCurrentMaster(master pb.ServerAddress) {
	mc.currentMasterLock.Lock()
	mc.currentMaster = master
	mc.currentMasterLock.Unlock()
}

// markServingMaster records the master now serving this client and returns
// the previously served one when it differs. Unlike currentMaster,
// lastServedMaster survives the disconnected gap between reconnect attempts,
// so a leader change is still detected.
func (mc *MasterClient) markServingMaster(master pb.ServerAddress) (previous pb.ServerAddress) {
	mc.currentMasterLock.Lock()
	defer mc.currentMasterLock.Unlock()
	if mc.lastServedMaster != "" && !mc.lastServedMaster.Equals(master) {
		previous = mc.lastServedMaster
	}
	mc.currentMaster = master
	mc.lastServedMaster = master
	return
}

// GetMaster returns the current master address, blocking until connected.
//
// IMPORTANT: This method blocks until KeepConnectedToMaster successfully establishes
// a connection to a master server. If KeepConnectedToMaster hasn't been started in a
// background goroutine, this will block indefinitely (or until ctx is canceled).
//
// Typical initialization pattern:
//
//	mc := wdclient.NewMasterClient(...)
//	go mc.KeepConnectedToMaster(ctx)  // Start connection management
//	// ... later ...
//	master := mc.GetMaster(ctx)       // Will block until connected
//
// If called before KeepConnectedToMaster establishes a connection, this may cause
// unexpected timeouts in LookupVolumeIds and other operations that depend on it.
func (mc *MasterClient) GetMaster(ctx context.Context) pb.ServerAddress {
	mc.WaitUntilConnected(ctx)
	return mc.getCurrentMaster()
}

// GetMasters returns all configured master addresses, blocking until connected.
// See GetMaster() for important initialization contract details.
func (mc *MasterClient) GetMasters(ctx context.Context) []pb.ServerAddress {
	mc.WaitUntilConnected(ctx)
	return mc.masterInstances()
}

// ListMasterSet returns a set of configured master addresses keyed by their
// canonical http form. Unlike GetMasters this does not wait for a connection,
// so it is safe to call from admission paths that must stay non-blocking.
func (mc *MasterClient) ListMasterSet() map[string]struct{} {
	addrs := mc.masterInstances()
	set := make(map[string]struct{}, len(addrs))
	for _, a := range addrs {
		set[a.ToHttpAddress()] = struct{}{}
	}
	return set
}

// WaitUntilConnected blocks until a master connection is established or ctx is canceled.
// This does NOT initiate connections - it only waits for KeepConnectedToMaster to succeed.
func (mc *MasterClient) WaitUntilConnected(ctx context.Context) {
	attempts := 0
	for {
		select {
		case <-ctx.Done():
			return
		default:
			currentMaster := mc.getCurrentMaster()
			if currentMaster != "" {
				return
			}
			attempts++
			if attempts%100 == 0 { // Log every 100 attempts (roughly every 20 seconds)
				glog.V(0).Infof("%s.%s WaitUntilConnected still waiting for master connection (attempt %d)...", mc.FilerGroup, mc.clientType, attempts)
			}
			// Use select with time.After to respect context cancellation during sleep
			sleepDuration := time.Duration(rand.Int31n(200)) * time.Millisecond
			select {
			case <-ctx.Done():
				return
			case <-time.After(sleepDuration):
				// continue to next iteration
			}
		}
	}
}

func (mc *MasterClient) KeepConnectedToMaster(ctx context.Context) {
	glog.V(1).Infof("%s.%s masterClient bootstraps with masters %v", mc.FilerGroup, mc.clientType, mc.masters)
	reconnectCount := 0
	for {
		select {
		case <-ctx.Done():
			if isCanceledErr(ctx.Err()) {
				glog.V(1).Infof("Connection to masters stopped: %v", ctx.Err())
			} else {
				glog.V(0).Infof("Connection to masters stopped: %v", ctx.Err())
			}
			return
		default:
			reconnectStart := time.Now()
			if reconnectCount > 0 {
				glog.V(0).Infof("%s.%s masterClient reconnection attempt #%d", mc.FilerGroup, mc.clientType, reconnectCount)
			}
			mc.tryAllMasters(ctx)
			reconnectCount++
			glog.V(1).Infof("%s.%s masterClient connection cycle completed in %v, sleeping before retry",
				mc.FilerGroup, mc.clientType, time.Since(reconnectStart))
			time.Sleep(time.Second)
		}
	}
}

// askForLeader returns the leader a master knows, "" if it knows none.
func askForLeader(ctx context.Context, client master_pb.SeaweedClient) (pb.ServerAddress, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	resp, err := client.GetMasterConfiguration(ctx, &master_pb.GetMasterConfigurationRequest{})
	if status.Code(err) == codes.Unimplemented {
		return "", nil
	}
	return pb.ServerAddress(resp.GetLeader()), err
}

func (mc *MasterClient) FindLeaderFromOtherPeers(myMasterAddress pb.ServerAddress) (leader string) {
	for _, master := range mc.masterInstances() {
		if master == myMasterAddress {
			continue
		}
		if grpcErr := pb.WithMasterClient(context.Background(), false, master, mc.grpcDialOption, false, func(client master_pb.SeaweedClient) error {
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
			defer cancel()
			resp, err := client.GetMasterConfiguration(ctx, &master_pb.GetMasterConfigurationRequest{})
			if err != nil {
				return err
			}
			leader = resp.Leader
			return nil
		}); grpcErr != nil {
			glog.V(0).Infof("connect to %s: %v", master, grpcErr)
		}
		if leader != "" {
			glog.V(0).Infof("existing leader is %s", leader)
			return
		}
	}
	glog.V(0).Infof("No existing leader found!")
	return
}
