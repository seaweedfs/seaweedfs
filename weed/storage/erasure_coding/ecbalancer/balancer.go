// Package ecbalancer holds the EC-shard rebalancing policy shared by the shell
// ec.balance command and the admin EC balance worker. It is pure: callers build
// a Topology snapshot from their own structures, call Plan to get the list of
// shard Moves, and execute them their own way (inline RPCs in the shell, task
// proposals in the worker). Keeping the policy here stops the two callers from
// drifting apart.
package ecbalancer

import (
	"math"
	"slices"
	"sort"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

// Topology is a snapshot of EC shard placement to plan against. Build it with
// NewTopology + AddNode + (*Node).AddDisk/AddShards.
type Topology struct {
	nodes map[string]*Node
}

// volKey identifies an EC volume by (collection, id). A numeric volume id can be
// reused across collections, so the collection is part of the identity (see
// weed/storage/store_ec_attach_reservation.go); keying shards by id alone would
// merge unrelated volumes and could dedup/move shards across collections.
type volKey struct {
	collection string
	vid        uint32
}

// Node is a volume server in the snapshot. Fields are set through the builder
// methods; only its identity is read back (via Move).
type Node struct {
	id   string
	host string // physical machine (host/IP); nodes sharing a host are one fault domain
	dc   string
	rack string // composite rack key (e.g. "dc1:rack1")

	freeSlots int
	// noReceive marks a node that refused shards (e.g. answered "no space
	// left"): it stays usable as a move source but is never picked as a target,
	// regardless of what its freeSlots say.
	noReceive bool
	disks     map[uint32]*disk
	// sourceOnly disks give shards away, and the slots this frees are no room
	// for other shards: the disk is of another type than the balanced one.
	sourceOnly map[uint32]bool
	shards     map[volKey]*volumeShards
	machine    *machine // set by buildRacks
}

type disk struct {
	diskID     uint32
	diskType   string
	tags       []string // placement tags, for preferred-tag tiering
	freeSlots  int
	shardCount int  // total EC shards on this disk across all volumes
	noReceive  bool // this disk refused a shard; siblings may still receive
}

type volumeShards struct {
	collection    string
	shardBits     erasure_coding.ShardBits            // union across disks
	diskShardBits map[uint32]erasure_coding.ShardBits // disk_id -> shards of this volume on that disk
	diskEncodeTs  map[uint32]int64                    // disk_id -> encode-run identity from the disk's .vif
	// frozen marks a volume whose duplicate shards come from conflicting
	// encode runs; no phase moves its shards.
	frozen bool
}

type rack struct {
	nodes     map[string]*Node
	machines  []*machine
	freeSlots int
}

// machine is the nodes of a rack that share a host.
type machine struct {
	nodes []*Node
	// limits holds the most shards a machine may have of a volume, for the
	// volumes that limitMachines limits. All machines share it.
	limits map[volKey]int
}

// Move is a planned shard relocation. For a dedup deletion SourceNode==TargetNode
// and SourceDisk==TargetDisk (unmount+delete only, no copy).
type Move struct {
	VolumeID   uint32
	ShardID    int
	Collection string
	SourceNode string
	SourceDisk uint32
	SourceRack string
	TargetNode string
	TargetDisk uint32
	TargetRack string
	Phase      string // "dedup", "cross_rack", "within_rack", "global"
	// KeepNode is set for dedup moves: the node the plan chose to keep the
	// shard on. The executor confirms it really holds the shard before
	// deleting the copy.
	KeepNode string
}

// Options tunes a Plan run.
type Options struct {
	DiskType           string                        // "" matches any disk type
	ImbalanceThreshold float64                       // skip rack/node balancing below this skew
	ReplicaPlacement   *super_block.ReplicaPlacement // nil = even spread, no per-rack/node cap; see limitMachines
	// Ratio returns a collection's (dataShards, parityShards); nil defaults to the
	// standard scheme. This is where a caller plugs in custom-ratio resolution.
	Ratio func(collection string) (dataShards, parityShards int)
	// VolumeRatio returns a single volume's (dataShards, parityShards) when its
	// heartbeat reported a per-volume ratio; either return <=0 to defer to Ratio
	// (the collection ratio). A single collection can hold volumes of mixed ratios
	// (a ratio change after some volumes were encoded), so placement must classify
	// and spread each volume by its OWN data/parity split, not the collection's.
	// nil (and the 0/OSS case) makes the planner fall back to Ratio per collection,
	// preserving the collection-keyed behavior.
	VolumeRatio func(collection string, vid uint32) (dataShards, parityShards int)
	// GlobalMaxMovesPerRack caps how many shards the global (cross-volume) phase
	// moves out of one rack in a single Plan. 0 means unlimited (drain to balance
	// in one pass), which the shell uses; the worker sets a small value to make
	// incremental progress across repeated detection cycles.
	GlobalMaxMovesPerRack int
	// GlobalUtilizationBased selects the global phase's balance metric: when true,
	// nodes are balanced by fractional fullness (shards/capacity), which suits
	// heterogeneous-capacity racks; when false, by raw shard count. Both the worker
	// and the shell enable it; the two metrics agree when capacities are uniform.
	GlobalUtilizationBased bool
	// RackTotalCapRaised, when set, is called for each volume whose
	// total-shards-per-rack cap had to be raised above ceil(shards/racks)
	// because the racks lack room for an even spread. Losing a rack then loses
	// more shards than an even spread would, so callers log it as a degraded
	// durability floor. It is called on every Plan while the condition holds.
	RackTotalCapRaised func(collection string, vid uint32, rackCap, evenCap int)
}

// move is the internal form carrying node pointers; converted to Move at the end.
type move struct {
	volumeID   uint32
	shardID    int
	collection string
	source     *Node
	sourceDisk uint32
	target     *Node
	targetDisk uint32
	phase      string
	keepNode   string
}

// NewTopology returns an empty topology to populate.
func NewTopology() *Topology {
	return &Topology{nodes: make(map[string]*Node)}
}

// AddNode registers a volume server. freeSlots is the node's total free EC shard
// slots; per-disk free slots are supplied via AddDisk.
func (t *Topology) AddNode(id, dc, rackKey string, freeSlots int) *Node {
	n := &Node{
		id:        id,
		host:      id, // default: each node is its own machine until SetHost overrides
		dc:        dc,
		rack:      rackKey,
		freeSlots: freeSlots,
		disks:     make(map[uint32]*disk),
		shards:    make(map[volKey]*volumeShards),
	}
	t.nodes[id] = n
	return n
}

// SetHost sets the physical machine (host/IP) a node runs on; nodes sharing a host
// are one fault domain. Defaults to the node id (one machine per node) if unset.
func (n *Node) SetHost(host string) {
	if host != "" {
		n.host = host
	}
}

// SetNoReceive marks the node ineligible as a move destination. Use when the
// node itself refused shards (e.g. answered "no space left") so the heartbeat's
// free-slot count cannot be trusted; the node can still shed shards as a source.
func (n *Node) SetNoReceive() {
	n.noReceive = true
}

// SetDiskNoReceive marks one disk on the node ineligible as a move destination.
// An explicit-disk copy can be refused while the node's other disks still have
// room; a disk_id 0 refusal means the server searched every disk and is a
// whole-node refusal (SetNoReceive) instead.
func (n *Node) SetDiskNoReceive(diskID uint32) {
	if d, ok := n.disks[diskID]; ok {
		d.noReceive = true
	}
}

// receiveSlots is the node's receiving capacity: its aggregate free slots with
// refused disks subtracted, and 0 for a refused node. Slots a disk just
// refused are phantom capacity whatever the snapshot reported.
func (n *Node) receiveSlots() int {
	if n.noReceive {
		return 0
	}
	free := n.freeSlots
	for _, d := range n.disks {
		if d.noReceive {
			free -= d.freeSlots
		}
	}
	return max(free, 0)
}

// AddDisk registers a physical disk. shardCount is the disk's total EC shard
// count across all volumes (used for disk scoring); freeSlots is the per-disk
// free EC shard slots.
func (n *Node) AddDisk(diskID uint32, diskType string, freeSlots, shardCount int) {
	n.disks[diskID] = &disk{diskID: diskID, diskType: diskType, freeSlots: freeSlots, shardCount: shardCount}
}

// SetDiskSourceOnly marks a disk of another type than the balanced one: its shards
// can move away, but it is no target and the slots they free do not count. Use it
// instead of AddDisk.
func (n *Node) SetDiskSourceOnly(diskID uint32) {
	if n.sourceOnly == nil {
		n.sourceOnly = make(map[uint32]bool)
	}
	n.sourceOnly[diskID] = true
}

// AddDiskTags records placement tags (e.g. "ssd","fast") for a disk, used by
// preferred-tag tiering in Place. Call after AddDisk; a no-op if the disk is unknown.
func (n *Node) AddDiskTags(diskID uint32, tags []string) {
	if d, ok := n.disks[diskID]; ok {
		d.tags = append([]string(nil), tags...)
	}
}

// AddShards records that the volume's shards in bits live on diskID. Call it
// only for the volumes that should be balanced; the disk's overall occupancy is
// reported separately via AddDisk.
func (n *Node) AddShards(vid uint32, collection string, diskID uint32, bits erasure_coding.ShardBits) {
	key := volKey{collection: collection, vid: vid}
	vs, ok := n.shards[key]
	if !ok {
		vs = &volumeShards{collection: collection, diskShardBits: make(map[uint32]erasure_coding.ShardBits)}
		n.shards[key] = vs
	}
	vs.shardBits |= bits
	vs.diskShardBits[diskID] |= bits
}

// SetEncodeTs records the encode-run identity (the heartbeat's encode_ts_ns)
// of the volume's shards on diskID. Call it after AddShards for that disk.
func (n *Node) SetEncodeTs(vid uint32, collection string, diskID uint32, encodeTsNs int64) {
	vs, ok := n.shards[volKey{collection: collection, vid: vid}]
	if !ok {
		return
	}
	if vs.diskEncodeTs == nil {
		vs.diskEncodeTs = make(map[uint32]int64)
	}
	vs.diskEncodeTs[diskID] = encodeTsNs
}

// Plan runs the full multi-phase EC balance policy and returns the proposed
// moves: per collection it deduplicates, then spreads data and parity shards
// across racks and within racks (two-pass, with anti-affinity), and finally
// balances total shard load across nodes in each rack. Without a requested
// SameRackCount no machine is left with more shards of a volume than the volume
// can lose, as far as the machines can hold it that way.
func Plan(topo *Topology, opts Options) []Move {
	if topo == nil || len(topo.nodes) == 0 {
		return nil
	}
	ratio := opts.Ratio
	if ratio == nil {
		ratio = func(string) (int, int) {
			return erasure_coding.DataShardsCount, erasure_coding.ParityShardsCount
		}
	}

	nodes := topo.nodes
	racks := buildRacks(nodes)

	// Group volumes by collection (deterministic order), keyed by (collection, id)
	// so volumes that reuse a numeric id across collections stay distinct.
	byCollection := make(map[string][]volKey)
	seen := make(map[volKey]bool)
	for _, n := range nodes {
		for vk := range n.shards {
			if !seen[vk] {
				seen[vk] = true
				byCollection[vk.collection] = append(byCollection[vk.collection], vk)
			}
		}
	}
	collections := make([]string, 0, len(byCollection))
	for c := range byCollection {
		collections = append(collections, c)
		sort.Slice(byCollection[c], func(i, j int) bool { return byCollection[c][i].vid < byCollection[c][j].vid })
	}
	sort.Strings(collections)

	// Resolve each volume's data/parity split: prefer the per-volume ratio the
	// heartbeat reported (Options.VolumeRatio), fall back to the collection ratio,
	// then the build defaults via `ratio`. Keyed by volume so a mixed-ratio
	// collection (e.g. a 9+3 volume beside a 10+4 one) is classified and spread per
	// volume rather than against one collection-wide split.
	dataShardsByVolume := make(map[volKey]int)
	parityShardsByVolume := make(map[volKey]int)
	for _, collection := range collections {
		defaultD, defaultP := ratio(collection)
		for _, vk := range byCollection[collection] {
			d, p := defaultD, defaultP
			if opts.VolumeRatio != nil {
				vd, vp := opts.VolumeRatio(vk.collection, vk.vid)
				if vd > 0 {
					d = vd
				}
				if vp > 0 {
					p = vp
				}
			}
			dataShardsByVolume[vk] = d
			parityShardsByVolume[vk] = p
		}
	}

	var all []*move
	for _, collection := range collections {
		for _, vk := range byCollection[collection] {
			if isFrozen(vk, nodes) {
				continue
			}
			m := detectDuplicateShards(vk, nodes, dataShardsByVolume[vk]+parityShardsByVolume[vk])
			applyMovesToTopology(m, racks)
			all = append(all, m...)
		}
		for _, vk := range byCollection[collection] {
			if isFrozen(vk, nodes) {
				continue
			}
			limitMachines(vk, racks, opts.DiskType, parityShardsByVolume[vk], opts.ReplicaPlacement)
			m := detectCrossRackImbalance(vk, nodes, racks, opts.DiskType, opts.ImbalanceThreshold, dataShardsByVolume[vk], parityShardsByVolume[vk], opts.ReplicaPlacement, opts.RackTotalCapRaised)
			applyMovesToTopology(m, racks)
			all = append(all, m...)
		}
		for _, vk := range byCollection[collection] {
			if isFrozen(vk, nodes) {
				continue
			}
			m := detectWithinRackImbalance(vk, nodes, racks, opts.DiskType, opts.ImbalanceThreshold, dataShardsByVolume[vk], parityShardsByVolume[vk], opts.ReplicaPlacement)
			m = append(m, shedOverLimit(vk, nodes, racks, opts.DiskType, dataShardsByVolume[vk], opts.ReplicaPlacement)...)
			applyMovesToTopology(m, racks)
			all = append(all, m...)
		}
		for _, vk := range byCollection[collection] {
			if isFrozen(vk, nodes) {
				continue
			}
			m := meetPlacement(vk, nodes, racks, opts.DiskType, dataShardsByVolume[vk], parityShardsByVolume[vk], opts.ReplicaPlacement)
			applyMovesToTopology(m, racks)
			all = append(all, m...)
		}
	}

	all = append(all, detectGlobalImbalance(nodes, racks, opts.DiskType, opts.ImbalanceThreshold, dataShardsByVolume, parityShardsByVolume, opts.ReplicaPlacement, opts.GlobalMaxMovesPerRack, opts.GlobalUtilizationBased)...)

	out := make([]Move, 0, len(all))
	for _, m := range all {
		out = append(out, Move{
			VolumeID:   m.volumeID,
			ShardID:    m.shardID,
			Collection: m.collection,
			SourceNode: m.source.id,
			SourceDisk: m.sourceDisk,
			SourceRack: m.source.rack,
			TargetNode: m.target.id,
			TargetDisk: m.targetDisk,
			TargetRack: m.target.rack,
			Phase:      m.phase,
			KeepNode:   m.keepNode,
		})
	}
	return out
}

func buildRacks(nodes map[string]*Node) map[string]*rack {
	racks := make(map[string]*rack)
	for _, n := range nodes {
		r, ok := racks[n.rack]
		if !ok {
			r = &rack{nodes: make(map[string]*Node)}
			racks[n.rack] = r
		}
		r.nodes[n.id] = n
		r.freeSlots += n.receiveSlots()
	}
	limits := make(map[volKey]int)
	for _, r := range racks {
		machines := buildMachines(r)
		for _, host := range sortedKeys(machines) {
			m := &machine{nodes: machines[host], limits: limits}
			for _, n := range m.nodes {
				n.machine = m
			}
			r.machines = append(r.machines, m)
		}
	}
	return racks
}

// shards is how many shards of the volume the machine holds.
func (m *machine) shards(vk volKey) int {
	count := 0
	for _, n := range m.nodes {
		count += volumeShardCount(n, vk)
	}
	return count
}

// spare is how many more shards of the volume the machine may get under its
// limit, below 0 when it has too many.
func (m *machine) spare(vk volKey) int {
	if m == nil {
		return math.MaxInt
	}
	limit, limited := m.limits[vk]
	if !limited {
		return math.MaxInt
	}
	return limit - m.shards(vk)
}

// room is how many shards of the volume the rack can hold, with those it has,
// and no more than limit on a machine. The count may end once it reaches enough.
func (r *rack) room(vk volKey, diskType string, limit, enough int) int {
	room := 0
	for i := 0; i < len(r.machines) && room < enough; i++ {
		onMachine := r.machines[i].shards(vk)
		for _, n := range r.machines[i].nodes {
			onMachine += max(0, min(n.receiveSlots(), freeSlotsForType(n, diskType)))
		}
		room += min(onMachine, limit)
	}
	return room
}

// limitMachines holds every machine to the shards the volume can lose, when the
// machines can hold the volume that way within the DiffRackCount of rp. A
// SameRackCount stands instead.
func limitMachines(vk volKey, racks map[string]*rack, diskType string, parityShards int, rp *super_block.ReplicaPlacement) {
	if parityShards <= 0 || rp != nil && rp.SameRackCount > 0 {
		return
	}
	left := 0
	for _, r := range racks {
		left += rackVolumeShardCount(r, vk)
	}
	for _, r := range racks {
		room := r.room(vk, diskType, parityShards, left)
		if rp != nil && rp.DiffRackCount > 0 {
			room = min(room, rp.DiffRackCount)
		}
		if left -= room; left <= 0 {
			r.machines[0].limits[vk] = parityShards
			return
		}
	}
}

// shedOverLimit moves shards off the machines still over their limit: the racks
// are spread first, and a rack can have too few machines for its share. A shard
// goes to the rack, then the machine, then the node that ends up with the fewest
// of the volume.
func shedOverLimit(vk volKey, nodes map[string]*Node, racks map[string]*rack, diskType string, dataShards int, rp *super_block.ReplicaPlacement) []*move {
	var moves []*move
	var all []*Node
	for _, rackID := range sortedKeys(racks) {
		for _, m := range racks[rackID].machines {
			for m.spare(vk) < 0 {
				if all == nil {
					all = sortedNodeSlice(nodes)
				}
				src := slices.MaxFunc(m.nodes, func(a, b *Node) int { return volumeShardCount(a, vk) - volumeShardCount(b, vk) })
				held := slices.Collect(src.shards[vk].shardBits.All())
				shardID := int(held[len(held)-1])
				var dst *Node
				var best []int
				for _, n := range all {
					free := min(n.receiveSlots(), freeSlotsForType(n, diskType))
					if free <= 0 || n.machine.spare(vk) <= 0 {
						continue
					}
					inRack := rackVolumeShardCount(racks[n.rack], vk)
					if n.rack != rackID {
						if rp != nil && rp.DiffRackCount > 0 && inRack >= rp.DiffRackCount {
							continue
						}
						inRack++
					}
					sameType := 0
					if info := n.shards[vk]; info != nil {
						for sid := range info.shardBits.All() {
							if (int(sid) < dataShards) == (shardID < dataShards) {
								sameType++
							}
						}
					}
					rank := []int{inRack, n.machine.shards(vk), volumeShardCount(n, vk), sameType, -free}
					if dst == nil || slices.Compare(rank, best) < 0 {
						dst, best = n, rank
					}
				}
				if dst == nil {
					break
				}
				phase := "cross_rack"
				if dst.rack == rackID {
					phase = "within_rack"
				}
				dstDisk := pickBestDiskOnNode(dst, vk, diskType, shardID, dataShards)
				moves = append(moves, &move{
					volumeID:   vk.vid,
					shardID:    shardID,
					collection: vk.collection,
					source:     src,
					sourceDisk: shardDiskID(src, vk, shardID),
					target:     dst,
					targetDisk: dstDisk,
					phase:      phase,
				})
				freed := releaseShard(src, vk, shardID)
				reserveShard(dst, vk, shardID, dstDisk)
				src.freeSlots += freed
				dst.freeSlots--
				racks[src.rack].freeSlots += freed
				racks[dst.rack].freeSlots--
			}
		}
	}
	return moves
}

// detectDuplicateShards finds shards present on more than one node and proposes
// deleting all copies but one. When the copies come from different encode runs,
// only a copy from the one run that has a complete shard set is kept: filters can
// hide shards but not add them, so that run is complete whatever the snapshot
// leaves out. Without such a run the copies are left alone and the volume is
// frozen, so later phases cannot move one copy onto another.
func detectDuplicateShards(vk volKey, nodes map[string]*Node, totalShards int) []*move {
	shardLocations := make(map[int][]*Node)
	runShards := make(map[int64]erasure_coding.ShardBits)
	for _, node := range nodes {
		info, ok := node.shards[vk]
		if !ok {
			continue
		}
		for sid := range info.shardBits.All() {
			shardLocations[int(sid)] = append(shardLocations[int(sid)], node)
		}
		for diskID, bits := range info.diskShardBits {
			ts := info.diskEncodeTs[diskID]
			runShards[ts] |= bits
		}
	}
	completeRun, hasCompleteRun := onlyCompleteRun(runShards, totalShards)

	var moves []*move
	for _, shardID := range sortedShardIDs(shardLocations) {
		locs := shardLocations[shardID]
		if len(locs) == 1 {
			if _, ok := shardEncodeRun(locs[0], vk, shardID); !ok {
				glog.Warningf("ec balance: volume %d shard %d has copies from different encode runs on node %s; leaving the volume as is", vk.vid, shardID, locs[0].id)
				freezeVolume(vk, nodes)
				return nil
			}
		}
		if len(locs) <= 1 {
			continue
		}
		keepable := locs
		if !sameEncodeRun(locs, vk, shardID) {
			keepable = nil
			if hasCompleteRun {
				for _, node := range locs {
					if ts, ok := shardEncodeRun(node, vk, shardID); ok && ts == completeRun {
						keepable = append(keepable, node)
					}
				}
			}
			if len(keepable) == 0 {
				glog.Warningf("ec balance: volume %d shard %d has copies from different encode runs and no complete run to keep; leaving the volume as is", vk.vid, shardID)
				freezeVolume(vk, nodes)
				return nil
			}
		}
		// Keep the copy on the node with the most free slots and delete the
		// duplicates from the more-constrained nodes, relieving capacity pressure
		// where it is tightest. Sort ascending by free slots (tie-break on node id
		// for determinism) and keep the last entry.
		sort.Slice(keepable, func(i, j int) bool {
			if keepable[i].freeSlots != keepable[j].freeSlots {
				return keepable[i].freeSlots < keepable[j].freeSlots
			}
			return keepable[i].id < keepable[j].id
		})
		keep := keepable[len(keepable)-1]
		sort.Slice(locs, func(i, j int) bool { return locs[i].id < locs[j].id })
		for _, node := range locs {
			if node == keep {
				continue
			}
			moves = append(moves, &move{
				volumeID:   vk.vid,
				shardID:    shardID,
				collection: vk.collection,
				source:     node,
				sourceDisk: shardDiskID(node, vk, shardID),
				target:     node,
				targetDisk: shardDiskID(node, vk, shardID),
				phase:      "dedup",
				keepNode:   keep.id,
			})
		}
	}
	return moves
}

// shardEncodeRun is the encode run of the node's copy of the shard (0 when
// unreported), and false when the node holds it on disks of different runs.
func shardEncodeRun(node *Node, vk volKey, shardID int) (int64, bool) {
	info, ok := node.shards[vk]
	if !ok {
		return 0, false
	}
	sid := erasure_coding.ShardId(shardID)
	run, found := int64(0), false
	for diskID, bits := range info.diskShardBits {
		if !bits.Has(sid) {
			continue
		}
		ts := info.diskEncodeTs[diskID]
		if found && ts != run {
			return 0, false
		}
		run, found = ts, true
	}
	return run, found
}

func sameEncodeRun(locs []*Node, vk volKey, shardID int) bool {
	first, ok := shardEncodeRun(locs[0], vk, shardID)
	if !ok {
		return false
	}
	for _, node := range locs[1:] {
		if ts, ok := shardEncodeRun(node, vk, shardID); !ok || ts != first {
			return false
		}
	}
	return true
}

// onlyCompleteRun returns the encode run holding every shard id, and false when
// no run or more than one does, or when the only complete one is unreported.
func onlyCompleteRun(runShards map[int64]erasure_coding.ShardBits, totalShards int) (int64, bool) {
	var complete int64
	found := false
	for ts, bits := range runShards {
		if totalShards <= 0 || bits.Count() < totalShards {
			continue
		}
		if found {
			return 0, false
		}
		complete, found = ts, true
	}
	return complete, found && complete != 0
}

// Freeze keeps the volume's shards on this node out of every phase while still
// counting them toward the node's load. Call it after AddShards.
func (n *Node) Freeze(vid uint32, collection string) {
	if info, ok := n.shards[volKey{collection: collection, vid: vid}]; ok {
		info.frozen = true
	}
}

func freezeVolume(vk volKey, nodes map[string]*Node) {
	for _, node := range nodes {
		if info, ok := node.shards[vk]; ok {
			info.frozen = true
		}
	}
}

func isFrozen(vk volKey, nodes map[string]*Node) bool {
	for _, node := range nodes {
		if info, ok := node.shards[vk]; ok && info.frozen {
			return true
		}
	}
	return false
}

func sortedShardIDs(m map[int][]*Node) []int {
	ids := make([]int, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	return ids
}

// detectCrossRackImbalance spreads a volume's shards across racks in two passes
// (data, then parity with anti-affinity to data-bearing racks), keeping each
// rack's total within planRackTotalCap. Returns nil if the overall distribution
// is below the imbalance threshold and no rack is above the total cap.
func detectCrossRackImbalance(vk volKey, nodes map[string]*Node, racks map[string]*rack, diskType string, threshold float64, dataShards, parityShards int, rp *super_block.ReplicaPlacement, onCapRaised func(collection string, vid uint32, rackCap, evenCap int)) []*move {
	numRacks := len(racks)
	if numRacks <= 1 {
		return nil
	}

	// The per-type caps below spread data and parity independently, so together
	// they can still stack e.g. 2 data + 1 parity on one rack. Cap the TOTAL per
	// rack too, at the lowest value the racks' capacity allows.
	rackShardCount := countShardsByRack(vk, nodes)
	totalShards := 0
	for _, n := range rackShardCount {
		totalShards += n
	}
	totalCap := planRackTotalCap(vk, racks, rackShardCount, totalShards, diskType, rp)
	if evenCap := ceilDivide(totalShards, numRacks); totalCap > evenCap && onCapRaised != nil {
		onCapRaised(vk.collection, vk.vid, totalCap, evenCap)
	}
	aboveTotalCap := func() bool {
		for _, n := range rackShardCount {
			if n > totalCap {
				return true
			}
		}
		return false
	}

	// Gate on per-type spread: act when data OR parity shards are unevenly
	// distributed across racks, even if the per-rack totals happen to be even.
	// A rack above the total cap is a durability bound, not skew, so it bypasses
	// the threshold.
	gateData, gateParity := shardsByGroup(vk, nodes, dataShards, func(n *Node) string { return n.rack })
	if !aboveTotalCap() && !typeImbalanced(gateData, numRacks, threshold) && !typeImbalanced(gateParity, numRacks, threshold) {
		return nil
	}

	var moves []*move
	// A shard moves at most once per plan: each move runs as its own task,
	// possibly in parallel with the others, so a second hop could start before
	// the first has landed.
	moved := make(map[int]bool)
	for {
		before := len(moves)

		// The data pass leaves the total cap out (0): ceil(data/racks) <= totalCap
		// already bounds data, and rackShardCount still includes parity that the
		// parity pass is about to shed, so a total bound here would block data
		// moves that fit once that parity has gone.
		dataPerRack, _ := shardsByGroup(vk, nodes, dataShards, func(n *Node) string { return n.rack })
		moves = append(moves, balanceShardTypeAcrossRacks(vk, nodes, racks, diskType, dataShards,
			dataPerRack, rackShardCount, ceilDivide(dataShards, numRacks), 0, nil, rp, moved)...)

		dataPerRack, parityPerRack := shardsByGroup(vk, nodes, dataShards, func(n *Node) string { return n.rack })
		antiAffinity := make(map[string]bool)
		for rackID, shards := range dataPerRack {
			if len(shards) > 0 {
				antiAffinity[rackID] = true
			}
		}
		moves = append(moves, balanceShardTypeAcrossRacks(vk, nodes, racks, diskType, dataShards,
			parityPerRack, rackShardCount, ceilDivide(parityShards, numRacks), totalCap, antiAffinity, rp, moved)...)

		// The data pass can run out of destinations before the parity pass frees
		// slots on other racks. While a rack is still above the total cap, run
		// another round over the shards not moved yet. A round that continues
		// moved at least one more shard, so this ends.
		if len(moves) == before || !aboveTotalCap() {
			return moves
		}
	}
}

// planRackTotalCap returns the lowest per-rack total that the racks can hold a
// volume's totalShards under (see rackTotalCap). Plan may move any shard, so a
// rack's shards of the volume count as room there rather than as held in place.
// Moves of the volume shift slots between racks without changing a rack's
// shards-plus-free-slots, so the cap holds for the whole cross-rack phase.
// Under SameRackCount a node's free slots count only up to the shards of the
// volume it may still take, the limit pickBestNodeForVolume enforces. A machine
// with a limit counts up to that.
func planRackTotalCap(vk volKey, racks map[string]*rack, rackShardCount map[string]int, totalShards int, diskType string, rp *super_block.ReplicaPlacement) int {
	room := make(map[string]int, len(racks))
	for rk, r := range racks {
		if limit, limited := r.machines[0].limits[vk]; limited {
			room[rk] = r.room(vk, diskType, limit, totalShards)
			continue
		}
		room[rk] = rackShardCount[rk]
		if rp == nil || rp.SameRackCount <= 0 {
			room[rk] += max(r.freeSlots, 0)
			continue
		}
		for _, n := range r.nodes {
			room[rk] += min(n.receiveSlots(), max(rp.SameRackCount-volumeShardCount(n, vk), 0))
		}
	}
	return rackTotalCap(sortedKeys(racks), nil, room, totalShards)
}

// balanceShardTypeAcrossRacks spreads one shard type across racks, at most
// maxPerRack of the type per rack. A totalCap > 0 also bounds each rack's TOTAL
// shards of the volume: racks above it shed this type, and no move lands on a
// rack at it. Shards in moved stay put; the ones it moves are added to it.
func balanceShardTypeAcrossRacks(vk volKey, nodes map[string]*Node, racks map[string]*rack, diskType string, dataShards int, shardsPerRack map[string][]int, rackShardCount map[string]int, maxPerRack, totalCap int, antiAffinity map[string]bool, rp *super_block.ReplicaPlacement, moved map[int]bool) []*move {
	if maxPerRack < 1 {
		maxPerRack = 1
	}
	rackKeys := sortedKeys(racks)

	type pending struct {
		shardID       int
		src           *Node
		avoidDataRack bool
	}
	var toMove []pending
	for _, rackID := range rackKeys {
		shards := append([]int(nil), shardsPerRack[rackID]...)
		mustLeave := make(map[int]bool)
		for _, m := range racks[rackID].machines {
			for i := 0; i < len(shards) && m.spare(vk) < 0; i++ {
				if nodeHoldingShard(m.nodes, vk, shards[i]) != nil {
					mustLeave[shards[i]] = true
				}
			}
		}
		// Shards this plan already moved go last, so the shed takes the others,
		// first those of a machine over its limit.
		sort.Slice(shards, func(i, j int) bool {
			if moved[shards[i]] != moved[shards[j]] {
				return !moved[shards[i]]
			}
			if mustLeave[shards[i]] != mustLeave[shards[j]] {
				return mustLeave[shards[i]]
			}
			return shards[i] < shards[j]
		})
		overflow := max(0, len(shards)-maxPerRack)
		if totalCap > 0 {
			// A rack above the total cap sheds this type until it fits, even
			// when the type is within its own cap there.
			overflow = max(overflow, min(len(shards), rackShardCount[rackID]-totalCap))
		}
		for i := 0; i < len(shards); i++ {
			// A parity shard can fit the per-type cap yet share a rack with
			// data while a data-free rack is empty; such candidates may only
			// move to a rack without data.
			avoidDataRack := i >= overflow
			if moved[shards[i]] || (avoidDataRack && !antiAffinity[rackID]) {
				continue
			}
			if src := nodeInRackHoldingShard(nodes, rackID, vk, shards[i]); src != nil {
				toMove = append(toMove, pending{shards[i], src, avoidDataRack})
			}
		}
	}

	withinLimit := func(r string) bool {
		if totalCap > 0 && rackShardCount[r] >= totalCap {
			return false
		}
		if rp != nil && rp.DiffRackCount > 0 && rackShardCount[r] >= rp.DiffRackCount {
			return false
		}
		return true
	}

	var moves []*move
	for _, pm := range toMove {
		hasRoom := func(r string) bool {
			return r != pm.src.rack && rackFreeForType(racks[r], vk, diskType) > 0 &&
				(!pm.avoidDataRack || !antiAffinity[r])
		}
		rackFree := func(r string) int { return rackFreeForType(racks[r], vk, diskType) }
		destRack, ok := pickTarget(rackKeys, shardsPerRack, maxPerRack, antiAffinity, hasRoom, withinLimit, rackFree)
		if !ok && totalCap > 0 && rackShardCount[pm.src.rack] > totalCap {
			// No rack is under the per-type cap. A shard must not stay on a rack
			// above the total cap while another rack is under it, so relax the
			// per-type cap up to the total cap; anti-affinity stays a preference
			// inside pickTarget. Only a source above the total cap may relax:
			// otherwise the destination just takes over the per-type overflow
			// and the next Plan moves it back.
			destRack, ok = pickTarget(rackKeys, shardsPerRack, totalCap, antiAffinity, hasRoom, withinLimit, rackFree)
		}
		if !ok {
			continue
		}
		destNode := pickNodeInRack(racks[destRack], vk, rp, diskType)
		if destNode == nil {
			continue
		}
		destDisk := pickBestDiskOnNode(destNode, vk, diskType, pm.shardID, dataShards)
		moves = append(moves, &move{
			volumeID:   vk.vid,
			shardID:    pm.shardID,
			collection: vk.collection,
			source:     pm.src,
			sourceDisk: shardDiskID(pm.src, vk, pm.shardID),
			target:     destNode,
			targetDisk: destDisk,
			phase:      "cross_rack",
		})
		freed := releaseShard(pm.src, vk, pm.shardID)
		reserveShard(destNode, vk, pm.shardID, destDisk)
		srcRack := pm.src.rack
		shardsPerRack[destRack] = append(shardsPerRack[destRack], pm.shardID)
		shardsPerRack[srcRack] = removeInt(shardsPerRack[srcRack], pm.shardID)
		rackShardCount[destRack]++
		rackShardCount[srcRack]--
		racks[destRack].freeSlots--
		racks[srcRack].freeSlots += freed
		// Account at the node level too, so pickNodeInRack does not over-plan a
		// limited-capacity destination across successive moves.
		destNode.freeSlots--
		pm.src.freeSlots += freed
		moved[pm.shardID] = true
	}
	return moves
}

func pickNodeInRack(r *rack, vk volKey, rp *super_block.ReplicaPlacement, diskType string) *Node {
	return pickBestNodeForVolumeOnDisk(sortedNodeSlice(r.nodes), vk, rp, diskType)
}

// pickBestNodeForVolumeOnDisk is pickBestNodeForVolume restricted to nodes with
// free capacity on a disk of diskType, so the pick cannot land on a node whose
// room sits on another type.
func pickBestNodeForVolumeOnDisk(nodes []*Node, vk volKey, rp *super_block.ReplicaPlacement, diskType string) *Node {
	eligible := make([]*Node, 0, len(nodes))
	for _, node := range nodes {
		if freeSlotsForType(node, diskType) > 0 {
			eligible = append(eligible, node)
		}
	}
	return pickBestNodeForVolume(eligible, vk, rp)
}

// freeSlotsForType is the node's free EC slots usable by diskType. Per-disk
// metadata is authoritative when present; without it the node's aggregate
// stands in so the volume server's own disk selection can place the shard.
func freeSlotsForType(n *Node, diskType string) int {
	if n.noReceive {
		return 0
	}
	if len(n.disks) == 0 {
		return n.freeSlots
	}
	free := 0
	for _, d := range n.disks {
		if d.freeSlots > 0 && !d.noReceive && (diskType == "" || d.diskType == diskType) {
			free += d.freeSlots
		}
	}
	return free
}

// rackFreeForType sums it over the nodes that may get a shard of the volume.
func rackFreeForType(r *rack, vk volKey, diskType string) int {
	free := 0
	for _, n := range r.nodes {
		if n.machine.spare(vk) > 0 {
			free += freeSlotsForType(n, diskType)
		}
	}
	return free
}

// pickBestNodeForVolume spreads this volume evenly first. Remainders: higher
// freeSlots, then lower liveShards+assignedThisPlace. SameRackCount is a hard
// cap (no +1 for debt).
func pickBestNodeForVolume(nodes []*Node, vk volKey, rp *super_block.ReplicaPlacement) *Node {
	var best *Node
	bestCount := -1
	bestFree := -1
	bestScore := -1
	for _, node := range nodes {
		if node.receiveSlots() <= 0 || node.machine.spare(vk) <= 0 {
			continue
		}
		count := volumeShardCount(node, vk)
		if rp != nil && rp.SameRackCount > 0 && count >= rp.SameRackCount {
			continue
		}
		score := nodeLiveShardCount(node)
		better := false
		switch {
		case best == nil:
			better = true
		case count != bestCount:
			better = count < bestCount
		case node.freeSlots != bestFree:
			better = node.freeSlots > bestFree
		default:
			better = score < bestScore
		}
		if better {
			best, bestCount, bestFree, bestScore = node, count, node.freeSlots, score
		}
	}
	return best
}

// meetPlacement moves the shards that the spreading leaves over the limits of rp,
// SameRackCount per node and DiffRackCount per rack, to nodes with room under
// both. Spreading does not see that a rack can have too few nodes for its share,
// or that the room left is in another rack. Where the machines can hold the
// volume with each one's loss survivable, a move takes no machine past the
// shards the volume can lose; elsewhere, past the count of the source machine.
func meetPlacement(vk volKey, nodes map[string]*Node, racks map[string]*rack, diskType string, dataShards, parityShards int, rp *super_block.ReplicaPlacement) []*move {
	if rp == nil || rp.SameRackCount <= 0 && rp.DiffRackCount <= 0 {
		return nil
	}
	over := func(count, limit int) bool { return limit > 0 && count > limit }
	inRack := make(map[string]int, len(racks))
	for id, r := range racks {
		inRack[id] = rackVolumeShardCount(r, vk)
	}
	var moves []*move
	all := sortedNodeSlice(nodes)
	var present erasure_coding.ShardBits
	machines := make(map[[2]string]bool)
	for _, n := range all {
		machines[[2]string{n.rack, n.host}] = true
		if info, ok := n.shards[vk]; ok {
			present |= info.shardBits
		}
	}
	canLose := min(parityShards, present.Count()-dataShards)
	spreadFeasible := canLose > 0 && len(machines) >= ceilDivide(present.Count(), canLose)
	stuck := make(map[*Node]bool) // nodes whose shards fit nowhere else
	for {
		// the fullest node that is over its limit, or whose rack is
		var src *Node
		for _, n := range all {
			if count := volumeShardCount(n, vk); !stuck[n] && count > 0 &&
				(over(count, rp.SameRackCount) || over(inRack[n.rack], rp.DiffRackCount)) &&
				(src == nil || count > volumeShardCount(src, vk)) {
				src = n
			}
		}
		if src == nil {
			return moves
		}
		held := slices.Collect(src.shards[vk].shardBits.All())
		shardID := int(held[len(held)-1])
		machineLimit := canLose
		if !spreadFeasible {
			machineLimit = max(canLose, machineVolumeCount(racks[src.rack], src.host, vk))
		}
		var dst *Node
		var best []int
		for _, n := range all {
			count, total, onMachine := volumeShardCount(n, vk), inRack[n.rack], machineVolumeCount(racks[n.rack], n.host, vk)
			if n.rack != src.rack {
				total++
			}
			sameMachine := n.rack == src.rack && n.host == src.host
			if !sameMachine {
				onMachine++
			}
			if n == src || freeSlotsForType(n, diskType) <= 0 || n.receiveSlots() <= 0 || over(count+1, rp.SameRackCount) || over(total, rp.DiffRackCount) || !sameMachine && onMachine > machineLimit {
				continue
			}
			if rank := []int{total, onMachine, count, -n.freeSlots}; dst == nil || slices.Compare(rank, best) < 0 {
				dst, best = n, rank
			}
		}
		if dst == nil {
			stuck[src] = true
			continue
		}
		phase := "cross_rack"
		if dst.rack == src.rack {
			phase = "within_rack"
		}
		dstDisk := pickBestDiskOnNode(dst, vk, diskType, shardID, dataShards)
		moves = append(moves, &move{
			volumeID:   vk.vid,
			shardID:    shardID,
			collection: vk.collection,
			source:     src,
			sourceDisk: shardDiskID(src, vk, shardID),
			target:     dst,
			targetDisk: dstDisk,
			phase:      phase,
		})
		freed := releaseShard(src, vk, shardID)
		reserveShard(dst, vk, shardID, dstDisk)
		src.freeSlots += freed
		dst.freeSlots--
		racks[src.rack].freeSlots += freed
		racks[dst.rack].freeSlots--
		inRack[src.rack]--
		inRack[dst.rack]++
	}
}

// detectWithinRackImbalance spreads a volume's shards within each rack, data then
// parity with anti-affinity. It spreads across machines (the fault domain) only when
// the rack has enough that each can stay within EC's parity tolerance; otherwise
// machine spreading buys no durability and would only fight capacity (e.g. cramming
// a 2-server box while a 12-server box sits idle), so it spreads across nodes and
// lets capacity/global balancing decide.
// The imbalance threshold gates only the node fallback (cosmetic load distribution
// that should defer to the global utilization phase). Machine spreading bypasses it:
// the even cap is a durability bound, and a relative-skew gate would skip e.g. a
// 5/4/3 machine layout for a 10+4 volume ((5-3)/4 = 0.5), leaving 5 shards -- past
// parity -- on one machine.
func detectWithinRackImbalance(vk volKey, nodes map[string]*Node, racks map[string]*rack, diskType string, threshold float64, dataShards, parityShards int, rp *super_block.ReplicaPlacement) []*move {
	var moves []*move

	for _, rackID := range sortedKeys(racks) {
		r := racks[rackID]
		machines := buildMachines(r)
		numMachines, numNodes := len(machines), len(r.nodes)

		// Feasibility is about this rack's share of the volume (cross-rack spreading
		// already moved the rest elsewhere), not the whole volume: a rack holding 7 of
		// a 10+4 volume's shards can keep each of 2 machines within parity even though
		// all 14 could not.
		rackShards := rackVolumeShardCount(r, vk)
		if numMachines > 1 && numMachines < numNodes && parityShards > 0 && ceilDivide(rackShards, numMachines) <= parityShards {
			moves = append(moves, withinRackMachineSpread(vk, r, machines, diskType, dataShards, rp)...)
		} else if numNodes > 1 {
			moves = append(moves, withinRackNodeSpread(vk, r, diskType, threshold, dataShards, rp)...)
		}
	}
	return moves
}

// withinRackMachineSpread spreads a volume's shards across a rack's machines so no
// machine holds more than ceil(rackShards/numMachines). EC recovers from any loss
// within parity regardless of shard type, so what matters per machine is the
// combined count, not data and parity separately: spreading the two independently
// can stack their remainders onto one machine (ceil(d/M)+ceil(p/M) > ceil(total/M))
// and push it past parity. Data/parity anti-affinity is kept at the disk level by
// pickBestDiskOnNode. With one node per machine this reduces to the node spread.
func withinRackMachineSpread(vk volKey, r *rack, machines map[string][]*Node, diskType string, dataShards int, rp *super_block.ReplicaPlacement) []*move {
	machineKeys := sortedKeys(machines)
	shardsPerMachine := make(map[string][]int, len(machines))
	total := 0
	for _, host := range machineKeys {
		for _, n := range machines[host] {
			if info, ok := n.shards[vk]; ok {
				for sid := range info.shardBits.All() {
					shardsPerMachine[host] = append(shardsPerMachine[host], int(sid))
				}
			}
		}
		sort.Ints(shardsPerMachine[host])
		total += len(shardsPerMachine[host])
	}
	if total == 0 {
		return nil
	}
	// Cap = even share. The move loop below sheds only what exceeds it, so a balanced
	// rack is a no-op while any machine over the cap (a parity risk) is always fixed.
	maxPerMachine := ceilDivide(total, len(machines))
	if maxPerMachine < 1 {
		maxPerMachine = 1
	}

	type pending struct {
		shardID int
		src     *Node
	}
	var toMove []pending
	for _, host := range machineKeys {
		shards := shardsPerMachine[host]
		for i := 0; i < len(shards)-maxPerMachine; i++ {
			if src := nodeHoldingShard(machines[host], vk, shards[i]); src != nil {
				toMove = append(toMove, pending{shards[i], src})
			}
		}
	}

	var moves []*move
	for _, pm := range toMove {
		// A machine is a viable target only if a node on it can actually take the
		// shard (free slot, under SameRackCount), so a capped machine is skipped
		// rather than settled on and the move dropped.
		destHost, ok := pickTarget(machineKeys, shardsPerMachine, maxPerMachine, nil,
			func(h string) bool {
				return h != pm.src.host && pickBestNodeForVolumeOnDisk(machines[h], vk, rp, diskType) != nil
			},
			func(string) bool { return true },
			func(h string) int {
				n := 0
				for _, node := range machines[h] {
					n += freeSlotsForType(node, diskType)
				}
				return n
			})
		if !ok {
			continue
		}
		destNode := pickBestNodeForVolumeOnDisk(machines[destHost], vk, rp, diskType)
		if destNode == nil {
			continue
		}
		destDisk := pickBestDiskOnNode(destNode, vk, diskType, pm.shardID, dataShards)
		moves = append(moves, &move{
			volumeID:   vk.vid,
			shardID:    pm.shardID,
			collection: vk.collection,
			source:     pm.src,
			sourceDisk: shardDiskID(pm.src, vk, pm.shardID),
			target:     destNode,
			targetDisk: destDisk,
			phase:      "within_rack",
		})
		freed := releaseShard(pm.src, vk, pm.shardID)
		reserveShard(destNode, vk, pm.shardID, destDisk)
		shardsPerMachine[destHost] = append(shardsPerMachine[destHost], pm.shardID)
		shardsPerMachine[pm.src.host] = removeInt(shardsPerMachine[pm.src.host], pm.shardID)
		pm.src.freeSlots += freed
		destNode.freeSlots--
		r.freeSlots += freed - 1
	}
	return moves
}

// withinRackNodeSpread spreads a volume's shards evenly across a rack's nodes (data
// then parity, parity anti-affine to data-bearing nodes). This fallback runs when
// machine fault tolerance is unachievable, so it is cosmetic load distribution:
// honor the imbalance threshold and defer to the global utilization phase rather than
// churning a count-balancing move that can worsen utilization (machine spreading,
// which is durability, bypasses the threshold instead).
func withinRackNodeSpread(vk volKey, r *rack, diskType string, threshold float64, dataShards int, rp *super_block.ReplicaPlacement) []*move {
	numNodes := len(r.nodes)
	gateData, gateParity := shardsByGroup(vk, r.nodes, dataShards, func(n *Node) string { return n.id })
	if !typeImbalanced(gateData, numNodes, threshold) && !typeImbalanced(gateParity, numNodes, threshold) {
		return nil
	}
	nodeShardCount := countShardsByNode(vk, r.nodes)

	dataPerNode, _ := shardsByGroup(vk, r.nodes, dataShards, func(n *Node) string { return n.id })
	moves := balanceShardTypeAcrossNodes(vk, r, diskType, dataShards,
		dataPerNode, nodeShardCount, ceilDivide(sumLens(dataPerNode), numNodes), nil, rp)

	dataPerNode, parityPerNode := shardsByGroup(vk, r.nodes, dataShards, func(n *Node) string { return n.id })
	antiAffinity := make(map[string]bool)
	for nodeID, shards := range dataPerNode {
		if len(shards) > 0 {
			antiAffinity[nodeID] = true
		}
	}
	return append(moves, balanceShardTypeAcrossNodes(vk, r, diskType, dataShards,
		parityPerNode, nodeShardCount, ceilDivide(sumLens(parityPerNode), numNodes), antiAffinity, rp)...)
}

// balanceShardTypeAcrossNodes spreads one shard type of a volume across a rack's
// nodes, moving from nodes over maxPerNode to under-loaded ones.
func balanceShardTypeAcrossNodes(vk volKey, r *rack, diskType string, dataShards int, shardsPerNode map[string][]int, nodeShardCount map[string]int, maxPerNode int, antiAffinity map[string]bool, rp *super_block.ReplicaPlacement) []*move {
	if maxPerNode < 1 {
		maxPerNode = 1
	}
	nodeKeys := sortedNodeKeys(r.nodes)

	type pending struct {
		shardID int
		src     *Node
	}
	var toMove []pending
	for _, nodeID := range nodeKeys {
		shards := append([]int(nil), shardsPerNode[nodeID]...)
		if len(shards) <= maxPerNode {
			continue
		}
		sort.Ints(shards)
		src := r.nodes[nodeID]
		for i := 0; i < len(shards)-maxPerNode; i++ {
			toMove = append(toMove, pending{shards[i], src})
		}
	}

	var moves []*move
	for _, pm := range toMove {
		destID, ok := pickTarget(nodeKeys, shardsPerNode, maxPerNode, antiAffinity,
			func(n string) bool {
				node := r.nodes[n]
				return n != pm.src.id && freeSlotsForType(node, diskType) > 0 &&
					(node.machine == pm.src.machine || node.machine.spare(vk) > 0)
			},
			func(n string) bool {
				if rp != nil && rp.SameRackCount > 0 {
					return nodeShardCount[n] < rp.SameRackCount
				}
				return true
			},
			func(n string) int { return freeSlotsForType(r.nodes[n], diskType) })
		if !ok {
			continue
		}
		destNode := r.nodes[destID]
		destDisk := pickBestDiskOnNode(destNode, vk, diskType, pm.shardID, dataShards)
		moves = append(moves, &move{
			volumeID:   vk.vid,
			shardID:    pm.shardID,
			collection: vk.collection,
			source:     pm.src,
			sourceDisk: shardDiskID(pm.src, vk, pm.shardID),
			target:     destNode,
			targetDisk: destDisk,
			phase:      "within_rack",
		})
		freed := releaseShard(pm.src, vk, pm.shardID)
		reserveShard(destNode, vk, pm.shardID, destDisk)
		shardsPerNode[destID] = append(shardsPerNode[destID], pm.shardID)
		shardsPerNode[pm.src.id] = removeInt(shardsPerNode[pm.src.id], pm.shardID)
		nodeShardCount[destID]++
		nodeShardCount[pm.src.id]--
		pm.src.freeSlots += freed
		destNode.freeSlots--
		r.freeSlots += freed - 1
	}
	return moves
}

// detectGlobalImbalance balances total EC shard load across the nodes of each
// rack (across all volumes), using utilization ratios so heterogeneous-capacity
// nodes are compared fairly.
func detectGlobalImbalance(nodes map[string]*Node, racks map[string]*rack, diskType string, threshold float64, dataShardsByVolume, parityShardsByVolume map[volKey]int, rp *super_block.ReplicaPlacement, maxMovesPerRack int, byUtilization bool) []*move {
	var moves []*move

	for _, rackID := range sortedKeys(racks) {
		r := racks[rackID]
		if len(r.nodes) <= 1 {
			continue
		}
		rackMachineCount := len(buildMachines(r))

		nodeShardCounts := make(map[string]int)
		totalShards := 0
		for nodeID, node := range r.nodes {
			count := 0
			for _, info := range node.shards {
				count += info.shardBits.Count()
			}
			nodeShardCounts[nodeID] = count
			totalShards += count
		}
		if totalShards == 0 {
			continue
		}

		// The balance metric is shards/capacity. For utilization balancing the
		// capacity is the node's real shard-slot capacity; for raw-count balancing
		// it is a constant 1, so the metric reduces to the raw shard count. Either
		// way a node can only receive while its real freeSlots remain.
		nodeCapacity := make(map[string]int, len(r.nodes))
		for nodeID, count := range nodeShardCounts {
			if byUtilization {
				nodeCapacity[nodeID] = count + r.nodes[nodeID].freeSlots
			} else {
				nodeCapacity[nodeID] = 1
			}
		}
		if !exceedsUtilImbalanceThreshold(nodeShardCounts, nodeCapacity, threshold) {
			continue
		}

		// Each iteration moves one shard. 0 means unlimited (drain to balance in
		// one pass) — bounded by totalShards since the convergence guard stops
		// once no beneficial move remains.
		iterations := maxMovesPerRack
		if iterations <= 0 {
			iterations = totalShards
		}
		spread := newRackSpread(r)
		blocked := make(blockedPairs)
		for i := 0; i < iterations; i++ {
			m := planGlobalMove(r, spread, blocked, rackMachineCount, nodeShardCounts, nodeCapacity, diskType, dataShardsByVolume, parityShardsByVolume, rp)
			if m == nil {
				break
			}
			moves = append(moves, m)
			vk := volKey{collection: m.collection, vid: m.volumeID}
			freed := releaseShard(m.source, vk, m.shardID)
			reserveShard(m.target, vk, m.shardID, m.targetDisk)
			spread.move(vk, m.source.host, m.target.host)
			blocked.forget(m.source, m.target)
			nodeShardCounts[m.source.id]--
			nodeShardCounts[m.target.id]++
			m.source.freeSlots += freed
			m.target.freeSlots--
		}
	}

	return moves
}

// rackSpread indexes each volume's shard counts in a rack, per machine and in
// total, so the global phase can check spread without rescanning the rack.
type rackSpread struct {
	machine map[volKey]map[string]int
	rack    map[volKey]int
	// perNode is set when every machine is one node. The within-rack phase
	// spreads data and parity shards each evenly then, and not their sum.
	perNode bool
}

func newRackSpread(r *rack) rackSpread {
	s := rackSpread{machine: make(map[volKey]map[string]int), rack: make(map[volKey]int), perNode: len(buildMachines(r)) == len(r.nodes)}
	for _, n := range r.nodes {
		for vk, info := range n.shards {
			c := info.shardBits.Count()
			if c == 0 {
				continue
			}
			if s.machine[vk] == nil {
				s.machine[vk] = make(map[string]int)
			}
			s.machine[vk][n.host] += c
			s.rack[vk] += c
		}
	}
	return s
}

// move records one shard of vk leaving fromHost for toHost within the rack.
func (s rackSpread) move(vk volKey, fromHost, toHost string) {
	s.machine[vk][fromHost]--
	s.machine[vk][toHost]++
}

// blockedPairs remembers source/target pairs with no movable shard, so a long
// drain does not rescan them every iteration.
type blockedPairs map[[2]*Node]bool

// forget drops the pairs a move from source to target can unblock. Losing a
// shard only narrows source's options and gaining one only narrows target's, so
// within a machine only target as a source (it holds a new shard) and source as
// a target (it no longer holds one) can open up. A move between machines also
// changes the volume's count on both machines, which every pair touching either
// machine checks.
func (b blockedPairs) forget(source, target *Node) {
	crossMachine := source.host != target.host
	for pair := range b {
		from, to := pair[0], pair[1]
		if from == target || to == source ||
			(crossMachine && (from.host == source.host || from.host == target.host || to.host == source.host || to.host == target.host)) {
			delete(b, pair)
		}
	}
}

// planGlobalMove picks one shard to move from a fuller node to an emptier one in
// the rack, or returns nil when no move would narrow the gap. Sources are tried
// fullest first and destinations emptiest first once they hold the shard, so a
// node whose shards cannot go to the emptiest node still drains to the next one
// that can take them, such as another disk on its own machine.
func planGlobalMove(r *rack, spread rackSpread, blocked blockedPairs, rackMachineCount int, counts, capacity map[string]int, diskType string, dataShardsByVolume, parityShardsByVolume map[volKey]int, rp *super_block.ReplicaPlacement) *move {
	util := func(n *Node, delta int) float64 {
		return float64(counts[n.id]+delta) / float64(capacity[n.id])
	}
	var sources, targets []*Node
	for _, n := range sortedNodeSlice(r.nodes) {
		if capacity[n.id] <= 0 {
			continue
		}
		sources = append(sources, n)
		if n.receiveSlots() > 0 {
			targets = append(targets, n)
		}
	}
	sort.SliceStable(sources, func(i, j int) bool { return util(sources[i], 0) > util(sources[j], 0) })
	sort.SliceStable(targets, func(i, j int) bool { return util(targets[i], 1) < util(targets[j], 1) })
	for _, source := range sources {
		for _, target := range targets {
			if target.id == source.id {
				continue
			}
			// Targets are ordered by their fullness after taking the shard, so once
			// one would end up fuller than the source, every later one would too.
			if util(target, 1) > util(source, -1) {
				break
			}
			pair := [2]*Node{source, target}
			if blocked[pair] {
				continue
			}
			if m := pickGlobalShard(spread, rackMachineCount, source, target, diskType, dataShardsByVolume, parityShardsByVolume, rp); m != nil {
				return m
			}
			blocked[pair] = true
		}
	}
	return nil
}

// pickGlobalShard returns a move of one of source's shards to target that keeps
// each volume spread across machines and a node within rp's SameRackCount, or nil.
func pickGlobalShard(spread rackSpread, rackMachineCount int, source, target *Node, diskType string, dataShardsByVolume, parityShardsByVolume map[volKey]int, rp *super_block.ReplicaPlacement) *move {
	sameMachine := source.host == target.host
	// Prefer a volume absent from the target's machine (pass 0) before adding to
	// one already there (pass 1), to keep volumes spread.
	for pass := 0; pass < 2; pass++ {
		for _, vk := range sortedVolumeKeys(source.shards) {
			info := source.shards[vk]
			if info.frozen {
				continue
			}
			targetInfo := target.shards[vk]
			// A node at SameRackCount takes no more, unless the source is over it:
			// where the limit cannot be met, this is what spreads the surplus.
			if rp != nil && rp.SameRackCount > 0 && volumeShardCount(target, vk) >= rp.SameRackCount && volumeShardCount(source, vk) <= rp.SameRackCount {
				continue
			}
			volumeOnTargetMachine := spread.machine[vk][target.host] > 0
			if pass == 0 && volumeOnTargetMachine {
				continue // pass 0: only volumes absent from the target machine
			}
			keepTypes := false
			if pass == 1 {
				if !volumeOnTargetMachine {
					continue
				}
				if sameMachine {
					// The machine's count is unchanged; keep the volume on as many
					// of the machine's disks as before by not doubling up on one.
					if targetInfo != nil && targetInfo.shardBits.Count() > 0 {
						continue
					}
				} else {
					// Protect the volume's machine spread only where it's achievable
					// (enough machines for this rack's shards to each stay within
					// parity); there a cross-machine load move is allowed only if it
					// doesn't raise the target machine's count past the source's.
					// Where it isn't achievable, capacity rules and any leveling move
					// is fine. Feasibility uses the rack's shards, not the whole volume.
					parity := parityShardsByVolume[vk]
					spreadFeasible := parity > 0 && rackMachineCount >= ceilDivide(spread.rack[vk], parity)
					if spreadFeasible && spread.machine[vk][target.host] >= spread.machine[vk][source.host] {
						continue
					}
					keepTypes = spreadFeasible && spread.perNode
				}
			}
			// Walk the volume's actual shard bitmap so custom ratios with more
			// than the standard total (ids 14..MaxShardCount-1) are candidates too.
			for sid := range info.shardBits.All() {
				if targetInfo != nil && targetInfo.shardBits.Has(sid) {
					continue
				}
				shardID := int(sid)
				dataShards := dataShardsByVolume[vk]
				if dataShards <= 0 {
					dataShards = erasure_coding.DataShardsCount
				}
				// The within-rack phase would move back a shard whose type the
				// target already holds as many of.
				if keepTypes && targetInfo != nil &&
					countSameType(targetInfo.shardBits, shardID, dataShards) >= countSameType(info.shardBits, shardID, dataShards) {
					continue
				}
				return &move{
					volumeID:   vk.vid,
					shardID:    shardID,
					collection: vk.collection,
					source:     source,
					sourceDisk: shardDiskID(source, vk, shardID),
					target:     target,
					targetDisk: pickBestDiskOnNode(target, vk, diskType, shardID, dataShards),
					phase:      "global",
				}
			}
		}
	}
	return nil
}

// countSameType counts the shards that are data, or parity, as shardID is.
func countSameType(bits erasure_coding.ShardBits, shardID, dataShards int) int {
	data := erasure_coding.ShardBits(1)<<dataShards - 1
	if shardID < dataShards {
		return (bits & data).Count()
	}
	return (bits &^ data).Count()
}

// shardsByGroup classifies a volume's shards into data (id < dataShards) and
// parity buckets, grouped by key(node).
func shardsByGroup(vk volKey, nodes map[string]*Node, dataShards int, key func(*Node) string) (dataPer, parityPer map[string][]int) {
	dataPer = make(map[string][]int)
	parityPer = make(map[string][]int)
	for _, node := range nodes {
		info, ok := node.shards[vk]
		if !ok {
			continue
		}
		k := key(node)
		for sid := range info.shardBits.All() {
			s := int(sid)
			if s < dataShards {
				dataPer[k] = append(dataPer[k], s)
			} else {
				parityPer[k] = append(parityPer[k], s)
			}
		}
	}
	return
}

// pickTarget selects a destination key with room for another shard of a type, in
// two passes: first excluding anti-affinity targets, then any valid target. Among
// valid targets it prefers the fewest shards of this type (even spread). Count
// ties break on remaining freeSlots, not sorted key order: otherwise 14/4
// leftovers always land on the first rack/machine/node ids and the extra shards
// of 4+4+3+3 never walk. Equal freeSlots still keep the first seen key so a
// single run stays deterministic. Node-in-rack Place remainders (after even) are
// freeSlots then liveShards — see pickNodeInRackEligible.
func pickTarget(candidates []string, shardsPerTarget map[string][]int, maxPerTarget int, antiAffinity map[string]bool, hasFreeSlots, withinLimit func(string) bool, freeSlots func(string) int) (string, bool) {
	try := func(skipAnti bool) (string, bool) {
		best := ""
		bestCount := maxPerTarget + 1
		bestFree := -1
		for _, c := range candidates {
			if skipAnti && antiAffinity[c] {
				continue
			}
			if !hasFreeSlots(c) {
				continue
			}
			if len(shardsPerTarget[c]) >= maxPerTarget {
				continue
			}
			if !withinLimit(c) {
				continue
			}
			cnt := len(shardsPerTarget[c])
			free := 0
			if freeSlots != nil {
				free = freeSlots(c)
			}
			if best == "" || cnt < bestCount || (cnt == bestCount && free > bestFree) {
				best, bestCount, bestFree = c, cnt, free
			}
		}
		return best, best != ""
	}
	if len(antiAffinity) > 0 {
		if t, ok := try(true); ok {
			return t, true
		}
	}
	return try(false)
}

// pickBestDiskOnNode chooses the physical disk to place a new shard of the
// volume: matching disk type with free capacity, preferring fewer total shards,
// far fewer shards of the same volume, and data/parity anti-affinity. Returns 0
// ("server picks") when no disk info or no disk with capacity.
func pickBestDiskOnNode(node *Node, vk volKey, diskType string, shardID, dataShardCount int) uint32 {
	if len(node.disks) == 0 {
		return 0
	}
	isDataShard := dataShardCount > 0 && shardID < dataShardCount
	info := node.shards[vk]

	var bestDiskID uint32
	bestScore := -1
	for _, diskID := range sortedDiskKeys(node.disks) {
		d := node.disks[diskID]
		if diskType != "" && d.diskType != diskType {
			continue
		}
		if d.freeSlots <= 0 || d.noReceive {
			continue
		}

		existingShards := 0
		hasData := false
		hasParity := false
		if info != nil {
			bits := info.diskShardBits[diskID]
			existingShards = bits.Count()
			if dataShardCount > 0 {
				for sid := range bits.All() {
					if int(sid) < dataShardCount {
						hasData = true
					} else {
						hasParity = true
					}
				}
			}
		}

		score := d.shardCount*10 + existingShards*100
		if dataShardCount > 0 {
			if isDataShard && hasParity {
				score += 1000
			} else if !isDataShard && hasData {
				score += 1000
			}
		}
		if bestScore == -1 || score < bestScore {
			bestScore = score
			bestDiskID = diskID
		}
	}
	return bestDiskID
}

// shardDiskID returns the disk holding the given shard of the volume, or 0.
func shardDiskID(node *Node, vk volKey, shardID int) uint32 {
	info, ok := node.shards[vk]
	if !ok {
		return 0
	}
	sid := erasure_coding.ShardId(shardID)
	for _, diskID := range sortedDiskKeys(info.diskShardBits) {
		if info.diskShardBits[diskID].Has(sid) {
			return diskID
		}
	}
	return 0
}

// reserveShard records a just-planned placement on the destination so later picks
// in the same run spread across disks/nodes.
func reserveShard(node *Node, vk volKey, shardID int, diskID uint32) {
	info, ok := node.shards[vk]
	if !ok {
		info = &volumeShards{collection: vk.collection, diskShardBits: make(map[uint32]erasure_coding.ShardBits)}
		node.shards[vk] = info
	}
	if info.diskShardBits == nil {
		info.diskShardBits = make(map[uint32]erasure_coding.ShardBits)
	}
	sid := erasure_coding.ShardId(shardID)
	info.shardBits = info.shardBits.Set(sid)
	info.diskShardBits[diskID] = info.diskShardBits[diskID].Set(sid)
	if d, ok := node.disks[diskID]; ok {
		d.shardCount++
		// Decrement unconditionally so reserve/release stay symmetric (releaseShard
		// credits a slot unconditionally). Callers only reserve onto disks
		// pickBestDisk* already vetted as having free slots, so this won't go
		// negative; if it ever did, freeSlots<=0 correctly reads as full.
		d.freeSlots--
	}
}

// releaseShard removes a shard of the volume from a node's model and returns the
// slots this frees for other shards: none when it was on a source-only disk.
func releaseShard(node *Node, vk volKey, shardID int) (freed int) {
	info, ok := node.shards[vk]
	if !ok {
		return 0
	}
	sid := erasure_coding.ShardId(shardID)
	for diskID, bits := range info.diskShardBits {
		if bits.Has(sid) {
			info.diskShardBits[diskID] = bits.Clear(sid)
			if !node.sourceOnly[diskID] {
				freed = 1
			}
			if d, ok := node.disks[diskID]; ok {
				d.shardCount--
				d.freeSlots++
			}
		}
	}
	info.shardBits = info.shardBits.Clear(sid)
	return freed
}

// applyMovesToTopology simulates moves so later phases see updated placement.
// Dedup moves (source==target) are deletions that this helper alone applies, so
// it also credits the freed disk/node/rack capacity — otherwise a slot opened by
// dedup could not be used by the cross-rack/within-rack/global phases in the same
// run. Non-dedup moves already had their slots accounted inline by the phase that
// produced them, so only their shard bits are (idempotently) re-asserted here.
func applyMovesToTopology(moves []*move, racks map[string]*rack) {
	for _, m := range moves {
		sid := erasure_coding.ShardId(m.shardID)
		vk := volKey{collection: m.collection, vid: m.volumeID}
		dedup := m.source.id == m.target.id
		freed := 1

		if srcInfo, ok := m.source.shards[vk]; ok {
			srcInfo.shardBits = srcInfo.shardBits.Clear(sid)
			for diskID := range srcInfo.diskShardBits {
				if !srcInfo.diskShardBits[diskID].Has(sid) {
					continue
				}
				srcInfo.diskShardBits[diskID] = srcInfo.diskShardBits[diskID].Clear(sid)
				if dedup {
					if m.source.sourceOnly[diskID] {
						freed = 0
					}
					if d, ok := m.source.disks[diskID]; ok {
						d.shardCount--
						d.freeSlots++
					}
				}
			}
		}

		if dedup {
			m.source.freeSlots += freed
			if r, ok := racks[m.source.rack]; ok {
				r.freeSlots += freed
			}
			continue
		}

		dstInfo, ok := m.target.shards[vk]
		if !ok {
			dstInfo = &volumeShards{collection: m.collection, diskShardBits: make(map[uint32]erasure_coding.ShardBits)}
			m.target.shards[vk] = dstInfo
		}
		if dstInfo.diskShardBits == nil {
			dstInfo.diskShardBits = make(map[uint32]erasure_coding.ShardBits)
		}
		dstInfo.shardBits = dstInfo.shardBits.Set(sid)
		dstInfo.diskShardBits[m.targetDisk] = dstInfo.diskShardBits[m.targetDisk].Set(sid)
	}
}

func volumeShardCount(node *Node, vk volKey) int {
	if info, ok := node.shards[vk]; ok {
		return info.shardBits.Count()
	}
	return 0
}

// nodeLiveShardCount is the disk-level EC shard cardinality (master EcShards),
// not the UI "EC volumes" count (len of the volume map). Place uses it as the
// remainder after even-this-volume and freeSlots (with deadband).
func nodeLiveShardCount(n *Node) int {
	if n == nil {
		return 0
	}
	total := 0
	for _, d := range n.disks {
		total += d.shardCount
	}
	return total
}

func nodeInRackHoldingShard(nodes map[string]*Node, rackID string, vk volKey, shardID int) *Node {
	var inRack []*Node
	for _, id := range sortedNodeKeys(nodes) {
		if nodes[id].rack == rackID {
			inRack = append(inRack, nodes[id])
		}
	}
	return nodeHoldingShard(inRack, vk, shardID)
}

// nodeHoldingShard returns the first node holding the given shard of the volume, or nil.
func nodeHoldingShard(nodes []*Node, vk volKey, shardID int) *Node {
	sid := erasure_coding.ShardId(shardID)
	for _, node := range nodes {
		if info, ok := node.shards[vk]; ok && info.shardBits.Has(sid) {
			return node
		}
	}
	return nil
}

// buildMachines groups a rack's nodes by host, each slice sorted by node id.
func buildMachines(r *rack) map[string][]*Node {
	machines := make(map[string][]*Node)
	for _, n := range sortedNodeSlice(r.nodes) {
		machines[n.host] = append(machines[n.host], n)
	}
	return machines
}

// rackVolumeShardCount returns how many of the volume's shards the whole rack holds.
func rackVolumeShardCount(r *rack, vk volKey) int {
	count := 0
	for _, n := range r.nodes {
		count += volumeShardCount(n, vk)
	}
	return count
}

// machineVolumeCount returns how many of the volume's shards the machine (host) holds.
func machineVolumeCount(r *rack, host string, vk volKey) int {
	count := 0
	for _, n := range r.nodes {
		if n.host != host {
			continue
		}
		if info, ok := n.shards[vk]; ok {
			count += info.shardBits.Count()
		}
	}
	return count
}

// machineHoldsVolume reports whether any node on the machine holds a shard of the volume.
func machineHoldsVolume(r *rack, host string, vk volKey) bool {
	return machineVolumeCount(r, host, vk) > 0
}

func sortedNodeSlice(nodes map[string]*Node) []*Node {
	ids := sortedNodeKeys(nodes)
	out := make([]*Node, 0, len(ids))
	for _, id := range ids {
		out = append(out, nodes[id])
	}
	return out
}

func countShardsByRack(vk volKey, nodes map[string]*Node) map[string]int {
	m := make(map[string]int)
	for _, node := range nodes {
		if info, ok := node.shards[vk]; ok {
			m[node.rack] += info.shardBits.Count()
		}
	}
	return m
}

func countShardsByHost(vk volKey, nodes map[string]*Node) map[string]int {
	m := make(map[string]int)
	for _, node := range nodes {
		if info, ok := node.shards[vk]; ok {
			m[node.host] += info.shardBits.Count()
		}
	}
	return m
}

// freeSlotsByHost sums each machine's free EC shard slots.
func freeSlotsByHost(nodes map[string]*Node) map[string]int {
	m := make(map[string]int)
	for _, node := range nodes {
		m[node.host] += node.freeSlots
	}
	return m
}

func countShardsByNode(vk volKey, nodes map[string]*Node) map[string]int {
	m := make(map[string]int)
	for id, node := range nodes {
		if info, ok := node.shards[vk]; ok {
			m[id] = info.shardBits.Count()
		}
	}
	return m
}

func sortedKeys[T any](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func sortedNodeKeys(nodes map[string]*Node) []string {
	return sortedKeys(nodes)
}

func sortedDiskKeys[T any](m map[uint32]T) []uint32 {
	keys := make([]uint32, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	return keys
}

func sortedVolumeKeys(m map[volKey]*volumeShards) []volKey {
	keys := make([]volKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].vid != keys[j].vid {
			return keys[i].vid < keys[j].vid
		}
		return keys[i].collection < keys[j].collection
	})
	return keys
}

func sumLens(m map[string][]int) int {
	total := 0
	for _, v := range m {
		total += len(v)
	}
	return total
}

func removeInt(s []int, v int) []int {
	for i, x := range s {
		if x == v {
			return append(s[:i], s[i+1:]...)
		}
	}
	return s
}

func ceilDivide(a, b int) int {
	if b == 0 {
		return 0
	}
	return (a + b - 1) / b
}

// typeImbalanced reports whether the shards of one type (data or parity),
// grouped by rack or node, are spread unevenly enough across numGroups to exceed
// the threshold. Gating per type (rather than on combined totals) ensures a
// data/parity skew is acted on even when the per-group totals are even.
func typeImbalanced(perGroup map[string][]int, numGroups int, threshold float64) bool {
	counts := make(map[string]int, len(perGroup))
	total := 0
	for k, v := range perGroup {
		counts[k] = len(v)
		total += len(v)
	}
	if total == 0 {
		return false
	}
	return exceedsImbalanceThreshold(counts, total, numGroups, threshold)
}

// exceedsImbalanceThreshold reports whether (max-min)/avg over numGroups exceeds
// the threshold. Groups missing from counts are treated as zero.
func exceedsImbalanceThreshold(counts map[string]int, total, numGroups int, threshold float64) bool {
	if numGroups <= 1 || total == 0 {
		return false
	}
	minCount := 0
	if len(counts) >= numGroups {
		minCount = total + 1
		for _, count := range counts {
			if count < minCount {
				minCount = count
			}
		}
	}
	maxCount := -1
	for _, count := range counts {
		if count > maxCount {
			maxCount = count
		}
	}
	avg := float64(total) / float64(numGroups)
	if avg == 0 {
		return false
	}
	return float64(maxCount-minCount)/avg > threshold
}

// exceedsUtilImbalanceThreshold compares fractional fullness (count/capacity) so
// heterogeneous-capacity nodes are evaluated fairly.
func exceedsUtilImbalanceThreshold(counts, capacities map[string]int, threshold float64) bool {
	minUtil := math.Inf(1)
	maxUtil := -1.0
	seen := 0
	for nodeID, count := range counts {
		capacity := capacities[nodeID]
		if capacity <= 0 {
			continue
		}
		util := float64(count) / float64(capacity)
		if util < minUtil {
			minUtil = util
		}
		if util > maxUtil {
			maxUtil = util
		}
		seen++
	}
	if seen < 2 || maxUtil <= 0 {
		return false
	}
	avg := (maxUtil + minUtil) / 2
	if avg == 0 {
		return false
	}
	return (maxUtil-minUtil)/avg > threshold
}
