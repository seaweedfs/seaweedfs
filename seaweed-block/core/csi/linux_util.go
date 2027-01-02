package csi

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

func NewDefaultNodeServer(nodeID, iqnPrefix string) *NodeServer {
	return NewDefaultNodeServerWithLookup(nodeID, iqnPrefix, nil)
}

func NewDefaultNodeServerWithLookup(nodeID, iqnPrefix string, lookup PublishTargetLookup) *NodeServer {
	return NewDefaultNodeServerWithLookupAndEventReporter(nodeID, iqnPrefix, lookup, nil)
}

func NewDefaultNodeServerWithLookupAndEventReporter(nodeID, iqnPrefix string, lookup PublishTargetLookup, reporter EventReporter) *NodeServer {
	return NewDefaultNodeServerWithState(nodeID, iqnPrefix, "", "", lookup, reporter)
}

// NewDefaultNodeServerWithState is the production node server: its records
// of staged volumes are kept under stateDir, which must persist across
// plugin restarts.
func NewDefaultNodeServerWithState(nodeID, iqnPrefix, nqnPrefix, stateDir string, lookup PublishTargetLookup, reporter EventReporter) *NodeServer {
	return NewNodeServer(NodeConfig{
		NodeID:        nodeID,
		IQNPrefix:     iqnPrefix,
		NQNPrefix:     nqnPrefix,
		StateDir:      stateDir,
		ISCSIUtil:     &realISCSIUtil{},
		NVMeUtil:      &realNVMeUtil{nodeID: nodeID},
		MountUtil:     &realMountUtil{},
		Lookup:        lookup,
		EventReporter: reporter,
	})
}

type realISCSIUtil struct {
	procRoot string    // "" is /proc
	said     sync.Once // that the node has no iscsiadm
}

// iscsiadm is an iscsiadm command: the node's own iscsiadm, when the plugin
// runs in a container and the node has one. iscsiadm hands iscsid C structures
// that differ between versions, and the iscsid that runs is the node's: with an
// iscsiadm of another version a login can fail or hang.
func (r *realISCSIUtil) iscsiadm(ctx context.Context, args ...string) *exec.Cmd {
	argv := append(r.nodeISCSIAdm(), args...)
	return exec.CommandContext(ctx, argv[0], argv[1:]...)
}

func (r *realISCSIUtil) nodeISCSIAdm() []string {
	proc := cmp.Or(r.procRoot, "/proc")
	// With hostPID, process 1 is the node's, in the node's mount namespace.
	own, ownErr := os.Readlink(filepath.Join(proc, "self/ns/mnt"))
	node, nodeErr := os.Readlink(filepath.Join(proc, "1/ns/mnt"))
	if ownErr == nil && nodeErr == nil && own != node {
		for _, path := range []string{"/usr/sbin/iscsiadm", "/sbin/iscsiadm", "/usr/bin/iscsiadm"} {
			// Lstat: a link to an absolute path leads elsewhere from here.
			if _, err := os.Lstat(filepath.Join(proc, "1/root", path)); err == nil {
				return []string{"nsenter", "--target=1", "--mount", "--", path}
			}
		}
		r.said.Do(func() {
			log.Print("blockcsi: the node has no iscsiadm; the one of this image can fail to log in when the node's iscsid is of another version")
		})
	}
	return []string{"iscsiadm"}
}

func (r *realISCSIUtil) Discovery(ctx context.Context, iqn, portal string) error {
	cmd := r.iscsiadm(ctx, "-m", "discovery", "-t", "sendtargets", "-p", portal)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("iscsiadm discovery: %s: %w", string(out), err)
	}
	// A node that boots logs in to every "automatic" target it has a record of.
	// The pod of this volume may run on another node by then. Set here, so that
	// no stage that fails before its login leaves such a record.
	cmd = r.iscsiadm(ctx, "-m", "node", "-T", iqn, "-p", portal, "--op=update", "-n", "node.startup", "-v", "manual")
	out, err = cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("iscsiadm set node.startup: %s: %w", string(out), err)
	}
	return nil
}

func (r *realISCSIUtil) ConfigureCHAP(ctx context.Context, iqn, portal string, auth ISCSIAuth) error {
	updates := []struct {
		key   string
		value string
	}{
		{key: "node.session.auth.authmethod", value: "CHAP"},
		{key: "node.session.auth.username", value: auth.Username},
		{key: "node.session.auth.password", value: auth.Secret},
	}
	for _, update := range updates {
		cmd := r.iscsiadm(ctx, "-m", "node", "-T", iqn, "-p", portal, "--op=update", "-n", update.key, "-v", update.value)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("iscsiadm configure CHAP %s: %s: %w", update.key, string(out), err)
		}
	}
	return nil
}

func (r *realISCSIUtil) Login(ctx context.Context, iqn, portal string) error {
	cmd := r.iscsiadm(ctx, "-m", "node", "-T", iqn, "-p", portal, "--login")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("iscsiadm login: %s: %w", string(out), err)
	}
	return nil
}

func (r *realISCSIUtil) Logout(ctx context.Context, iqn string) error {
	cmd := r.iscsiadm(ctx, "-m", "node", "-T", iqn, "--logout")
	out, err := cmd.CombinedOutput()
	if err != nil {
		if strings.Contains(string(out), "No matching sessions") {
			return nil
		}
		return fmt.Errorf("iscsiadm logout: %s: %w", string(out), err)
	}
	return nil
}

func (r *realISCSIUtil) GetDeviceByIQN(ctx context.Context, iqn, portal string) (string, error) {
	deadline := time.After(10 * time.Second)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-deadline:
			return "", fmt.Errorf("timeout waiting for device for IQN %s portal %s", iqn, portal)
		case <-ticker.C:
			matches, err := filepath.Glob(fmt.Sprintf("/dev/disk/by-path/*%s*", iqn))
			if err != nil {
				continue
			}
			for _, match := range matches {
				if strings.Contains(match, "-part") {
					continue
				}
				if portal != "" && !iscsiByPathMatchesPortal(match, portal) {
					continue
				}
				dev, err := filepath.EvalSymlinks(match)
				if err != nil {
					continue
				}
				return dev, nil
			}
		}
	}
}

func (r *realISCSIUtil) GetMultipathDeviceByIQN(ctx context.Context, iqn string, minPaths int) (string, error) {
	if minPaths < 2 {
		return "", fmt.Errorf("multipath requires at least two paths, got %d", minPaths)
	}
	deadline := time.After(20 * time.Second)
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	_ = refreshMultipathMaps(ctx)
	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-deadline:
			return "", fmt.Errorf("timeout waiting for multipath device for IQN %s paths >= %d", iqn, minPaths)
		case <-ticker.C:
			dev, paths, err := iscsiMultipathDeviceForIQN(ctx, iqn)
			if err != nil || dev == "" || paths < minPaths {
				continue
			}
			return dev, nil
		}
	}
}

func refreshMultipathMaps(ctx context.Context) error {
	cmdCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cmdCtx, "multipath", "-r")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("multipath -r: %s: %w", string(out), err)
	}
	return nil
}

func iscsiMultipathDeviceForIQN(ctx context.Context, iqn string) (string, int, error) {
	cmdCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cmdCtx, "multipath", "-ll")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", 0, fmt.Errorf("multipath -ll: %s: %w", string(out), err)
	}
	return parseISCSIMultipathDeviceForIQN(string(out), iqn, iscsiRawDevicesForIQN(iqn))
}

func iscsiRawDevicesForIQN(iqn string) map[string]struct{} {
	out := map[string]struct{}{}
	matches, err := filepath.Glob(fmt.Sprintf("/dev/disk/by-path/*%s*", iqn))
	if err != nil {
		return out
	}
	for _, match := range matches {
		if strings.Contains(match, "-part") {
			continue
		}
		dev, err := filepath.EvalSymlinks(match)
		if err != nil {
			continue
		}
		base := filepath.Base(dev)
		if base != "" {
			out[base] = struct{}{}
		}
	}
	return out
}

func parseISCSIMultipathDeviceForIQN(out, iqn string, rawDevices map[string]struct{}) (string, int, error) {
	lines := strings.Split(out, "\n")
	for i, line := range lines {
		if !multipathLooksLikeMapHeader(line) {
			continue
		}
		if !strings.Contains(line, iqn) && !multipathBlockContainsRawDevice(lines, i+1, rawDevices) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		device := "/dev/mapper/" + fields[0]
		paths := 0
		for j := i + 1; j < len(lines); j++ {
			next := lines[j]
			if strings.TrimSpace(next) == "" {
				break
			}
			if multipathLooksLikeMapHeader(next) {
				break
			}
			if strings.Contains(next, " active") || strings.Contains(next, " ready") || strings.Contains(next, " running") {
				paths++
			}
		}
		if paths == 0 {
			paths = 1
		}
		return device, paths, nil
	}
	return "", 0, nil
}

func multipathLooksLikeMapHeader(line string) bool {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || strings.HasPrefix(trimmed, "|") || strings.HasPrefix(trimmed, "`") {
		return false
	}
	return strings.Contains(trimmed, "(") && strings.Contains(trimmed, ")")
}

func multipathBlockContainsRawDevice(lines []string, start int, rawDevices map[string]struct{}) bool {
	if len(rawDevices) == 0 {
		return false
	}
	for j := start; j < len(lines); j++ {
		next := lines[j]
		if strings.TrimSpace(next) == "" {
			break
		}
		if multipathLooksLikeMapHeader(next) {
			break
		}
		for dev := range rawDevices {
			if multipathLineContainsDevice(next, dev) {
				return true
			}
		}
	}
	return false
}

func multipathLineContainsDevice(line, dev string) bool {
	for _, field := range strings.Fields(line) {
		if field == dev {
			return true
		}
	}
	return false
}

func (r *realISCSIUtil) IsLoggedIn(ctx context.Context, iqn, portal string) (bool, error) {
	cmd := r.iscsiadm(ctx, "-m", "session")
	out, err := cmd.CombinedOutput()
	if err != nil {
		outStr := string(out)
		if strings.Contains(outStr, "No active sessions") {
			return false, nil
		}
		if exitErr, ok := err.(*exec.ExitError); ok && exitErr.ExitCode() == 21 {
			return false, nil
		}
		return false, fmt.Errorf("iscsiadm session: %s: %w", outStr, err)
	}
	return iscsiSessionContainsTarget(string(out), iqn, portal), nil
}

func (r *realISCSIUtil) SessionPortals(ctx context.Context, iqn string) ([]string, error) {
	cmd := r.iscsiadm(ctx, "-m", "session", "-P", "1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		outStr := string(out)
		if strings.Contains(outStr, "No active sessions") {
			return nil, nil
		}
		if exitErr, ok := err.(*exec.ExitError); ok && exitErr.ExitCode() == 21 {
			return nil, nil
		}
		return nil, fmt.Errorf("iscsiadm session: %s: %w", outStr, err)
	}
	return iscsiSessionPortals(string(out), iqn), nil
}

// iscsiSessionPortals parses `iscsiadm -m session -P 1` and returns one entry
// per session (SID line) of target iqn: the session's portal (host:port) when
// it is logged in, else "". A session whose portal or state cannot be read, and a
// target block with no session, are kept as "", never dropped.
func iscsiSessionPortals(out, iqn string) []string {
	var portals []string
	inTarget, sawSession := false, false
	current, portal := -1, ""
	closeTarget := func() {
		if inTarget && !sawSession {
			portals = append(portals, "")
		}
	}
	for _, raw := range strings.Split(out, "\n") {
		line := strings.TrimSpace(raw)
		switch {
		case strings.HasPrefix(line, "Target:"):
			closeTarget()
			fields := strings.Fields(strings.TrimPrefix(line, "Target:"))
			inTarget = len(fields) > 0 && fields[0] == iqn
			sawSession, current, portal = false, -1, ""
		case !inTarget:
		case strings.HasPrefix(line, "Current Portal:"):
			// Printed only when the portal changes: the sessions below it,
			// one SID each, share it.
			portal = strings.TrimSpace(strings.TrimPrefix(line, "Current Portal:"))
			if k := strings.LastIndex(portal, ","); k >= 0 {
				portal = portal[:k]
			}
		case strings.HasPrefix(line, "SID:"):
			sawSession = true
			portals = append(portals, "")
			current = len(portals) - 1
		case strings.HasPrefix(line, "iSCSI Session State:"):
			state := strings.TrimSpace(strings.TrimPrefix(line, "iSCSI Session State:"))
			if current >= 0 && portal != "" && state == "LOGGED_IN" {
				portals[current] = portal
			}
		}
	}
	closeTarget()
	return portals
}

func iscsiSessionContainsTarget(out, iqn, portal string) bool {
	for _, line := range strings.Split(out, "\n") {
		if !strings.Contains(line, iqn) {
			continue
		}
		if portal == "" || strings.Contains(line, portal) || strings.Contains(line, iscsiPortalHostPortForByPath(portal)) {
			return true
		}
	}
	return false
}

func iscsiByPathMatchesPortal(path, portal string) bool {
	if portal == "" {
		return true
	}
	return strings.Contains(path, portal) || strings.Contains(path, iscsiPortalHostPortForByPath(portal))
}

func iscsiPortalHostPortForByPath(portal string) string {
	return strings.ReplaceAll(portal, ":", "-")
}

func (r *realISCSIUtil) RescanDevice(ctx context.Context, iqn string) error {
	cmd := r.iscsiadm(ctx, "-m", "node", "-T", iqn, "--rescan")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("iscsiadm rescan: %s: %w", string(out), err)
	}
	return nil
}

// realNVMeUtil reads the kernel's NVMe state under sysRoot ("/sys" when empty).
// loadCore loads the nvme_core kernel module ("modprobe nvme_core" when nil).
// nodeID is the CSI node ID that the node's NVMe host identity comes from.
type realNVMeUtil struct {
	nodeID   string
	sysRoot  string
	loadCore func(ctx context.Context) error
}

func (r *realNVMeUtil) sys() string {
	if r.sysRoot == "" {
		return "/sys"
	}
	return r.sysRoot
}

func (r *realNVMeUtil) Connect(ctx context.Context, transport FrontendTransport, addr, nqn string) error {
	transport = normalizeFrontendTransport(ProtocolNVMe, transport)
	if transport != FrontendTransportTCP && transport != FrontendTransportRDMA {
		return fmt.Errorf("invalid NVMe transport %q; want tcp or rdma", transport)
	}
	host, port, err := splitHostPort(addr)
	if err != nil {
		return err
	}
	identity := nodeNVMeHostIdentity(r.nodeID)
	cmd := exec.CommandContext(ctx, "nvme", "connect", "-t", string(transport), "-a", host, "-s", port, "-n", nqn,
		"--hostnqn", identity.nqn, "--hostid", identity.id)
	out, err := cmd.CombinedOutput()
	if err != nil {
		if nvmeConnectAlreadyConnected(string(out)) {
			return nil
		}
		return fmt.Errorf("nvme connect: %s: %w", string(out), err)
	}
	return nil
}

// nvmeHostIdentity is what a target tells hosts apart by. The kernel refuses one
// NQN with two identifiers and one identifier with two NQNs, so the two always
// go together.
type nvmeHostIdentity struct {
	nqn string
	id  string
}

// nodeNVMeHostIdentity derives the identity from the node ID, so it is the
// node's own and outlives the plugin. /etc/nvme of the image is no identity: it
// is the same on every node.
func nodeNVMeHostIdentity(nodeID string) nvmeHostIdentity {
	sum := sha256.Sum256([]byte(DriverName + "/node/" + nodeID))
	u := sum[:16]
	u[6] = u[6]&0x0f | 0x80 // UUID version 8
	u[8] = u[8]&0x3f | 0x80 // RFC 9562 variant
	id := fmt.Sprintf("%x-%x-%x-%x-%x", u[:4], u[4:6], u[6:8], u[8:10], u[10:])
	return nvmeHostIdentity{nqn: "nqn.2014-08.org.nvmexpress:uuid:" + id, id: id}
}

func nvmeConnectAlreadyConnected(out string) bool {
	return strings.Contains(strings.ToLower(out), "already connected")
}

func (r *realNVMeUtil) Disconnect(ctx context.Context, nqn string) error {
	cmd := exec.CommandContext(ctx, "nvme", "disconnect", "-n", nqn)
	out, err := cmd.CombinedOutput()
	if err != nil {
		outStr := string(out)
		if strings.Contains(outStr, "No such") || strings.Contains(outStr, "not found") {
			return nil
		}
		return fmt.Errorf("nvme disconnect: %s: %w", outStr, err)
	}
	return nil
}

func (r *realNVMeUtil) DisconnectPath(ctx context.Context, controller string) error {
	if controller == "" {
		return fmt.Errorf("nvme controller is required for scoped disconnect")
	}
	cmd := exec.CommandContext(ctx, "nvme", "disconnect", "-d", controller)
	out, err := cmd.CombinedOutput()
	if err != nil {
		outStr := string(out)
		if strings.Contains(outStr, "No such") || strings.Contains(outStr, "not found") {
			return nil
		}
		return fmt.Errorf("nvme disconnect path: %s: %w", outStr, err)
	}
	return nil
}

func (r *realNVMeUtil) IsConnected(ctx context.Context, nqn string) (bool, error) {
	doc, err := nvmeListSubsystems(ctx)
	if err != nil {
		return false, err
	}
	return nvmeSubsystemPathCount(doc, nqn) > 0, nil
}

func (r *realNVMeUtil) IsPathConnected(ctx context.Context, nqn string, transport FrontendTransport, addr string) (bool, error) {
	doc, err := nvmeListSubsystems(ctx)
	if err != nil {
		return false, err
	}
	return nvmeSubsystemHasPath(doc, nqn, transport, addr), nil
}

func (r *realNVMeUtil) ListPaths(ctx context.Context, nqn string) ([]NVMeConnectedPath, error) {
	doc, err := nvmeListSubsystems(ctx)
	if err != nil {
		return nil, err
	}
	return nvmeSubsystemPaths(doc, nqn), nil
}

// nvmeDeviceNotUniqueError refuses a volume whose NVMe device on this node is
// not exactly one block device (INV-CSI-NVME-DEVICE-UNIQUE-001). With native
// NVMe multipath off, each path to a subsystem is its own block device of the
// same namespace: staging one would leave the others as unmounted aliases of
// a mounted disk, with no failover between them.
type nvmeDeviceNotUniqueError struct {
	nqn   string
	what  string // what there is more than one of
	names []string
}

func (e *nvmeDeviceNotUniqueError) Error() string {
	return fmt.Sprintf("NQN %s has %d %s on this node (%s); a volume's NVMe device must be exactly one block device: enable native NVMe multipath (nvme_core.multipath=Y) or connect a single path",
		e.nqn, len(e.names), e.what, strings.Join(e.names, ", "))
}

// NativeMultipath reads nvme_core's multipath parameter. The parameter exists
// in sysfs only once the nvme_core module is loaded: on a node where nothing
// has loaded it yet, a missing parameter says nothing about the mode, so the
// module is loaded first. A module that cannot be loaded leaves the mode
// unknown (an error, with the reason). With the module loaded, a missing
// parameter counts as off (nvmeNativeMultipath).
func (r *realNVMeUtil) NativeMultipath(ctx context.Context) (bool, error) {
	core := filepath.Join(r.sys(), "module", "nvme_core")
	if _, err := os.Stat(core); errors.Is(err, os.ErrNotExist) {
		load := r.loadCore
		if load == nil {
			load = modprobeNVMeCore
		}
		if err := load(ctx); err != nil {
			return false, fmt.Errorf("the nvme_core kernel module is not loaded and could not be loaded: %w", err)
		}
		if _, err := os.Stat(core); err != nil {
			return false, fmt.Errorf("the nvme_core kernel module is not loaded (%s is missing after the load)", core)
		}
	} else if err != nil {
		return false, fmt.Errorf("the nvme_core kernel module's state cannot be read: %w", err)
	}
	return nvmeNativeMultipath(r.sys()), nil
}

// modprobeNVMeCore loads the nvme_core kernel module; loading a loaded module
// changes nothing.
func modprobeNVMeCore(ctx context.Context) error {
	out, err := exec.CommandContext(ctx, "modprobe", "nvme_core").CombinedOutput()
	if err != nil {
		return fmt.Errorf("modprobe nvme_core: %s: %w", strings.TrimSpace(string(out)), err)
	}
	return nil
}

// GetDeviceByNQN waits for the one block device of the subsystem nqn. It
// refuses at once, with nvmeDeviceNotUniqueError, when the kernel shows more
// than one; what it cannot read yet it reads again until its bound.
func (r *realNVMeUtil) GetDeviceByNQN(ctx context.Context, nqn string) (string, error) {
	deadline := time.After(30 * time.Second)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	var unread error
	for {
		select {
		case <-ctx.Done():
			if unread != nil {
				return "", fmt.Errorf("%w: %v", ctx.Err(), unread)
			}
			return "", ctx.Err()
		case <-deadline:
			if unread != nil {
				return "", fmt.Errorf("timeout waiting for NVMe namespace for NQN %s: %v", nqn, unread)
			}
			return "", fmt.Errorf("timeout waiting for NVMe namespace for NQN %s", nqn)
		case <-ticker.C:
			device, err := uniqueNVMeDevice(r.sys(), nqn)
			var notUnique *nvmeDeviceNotUniqueError
			if errors.As(err, &notUnique) {
				return "", err
			}
			if unread = err; err != nil {
				continue
			}
			if device != "" {
				return device, nil
			}
		}
	}
}

// uniqueNVMeDevice reads the one block device of the subsystem nqn from
// sysfs: "" when none has appeared. More than one device is refused. So are
// several controllers (paths) of the subsystem without native NVMe multipath,
// whatever devices show yet: the second path's namespace may not have
// appeared. Anything it cannot read is an error, never "no device". That is
// a cost for the whole node: one NVMe namespace or controller whose
// subsystem cannot be read keeps every NVMe stage waiting until its bound.
func uniqueNVMeDevice(sysRoot, nqn string) (string, error) {
	controllers, err := nvmeControllers(sysRoot, nqn)
	if err != nil {
		return "", err
	}
	if len(controllers) > 1 && !nvmeNativeMultipath(sysRoot) {
		return "", &nvmeDeviceNotUniqueError{nqn: nqn, what: "controllers (paths) without native NVMe multipath", names: controllers}
	}
	devices, err := nvmeNamespaceDevices(sysRoot, nqn)
	if err != nil {
		return "", err
	}
	switch len(devices) {
	case 0:
		return "", nil
	case 1:
		return devices[0], nil
	}
	return "", &nvmeDeviceNotUniqueError{nqn: nqn, what: "block devices", names: devices}
}

// nvmeNativeMultipath reports whether the kernel's native NVMe multipath is
// on. A parameter that is missing, unreadable or not "Y" counts as off, so
// the refusals that rest on it say "off or not available". This is a known
// refusal: a kernel that has native multipath and does not expose the
// parameter is treated as one without it (fail-safe; no such kernel's sysfs
// layout has been measured).
func nvmeNativeMultipath(sysRoot string) bool {
	raw, err := os.ReadFile(filepath.Join(sysRoot, "module", "nvme_core", "parameters", "multipath"))
	return err == nil && strings.TrimSpace(string(raw)) == "Y"
}

// nvmeControllers lists the controllers (paths) of the subsystem nqn:
// class/nvme/nvmeX whose subsysnqn is nqn.
func nvmeControllers(sysRoot, nqn string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(sysRoot, "class", "nvme"))
	if err != nil {
		return nil, err
	}
	ctrlPattern := regexp.MustCompile(`^nvme[0-9]+$`)
	var controllers []string
	for _, entry := range entries {
		name := entry.Name()
		if !ctrlPattern.MatchString(name) {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(sysRoot, "class", "nvme", name, "subsysnqn"))
		if err != nil {
			return nil, fmt.Errorf("nvme controller %s: its subsystem cannot be read: %w", name, err)
		}
		if strings.TrimSpace(string(raw)) == nqn {
			controllers = append(controllers, name)
		}
	}
	return controllers, nil
}

func splitHostPort(addr string) (string, string, error) {
	parts := strings.LastIndex(addr, ":")
	if parts <= 0 || parts == len(addr)-1 {
		return "", "", fmt.Errorf("nvme address %q must be host:port", addr)
	}
	return addr[:parts], addr[parts+1:], nil
}

func nvmeListSubsystems(ctx context.Context) (any, error) {
	cmd := exec.CommandContext(ctx, "nvme", "list-subsys", "-o", "json")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("nvme list-subsys: %s: %w", string(out), err)
	}
	var doc any
	if err := json.Unmarshal(out, &doc); err != nil {
		return nil, fmt.Errorf("parse nvme list-subsys: %w", err)
	}
	return doc, nil
}

func nvmeSubsystemPathCount(doc any, nqn string) int {
	total := 0
	for _, sub := range iterNVMeSubsystems(doc) {
		if got, _ := sub["NQN"].(string); got != nqn {
			continue
		}
		if paths, ok := sub["Paths"].([]any); ok {
			total += len(paths)
		}
	}
	return total
}

func nvmeSubsystemHasPath(doc any, nqn string, transport FrontendTransport, addr string) bool {
	host, port, err := splitHostPort(addr)
	if err != nil {
		return false
	}
	for _, sub := range iterNVMeSubsystems(doc) {
		if got, _ := sub["NQN"].(string); got != nqn {
			continue
		}
		paths, _ := sub["Paths"].([]any)
		for _, path := range paths {
			pathMap, _ := path.(map[string]any)
			pathTransport, _ := pathMap["Transport"].(string)
			if FrontendTransport(strings.ToLower(pathTransport)) != transport {
				continue
			}
			pathState, _ := pathMap["State"].(string)
			if !strings.EqualFold(pathState, "live") {
				continue
			}
			rawAddr, _ := pathMap["Address"].(string)
			if rawAddr == "" {
				continue
			}
			fields := parseNVMeAddressFields(rawAddr)
			if fields["traddr"] == host && fields["trsvcid"] == port {
				return true
			}
		}
	}
	return false
}

func nvmeSubsystemPaths(doc any, nqn string) []NVMeConnectedPath {
	var out []NVMeConnectedPath
	for _, sub := range iterNVMeSubsystems(doc) {
		if got, _ := sub["NQN"].(string); got != nqn {
			continue
		}
		paths, _ := sub["Paths"].([]any)
		for _, path := range paths {
			pathMap, _ := path.(map[string]any)
			rawAddr, _ := pathMap["Address"].(string)
			fields := parseNVMeAddressFields(rawAddr)
			addr := ""
			if fields["traddr"] != "" && fields["trsvcid"] != "" {
				addr = fields["traddr"] + ":" + fields["trsvcid"]
			}
			// A path with neither address nor controller is kept, not
			// dropped: callers that count paths must see it.
			controller := nvmePathController(pathMap)
			pathTransport, _ := pathMap["Transport"].(string)
			pathState, _ := pathMap["State"].(string)
			out = append(out, NVMeConnectedPath{
				Addr:       addr,
				Controller: controller,
				Transport:  FrontendTransport(strings.ToLower(pathTransport)),
				State:      strings.ToLower(pathState),
			})
		}
	}
	return out
}

func nvmePathController(path map[string]any) string {
	for _, key := range []string{"Name", "Controller", "Device"} {
		raw, _ := path[key].(string)
		if raw == "" {
			continue
		}
		if strings.HasPrefix(raw, "/dev/") {
			return raw
		}
		return "/dev/" + raw
	}
	return ""
}

func parseNVMeAddressFields(raw string) map[string]string {
	out := map[string]string{}
	for _, part := range strings.Split(raw, ",") {
		key, value, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		out[strings.TrimSpace(key)] = strings.TrimSpace(value)
	}
	return out
}

func iterNVMeSubsystems(node any) []map[string]any {
	var out []map[string]any
	switch v := node.(type) {
	case map[string]any:
		if _, hasNQN := v["NQN"]; hasNQN {
			if _, hasPaths := v["Paths"]; hasPaths {
				out = append(out, v)
			}
		}
		if subs, ok := v["Subsystems"].([]any); ok {
			for _, sub := range subs {
				out = append(out, iterNVMeSubsystems(sub)...)
			}
		}
	case []any:
		for _, item := range v {
			out = append(out, iterNVMeSubsystems(item)...)
		}
	}
	return out
}

// nvmeNamespaceDevices lists the block devices of the NVMe subsystem nqn,
// read from sysfs under sysRoot. It asks each NVMe namespace block device for
// its own subsystem (block/nvmeXnY/device/subsysnqn): that device is the
// subsystem's head with native NVMe multipath on and the controller's
// namespace with it off (nvme_core.multipath=N). The subsystem's class
// directory lists a namespace only with multipath on, so it is not read. A
// hidden path device (nvmeXcYnZ) is never returned. A namespace whose
// subsystem cannot be read is an error: it may be one of this subsystem's.
func nvmeNamespaceDevices(sysRoot, nqn string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(sysRoot, "block"))
	if err != nil {
		return nil, err
	}
	nsPattern := regexp.MustCompile(`^nvme[0-9]+n[0-9]+$`)
	var devices []string
	for _, entry := range entries {
		name := entry.Name()
		if !nsPattern.MatchString(name) {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(sysRoot, "block", name, "device", "subsysnqn"))
		if err != nil {
			return nil, fmt.Errorf("nvme namespace %s: its subsystem cannot be read: %w", name, err)
		}
		if strings.TrimSpace(string(raw)) != nqn {
			continue
		}
		devices = append(devices, filepath.Join("/dev", name))
	}
	return devices, nil
}

type realMountUtil struct{}

func (r *realMountUtil) FormatAndMount(ctx context.Context, device, target, fsType string, mkfsOptions, mountOptions []string) error {
	formatted, err := r.isFormatted(ctx, device)
	if err != nil {
		return err
	}
	if formatted && fsType == "xfs" {
		cutOff, err := xfsCutOff(device)
		if err != nil {
			return fmt.Errorf("read the XFS superblock of %s: %w", device, err)
		}
		if cutOff {
			// Without -f, mkfs.xfs refuses a device that has an XFS superblock.
			formatted, mkfsOptions = false, append(slices.Clone(mkfsOptions), "-f")
		}
	}
	if !formatted {
		cmd := exec.CommandContext(ctx, "mkfs."+fsType, append(slices.Clone(mkfsOptions), device)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("mkfs.%s: %s: %w", fsType, string(out), err)
		}
	}
	args := []string{"-t", fsType}
	if len(mountOptions) > 0 {
		args = append(args, "-o", strings.Join(mountOptions, ","))
	}
	cmd := exec.CommandContext(ctx, "mount", append(args, device, target)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("mount: %s: %w", string(out), err)
	}
	return nil
}

func (r *realMountUtil) BindMount(ctx context.Context, source, target string, readOnly bool) error {
	cmd := exec.CommandContext(ctx, "mount", "--bind", source, target)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("bind mount: %s: %w", string(out), err)
	}
	if readOnly {
		cmd = exec.CommandContext(ctx, "mount", "-o", "remount,bind,ro", target)
		out, err = cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("remount ro: %s: %w", string(out), err)
		}
	}
	return nil
}

func (r *realMountUtil) Unmount(ctx context.Context, target string) error {
	cmd := exec.CommandContext(ctx, "umount", target)
	out, err := cmd.CombinedOutput()
	if err != nil {
		if strings.Contains(string(out), "not mounted") {
			return nil
		}
		return fmt.Errorf("umount: %s: %w", string(out), err)
	}
	return nil
}

func (r *realMountUtil) IsMounted(ctx context.Context, target string) (bool, error) {
	return mountedAt("/proc/self/mountinfo", target)
}

func (r *realMountUtil) isFormatted(ctx context.Context, device string) (bool, error) {
	cmd := exec.CommandContext(ctx, "blkid", "-p", device)
	out, err := cmd.CombinedOutput()
	if err != nil && (cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 2) {
		return false, fmt.Errorf("blkid: %s: %w", string(out), err)
	}
	if err == nil && strings.Contains(string(out), "TYPE=") {
		return true, nil
	}
	// blkid says the same of a device that it could not read.
	if err := readsEmpty(device); err != nil {
		return false, fmt.Errorf("blkid finds no filesystem on %s, but the device is not known to be empty and is not formatted: %w", device, err)
	}
	return false, nil
}

// readsEmpty reads the first 2 KiB of device: the boot sector, a partition
// table and the superblock of ext2, ext3, ext4 and XFS are there. It returns
// an error when they cannot be read or are not all zeros. An mkfs.ext4 that
// was interrupted leaves them zero: it writes its superblock last.
func readsEmpty(device string) error {
	head, err := readHead(device, 2048)
	if err != nil {
		return err
	}
	if !bytes.Equal(head, make([]byte, len(head))) {
		return errors.New("its first 2 KiB hold data")
	}
	return nil
}

// xfsCutOff reports whether device holds what an mkfs.xfs leaves that did not
// get to its end: a superblock marked "in progress". mkfs.xfs writes it so
// before the rest of the filesystem, and takes the mark away with its last
// write. No kernel mounts a filesystem that has the mark, so nothing was ever
// stored in this one. The checksum tells the mark from a damaged byte.
func xfsCutOff(device string) (bool, error) {
	const sectorSize, inProgress, checksum = 102, 126, 224 // their offsets in the superblock
	sb, err := readHead(device, 512)
	if err != nil || !bytes.HasPrefix(sb, []byte("XFSB")) || sb[inProgress] != 1 {
		return false, err
	}
	// The checksum is that of the whole sector, with zeros in its own place.
	sb, err = readHead(device, int(binary.BigEndian.Uint16(sb[sectorSize:])))
	if err != nil || len(sb) < checksum+4 {
		return false, err
	}
	want := binary.LittleEndian.Uint32(sb[checksum:])
	clear(sb[checksum : checksum+4])
	return crc32.Checksum(sb, crc32.MakeTable(crc32.Castagnoli)) == want, nil
}

// readHead reads the first size bytes of device.
func readHead(device string, size int) ([]byte, error) {
	f, err := os.Open(device)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	head := make([]byte, size)
	if _, err := io.ReadFull(f, head); err != nil {
		return nil, fmt.Errorf("read its first %d bytes: %w", size, err)
	}
	return head, nil
}

// mountedAt reports whether target is a mount point per the mountinfo file:
// a target that does not exist is not mounted; a mountinfo that cannot be
// read, or a target whose path cannot be resolved, is an error, never "not
// mounted". The root of an XFS that has shut down (its disk failed) answers no
// lstat. Its mount point is looked for under the name it has in its directory,
// and is reported as mounted, with the error.
func mountedAt(mountinfoPath, target string) (bool, error) {
	resolved, resolveErr := filepath.EvalSymlinks(target)
	if errors.Is(resolveErr, os.ErrNotExist) {
		return false, nil
	}
	if resolveErr != nil {
		resolveErr = fmt.Errorf("resolve %s: %w", target, resolveErr)
		clean := filepath.Clean(target) // Dir of "x/" is "x"
		dir, err := filepath.EvalSymlinks(filepath.Dir(clean))
		if err != nil {
			return false, resolveErr
		}
		resolved = filepath.Join(dir, filepath.Base(clean))
	}
	mountinfo, err := os.ReadFile(mountinfoPath)
	if err != nil {
		return false, fmt.Errorf("read %s: %w", mountinfoPath, err)
	}
	resolved = filepath.Clean(resolved)
	for _, line := range strings.Split(string(mountinfo), "\n") {
		if f := strings.Fields(line); len(f) > 4 && unescapeMountinfo(f[4]) == resolved {
			return true, resolveErr
		}
	}
	return false, resolveErr
}

// unescapeMountinfo decodes the octal escapes (\040 space, \011 tab, \012
// newline, \134 backslash) the kernel writes in mountinfo paths.
func unescapeMountinfo(field string) string {
	return strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`).Replace(field)
}

func (r *realMountUtil) DeviceMountPoints(ctx context.Context, device string) ([]string, error) {
	dev, err := filepath.EvalSymlinks(device)
	if err != nil {
		return nil, err
	}
	mountinfo, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return nil, err
	}
	return deviceMountPoints("/sys/class/block", filepath.Base(dev), string(mountinfo))
}

// statPartitionMarker looks up a sysfs partition marker; tests replace it.
var statPartitionMarker = os.Stat

// deviceMountPoints lists the mount points (per mountinfo, matched by
// major:minor) of block device name under sysBlock and of its partitions.
// A device, partition marker or number that cannot be read, or a device or
// partition held by another block device, is an error.
func deviceMountPoints(sysBlock, name, mountinfo string) ([]string, error) {
	dirs := []string{filepath.Join(sysBlock, name)}
	entries, err := os.ReadDir(dirs[0])
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), name) {
			continue
		}
		_, err := statPartitionMarker(filepath.Join(dirs[0], e.Name(), "partition"))
		switch {
		case err == nil:
			dirs = append(dirs, filepath.Join(dirs[0], e.Name()))
		case !errors.Is(err, os.ErrNotExist):
			// Not knowing whether this is a partition is not "unmounted".
			return nil, err
		}
	}
	numbers := map[string]bool{}
	for _, dir := range dirs {
		number, err := os.ReadFile(filepath.Join(dir, "dev"))
		if err != nil {
			return nil, err
		}
		numbers[strings.TrimSpace(string(number))] = true
		// A holder (a device mapper map, say) may be mounted under its own
		// number, so a held device is not proven unmounted by this one.
		holders, err := os.ReadDir(filepath.Join(dir, "holders"))
		if err != nil {
			return nil, err
		}
		if len(holders) > 0 {
			return nil, fmt.Errorf("%s is held by %s", filepath.Base(dir), holders[0].Name())
		}
	}
	var points []string
	for _, line := range strings.Split(mountinfo, "\n") {
		if f := strings.Fields(line); len(f) > 4 && numbers[f[2]] {
			points = append(points, unescapeMountinfo(f[4]))
		}
	}
	return points, nil
}
