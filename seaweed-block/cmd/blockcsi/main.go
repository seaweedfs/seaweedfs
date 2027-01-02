// Command blockcsi is the CSI daemon. Current scope is static: it
// consumes already-published frontend target facts from blockmaster
// and mounts them through the node path; it does not create volumes
// or mint authority.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	blockcsi "github.com/seaweedfs/seaweed-block/core/csi"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"github.com/seaweedfs/seaweed-block/internal/buildinfo"
	"google.golang.org/grpc"
)

type flags struct {
	endpoint                     string
	masterAddr                   string
	nodeID                       string
	iqnPrefix                    string
	nqnPrefix                    string
	stateDir                     string
	pvcUIDLookup                 bool
	swBlockVolumeCRNamespace     string
	stage2Multipath              bool
	nvmeReconnectOwner           bool
	nvmeReconnectInterval        time.Duration
	rejectLoopbackPublishTargets bool
	deleteDeadFilesystemPods     bool
	version                      bool
	printReadyLine               bool
	masterTLS                    link.TLSFiles // mutual TLS to blockmaster (all three or none)
}

func parseFlags(args []string) (flags, error) {
	var f flags
	fs := flag.NewFlagSet("blockcsi", flag.ContinueOnError)
	fs.StringVar(&f.endpoint, "endpoint", "unix:///var/lib/kubelet/plugins/block.csi.seaweedfs.com/csi.sock", "CSI endpoint, e.g. unix:///path/csi.sock or tcp://127.0.0.1:0")
	fs.StringVar(&f.masterAddr, "master", "", "blockmaster gRPC address for read-only publish-target lookup")
	fs.StringVar(&f.masterTLS.Cert, "master-tls-cert", "", "certificate presented to blockmaster (mutual TLS; with --master-tls-key and --master-ca)")
	fs.StringVar(&f.masterTLS.Key, "master-tls-key", "", "key of --master-tls-cert")
	fs.StringVar(&f.masterTLS.CA, "master-ca", "", "CA that blockmaster's certificate must verify against")
	fs.StringVar(&f.nodeID, "node-id", "", "CSI node ID; defaults to hostname")
	fs.StringVar(&f.iqnPrefix, "iqn-prefix", "iqn.2026-05.io.seaweedfs", "fallback IQN prefix for unstage after plugin restart")
	fs.StringVar(&f.nqnPrefix, "nqn-prefix", "nqn.2026-05.io.seaweedfs", "fallback NQN prefix for unstage of a volume the node has no record of; must match the master's")
	fs.StringVar(&f.stateDir, "state-dir", "/var/lib/sw-block-csi", "node-private directory (created 0700; its parent must exist) holding the node's records of staged volumes; must persist across plugin restarts")
	fs.BoolVar(&f.pvcUIDLookup, "kubernetes-pvc-uid-lookup", false, "opt-in: resolve PVC UID through the in-cluster Kubernetes API before CreateVolume is sent to blockmaster")
	fs.StringVar(&f.swBlockVolumeCRNamespace, "swblockvolume-cr-namespace", "", "opt-in: create or update SwBlockVolume CR identity objects in this namespace after successful CreateVolume")
	fs.BoolVar(&f.stage2Multipath, "stage2-multipath", false, "opt-in: consume multiple iSCSI frontend targets as one host multipath device; refused for volumes with replicationFactor other than 1 (unplanned failover may lose completed unflushed writes silently)")
	fs.BoolVar(&f.nvmeReconnectOwner, "nvme-reconnect-owner", false, "opt-in: CSI node periodically reconnects missing mounted NVMe paths from refreshed publish evidence; skips volumes with replicationFactor other than 1 (unplanned failover may lose completed unflushed writes silently)")
	fs.DurationVar(&f.nvmeReconnectInterval, "nvme-reconnect-interval", 5*time.Second, "interval for --nvme-reconnect-owner")
	fs.BoolVar(&f.rejectLoopbackPublishTargets, "reject-loopback-publish-targets", false, "opt-in: reject loopback publish targets for node-loss recovery gates")
	fs.BoolVar(&f.deleteDeadFilesystemPods, "delete-dead-filesystem-pods", false, "opt-in: delete a pod on this node whose filesystem stopped for an error of its disk, when a controller makes a new one; --node-id must be the Kubernetes node name")
	fs.BoolVar(&f.version, "version", false, "print build provenance and exit")
	fs.BoolVar(&f.printReadyLine, "t0-print-ready", false, "internal test-only: emit one structured JSON ready line after listener bind")
	fs.SetOutput(os.Stderr)
	if err := fs.Parse(args); err != nil {
		return flags{}, err
	}
	if f.version {
		return f, nil
	}
	if f.endpoint == "" {
		return flags{}, fmt.Errorf("--endpoint is required")
	}
	if f.stateDir == "" {
		return flags{}, fmt.Errorf("--state-dir must name a directory: the node keeps its records of staged volumes there")
	}
	if f.masterAddr == "" && (f.stage2Multipath || f.nvmeReconnectOwner || f.rejectLoopbackPublishTargets || f.pvcUIDLookup || f.swBlockVolumeCRNamespace != "") {
		return flags{}, fmt.Errorf("--stage2-multipath, --nvme-reconnect-owner, --reject-loopback-publish-targets, --kubernetes-pvc-uid-lookup, and --swblockvolume-cr-namespace require --master")
	}
	if f.masterTLS.Enabled() && f.masterAddr == "" {
		return flags{}, fmt.Errorf("--master-tls-cert, --master-tls-key and --master-ca require --master")
	}
	if err := f.masterTLS.Check(); err != nil {
		return flags{}, err
	}
	if f.nodeID == "" {
		host, err := os.Hostname()
		if err != nil || host == "" {
			return flags{}, fmt.Errorf("--node-id is required when hostname is unavailable")
		}
		f.nodeID = host
	}
	return f, nil
}

func main() {
	f, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "blockcsi:", err)
		os.Exit(2)
	}
	if f.version {
		fmt.Println(buildinfo.Version("blockcsi"))
		return
	}
	os.Exit(run(f))
}

type readyLine struct {
	Component string `json:"component"`
	Phase     string `json:"phase"`
	Endpoint  string `json:"endpoint"`
	Network   string `json:"network"`
	Addr      string `json:"addr"`
}

func run(f flags) int {
	network, addr, err := blockcsi.ParseEndpoint(f.endpoint)
	if err != nil {
		fmt.Fprintln(os.Stderr, "blockcsi:", err)
		return 2
	}
	cleanup, err := prepareEndpoint(network, addr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "blockcsi:", err)
		return 1
	}
	defer cleanup()

	ln, err := net.Listen(network, addr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "blockcsi: listen:", err)
		return 1
	}
	defer ln.Close()

	var (
		masterConn  *grpc.ClientConn
		lookup      blockcsi.PublishTargetLookup
		reporter    blockcsi.EventReporter
		provisioner blockcsi.VolumeProvisioner
		resolver    blockcsi.KubernetesMetadataResolver
		registrar   blockcsi.VolumeObjectRegistrar
	)
	if f.masterAddr != "" {
		var tls grpc.DialOption
		if f.masterTLS.Enabled() {
			if tls, err = link.ClientCredentials(f.masterTLS, ""); err != nil {
				fmt.Fprintln(os.Stderr, "blockcsi: master TLS:", err)
				return 1
			}
		}
		masterConn, err = link.DialMaster(f.masterAddr, tls, link.MasterReconnect()...)
		if err != nil {
			fmt.Fprintln(os.Stderr, "blockcsi: master dial:", err)
			return 1
		}
		defer masterConn.Close()
		evidence := control.NewEvidenceServiceClient(masterConn)
		var opts []blockcsi.ControlStatusLookupOption
		if f.stage2Multipath {
			opts = append(opts, blockcsi.WithMultipathPublishTargets())
		}
		if f.rejectLoopbackPublishTargets {
			opts = append(opts, blockcsi.WithLoopbackPublishTargetsRejected())
		}
		lookup = blockcsi.NewControlStatusLookupWithOptions(evidence, opts...)
		reporter = blockcsi.NewControlEventReporter(control.NewObservationServiceClient(masterConn))
		provisioner = blockcsi.NewControlLifecycleProvisioner(control.NewLifecycleServiceClient(masterConn))
	}
	if f.pvcUIDLookup && provisioner != nil {
		resolver, err = blockcsi.NewInClusterPVCMetadataResolver()
		if err != nil {
			fmt.Fprintln(os.Stderr, "blockcsi: pvc uid lookup:", err)
			return 1
		}
	}
	if f.swBlockVolumeCRNamespace != "" && provisioner != nil {
		registrar, err = blockcsi.NewInClusterSwBlockVolumeRegistrar(f.swBlockVolumeCRNamespace)
		if err != nil {
			fmt.Fprintln(os.Stderr, "blockcsi: swblockvolume registrar:", err)
			return 1
		}
	}

	nodeSrv := blockcsi.NewDefaultNodeServerWithState(f.nodeID, f.iqnPrefix, f.nqnPrefix, f.stateDir, lookup, reporter)
	if err := nodeSrv.StateError(); err != nil {
		// Node operations refuse until the directory is usable.
		fmt.Fprintln(os.Stderr, "blockcsi: node state directory:", err)
	}
	if f.nvmeReconnectOwner {
		reconnectCtx, cancelReconnect := context.WithCancel(context.Background())
		defer cancelReconnect()
		nodeSrv.StartMountedNVMeReconnectOwner(reconnectCtx, f.nvmeReconnectInterval)
	}
	if f.deleteDeadFilesystemPods {
		pods, err := blockcsi.NewInClusterNodePods(f.nodeID)
		if err != nil {
			fmt.Fprintln(os.Stderr, "blockcsi: delete dead filesystem pods:", err)
			return 1
		}
		podsCtx, cancelPods := context.WithCancel(context.Background())
		defer cancelPods()
		go (&blockcsi.DeadFilesystemPods{Pods: pods, Logger: log.Default()}).Run(podsCtx)
	}

	srv := link.NewServer(link.ServerConfig{})
	csipb.RegisterIdentityServer(srv, blockcsi.NewIdentityServer())
	csipb.RegisterControllerServer(srv, blockcsi.NewControllerServerWithProvisionerMetadataAndRegistrar(lookup, provisioner, resolver, registrar))
	csipb.RegisterNodeServer(srv, nodeSrv)

	if f.printReadyLine {
		_ = json.NewEncoder(os.Stdout).Encode(readyLine{
			Component: "blockcsi",
			Phase:     "listening",
			Endpoint:  f.endpoint,
			Network:   network,
			Addr:      ln.Addr().String(),
		})
	}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	select {
	case err := <-errCh:
		if err != nil && err != grpc.ErrServerStopped {
			fmt.Fprintln(os.Stderr, "blockcsi: serve:", err)
			return 1
		}
	case <-sig:
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		done := make(chan struct{})
		go func() {
			srv.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-ctx.Done():
			srv.Stop()
		}
	}
	return 0
}

func prepareEndpoint(network, addr string) (func(), error) {
	if network != "unix" {
		return func() {}, nil
	}
	if err := os.MkdirAll(filepath.Dir(addr), 0o755); err != nil {
		return nil, fmt.Errorf("create socket dir: %w", err)
	}
	if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("remove stale socket: %w", err)
	}
	return func() { _ = os.Remove(addr) }, nil
}
