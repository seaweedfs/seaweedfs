package launcher

import (
	"bytes"
	"fmt"
	"net"
	"path"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"gopkg.in/yaml.v3"
)

const stateMountPath = "/var/lib/sw-block"

type K8sRenderConfig struct {
	Namespace                     string
	Image                         string
	PriorityClassName             string // of the generated pods; empty sets none
	MasterAddr                    string
	DurableRootBase               string
	DurableImpl                   string
	WALMultiBlockRecords          bool
	WALRecoveryTestDisableFlusher bool
	StateHostPathBase             string
	RecoveryMode                  string
	ReplicationAck                string
	OwnerReferenceToPVC           bool
	EnableStatus                  bool
	ExternalISCSI                 bool
	ExternalNVMe                  bool
	ExternalStatus                bool
	NVMeMaxH2CDataLength          uint32
	ISCSICHAP                     CHAPSecretRef
	// MasterTLSSecretPrefix, when set, gives every volume mutual TLS to
	// blockmaster: the Secret <prefix>-<server id> (keys tls.crt, tls.key,
	// ca.crt; the certificate's CN is the server id) is mounted read-only and
	// passed as --master-tls-cert/--master-tls-key/--master-ca.
	MasterTLSSecretPrefix string
}

type CHAPSecretRef struct {
	Name        string
	UsernameKey string
	SecretKey   string
}

type RenderedManifest struct {
	Name string
	YAML []byte
}

// DefaultNamespace is the launcher's namespace if none is given.
const DefaultNamespace = "kube-system"

func RenderBlockVolumeDeployments(plan lifecycle.BlockVolumeWorkloadPlan, cfg K8sRenderConfig) ([]RenderedManifest, error) {
	if cfg.Namespace == "" {
		cfg.Namespace = DefaultNamespace
	}
	if cfg.Image == "" {
		cfg.Image = "sw-block:local"
	}
	if cfg.DurableRootBase == "" {
		cfg.DurableRootBase = stateMountPath
	}
	if cfg.DurableImpl == "" {
		cfg.DurableImpl = "walstore"
	}
	// the removed experimental engines are refused typed, exactly as the provider and blockvolume refuse them
	if err := durable.RemovedEngineName(cfg.DurableImpl); err != nil {
		return nil, fmt.Errorf("launcher: %w", err)
	}
	switch cfg.DurableImpl {
	case "walstore":
	default:
		return nil, fmt.Errorf("launcher: durable impl %q invalid; want walstore", cfg.DurableImpl)
	}
	if cfg.StateHostPathBase != "" && path.Clean(cfg.DurableRootBase) != stateMountPath {
		return nil, fmt.Errorf("launcher: state hostPath requires durable root base %q, got %q", stateMountPath, cfg.DurableRootBase)
	}
	if cfg.RecoveryMode == "" {
		cfg.RecoveryMode = "dual-lane"
	}
	if cfg.ReplicationAck == "" {
		cfg.ReplicationAck = "best-effort"
	}
	switch cfg.ReplicationAck {
	case "best-effort", "sync-quorum", "sync-all":
	default:
		return nil, fmt.Errorf("launcher: replication ack %q invalid; want best-effort, sync-quorum, or sync-all", cfg.ReplicationAck)
	}
	if cfg.ExternalISCSI && cfg.ISCSICHAP.Name == "" {
		return nil, fmt.Errorf("launcher: external iSCSI requires CHAP secret")
	}
	if cfg.ExternalStatus && !cfg.ExternalISCSI && !cfg.ExternalNVMe {
		return nil, fmt.Errorf("launcher: external status requires an external block frontend mode")
	}
	if cfg.MasterAddr == "" {
		return nil, fmt.Errorf("launcher: master addr is required")
	}
	if cfg.MasterTLSSecretPrefix != "" && cfg.ExternalStatus {
		return nil, fmt.Errorf("launcher: external status cannot be combined with master TLS: an authenticated volume's status listener stays on loopback")
	}
	// Every generated Deployment lives in the launcher (release) namespace,
	// with the node TLS Secret it mounts: node private keys never go into an
	// application namespace, and a hostNetwork/hostPath pod is not placed
	// where application pod security applies. The PVC is named by
	// annotations; an ownerReference cannot cross namespaces, and the
	// launcher's reconcile deletes a Deployment whose volume is gone.
	namespace := cfg.Namespace
	annotations, err := pvcAnnotations(plan, cfg)
	if err != nil {
		return nil, err
	}
	out := make([]RenderedManifest, 0, len(plan.Replicas))
	for _, replica := range plan.Replicas {
		name := workloadName(plan.VolumeID, replica.ReplicaID)
		args, err := blockVolumeArgs(plan, replica, cfg)
		if err != nil {
			return nil, err
		}
		volumeMounts := []volumeMount{{Name: "state", MountPath: stateMountPath}, {Name: "locks", MountPath: durable.HostVolumeLockDir}}
		volumes := []volume{stateVolume(cfg), lockVolume()}
		if cfg.MasterTLSSecretPrefix != "" {
			secret, err := masterTLSSecretName(cfg.MasterTLSSecretPrefix, replica.ServerID)
			if err != nil {
				return nil, err
			}
			volumeMounts = append(volumeMounts, volumeMount{Name: "master-tls", MountPath: masterTLSMountPath, ReadOnly: true})
			volumes = append(volumes, volume{Name: "master-tls", Secret: &secretVolume{SecretName: secret}})
		}
		var securityContext *containerSecurityContext
		if plan.Protocol == "nvme" && plan.NVMeTransport == "rdma" {
			volumeMounts = append(volumeMounts,
				volumeMount{Name: "dev", MountPath: "/dev"},
				volumeMount{Name: "configfs", MountPath: "/sys/kernel/config"},
				volumeMount{Name: "modules-dir", MountPath: "/lib/modules", ReadOnly: true},
			)
			volumes = append(volumes,
				volume{Name: "dev", HostPath: &hostPath{Path: "/dev", Type: "Directory"}},
				volume{Name: "configfs", HostPath: &hostPath{Path: "/sys/kernel/config", Type: "Directory"}},
				volume{Name: "modules-dir", HostPath: &hostPath{Path: "/lib/modules", Type: "Directory"}},
			)
			securityContext = &containerSecurityContext{RunAsUser: int64Ptr(0), Privileged: boolPtr(true)}
		}
		deploy := blockVolumeDeployment{
			APIVersion: "apps/v1",
			Kind:       "Deployment",
			Metadata: metadata{
				Name:      name,
				Namespace: namespace,
				Labels: map[string]string{
					"app":                            "sw-blockvolume",
					"sw-block.seaweedfs.com/volume":  plan.VolumeID,
					"sw-block.seaweedfs.com/replica": replica.ReplicaID,
				},
				Annotations: annotations,
			},
			Spec: deploymentSpec{
				Replicas: intPtr(1),
				Strategy: deploymentStrategy{Type: "Recreate"},
				Selector: selector{MatchLabels: map[string]string{"app": name}},
				Template: podTemplate{
					Metadata: metadata{Labels: map[string]string{
						"app":                            name,
						"sw-block.seaweedfs.com/volume":  plan.VolumeID,
						"sw-block.seaweedfs.com/replica": replica.ReplicaID,
					}, Annotations: annotations},
					Spec: podSpec{
						HostNetwork:    true,
						DNSPolicy:      "ClusterFirstWithHostNet",
						NodeSelector:   map[string]string{"kubernetes.io/hostname": replicaKubernetesNodeName(replica)},
						InitContainers: blockVolumeInitContainers(plan, replica, cfg),
						Containers: []container{{
							Name:            volumeContainer,
							Image:           cfg.Image,
							Command:         []string{volumeProgram},
							Args:            args,
							Env:             blockVolumeEnv(cfg),
							VolumeMounts:    volumeMounts,
							SecurityContext: securityContext,
						}},
						Volumes:           volumes,
						Tolerations:       replicaTolerations(cfg.PriorityClassName),
						PriorityClassName: cfg.PriorityClassName,
					},
				},
			},
		}
		raw, err := yaml.Marshal(deploy)
		if err != nil {
			return nil, fmt.Errorf("launcher: marshal %s: %w", name, err)
		}
		raw = append([]byte("---\n"), raw...)
		out = append(out, RenderedManifest{Name: name, YAML: raw})
	}
	return out, nil
}

// replicaTolerations is for a pod that can run only on the node with its data.
// On a node that is short of disk, kubelet refuses a pod that is not critical
// to the system. If such a pod tolerated that taint, its ReplicaSet would make
// another one at once, many times a second, until the disk has space again.
func replicaTolerations(priorityClass string) []toleration {
	if priorityClass == "system-node-critical" || priorityClass == "system-cluster-critical" {
		return []toleration{{Operator: "Exists"}}
	}
	return []toleration{
		{Operator: "Exists", Effect: "NoExecute"},
		{Key: "node.kubernetes.io/memory-pressure", Operator: "Exists", Effect: "NoSchedule"},
	}
}

const masterTLSMountPath = "/etc/sw-block/master-tls"

// masterTLSSecretName is the Secret holding one server's node certificate.
// The server id is the certificate's CN, so it is used as given: an id that
// cannot be part of a Secret name is refused, never rewritten.
func masterTLSSecretName(prefix, serverID string) (string, error) {
	name := prefix + "-" + serverID
	if serverID == "" || len(name) > 253 || !dnsSubdomain(name) {
		return "", fmt.Errorf("launcher: master TLS Secret name %q for server id %q is not a valid Kubernetes name (lowercase letters, digits, '-' and '.')", name, serverID)
	}
	return name, nil
}

// dnsSubdomain reports whether s is a DNS subdomain: dot-separated labels,
// each 1 to 63 lowercase letters, digits and '-', starting and ending with a
// letter or digit (so "a..b" and "a.-b" are refused).
func dnsSubdomain(s string) bool {
	if s == "" {
		return false
	}
	for _, label := range strings.Split(s, ".") {
		if label == "" || len(label) > 63 {
			return false
		}
		for i, c := range label {
			alnum := c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
			if !alnum && (i == 0 || i == len(label)-1 || c != '-') {
				return false
			}
		}
	}
	return true
}

func stateVolume(cfg K8sRenderConfig) volume {
	if cfg.StateHostPathBase == "" {
		return volume{Name: "state", EmptyDir: &emptyDir{}}
	}
	return volume{Name: "state", HostPath: &hostPath{
		Path: path.Clean(cfg.StateHostPathBase),
		Type: "DirectoryOrCreate",
	}}
}

// The PVC a generated Deployment serves, as annotations on the Deployment.
const (
	AnnotationPVCNamespace = "sw-block.seaweedfs.com/pvc-namespace"
	AnnotationPVCName      = "sw-block.seaweedfs.com/pvc-name"
	AnnotationPVCUID       = "sw-block.seaweedfs.com/pvc-uid"
)

func pvcAnnotations(plan lifecycle.BlockVolumeWorkloadPlan, cfg K8sRenderConfig) (map[string]string, error) {
	if !cfg.OwnerReferenceToPVC {
		return nil, nil
	}
	if plan.PVCName == "" || plan.PVCNamespace == "" || plan.PVCUID == "" {
		return nil, fmt.Errorf("launcher: pvc owner reference requires pvc name, namespace, and uid")
	}
	return map[string]string{
		AnnotationPVCNamespace: plan.PVCNamespace,
		AnnotationPVCName:      plan.PVCName,
		AnnotationPVCUID:       plan.PVCUID,
	}, nil
}

func blockVolumeArgs(plan lifecycle.BlockVolumeWorkloadPlan, replica lifecycle.BlockVolumeReplicaWorkload, cfg K8sRenderConfig) ([]string, error) {
	rootArg := durableRoot(plan, replica, cfg)
	if plan.LayoutID != "" {
		if _, err := layout.ParseVolumeID(plan.LayoutID); err != nil {
			return nil, err
		}
		rootArg = path.Join(cfg.DurableRootBase, replica.ReplicaID)
	}
	args := []string{
		"--master=" + cfg.MasterAddr,
		"--server-id=" + replica.ServerID,
		"--volume-id=" + plan.VolumeID,
		"--replica-id=" + replica.ReplicaID,
		"--data-addr=" + replica.DataAddr,
		"--ctrl-addr=" + replica.CtrlAddr,
		"--durable-root=" + rootArg,
		"--durable-impl=" + cfg.DurableImpl,
		fmt.Sprintf("--durable-blocks=%d", plan.SizeBytes/4096),
		"--durable-blocksize=4096",
		"--recovery-mode=" + cfg.RecoveryMode,
		"--replication-ack=" + cfg.ReplicationAck,
	}
	if plan.LayoutID != "" {
		args = append(args, "--layout-id="+plan.LayoutID)
	}
	if cfg.WALMultiBlockRecords {
		args = append(args, "--durable-wal-multiblock-records")
	}
	if cfg.WALRecoveryTestDisableFlusher {
		args = append(args, "--durable-wal-recovery-test-disable-flusher")
	}
	if cfg.MasterTLSSecretPrefix != "" {
		args = append(args,
			"--master-tls-cert="+masterTLSMountPath+"/tls.crt",
			"--master-tls-key="+masterTLSMountPath+"/tls.key",
			"--master-ca="+masterTLSMountPath+"/ca.crt",
		)
	}
	if cfg.EnableStatus {
		port, err := blockVolumeStatusPort(plan, replica)
		if err != nil {
			return nil, err
		}
		statusHost := "127.0.0.1"
		if cfg.ExternalStatus {
			host, err := hostFromAddr(replica.DataAddr)
			if err != nil {
				return nil, fmt.Errorf("launcher: external status volume=%s replica=%s: %w", plan.VolumeID, replica.ReplicaID, err)
			}
			statusHost = host
		}
		args = append(args, fmt.Sprintf("--status-addr=%s:%d", statusHost, port))
		if cfg.ExternalStatus {
			args = append(args, "--allow-external-status-bind")
		}
	}
	switch plan.Protocol {
	case "nvme":
		nvmeTransport := plan.NVMeTransport
		if nvmeTransport == "" {
			nvmeTransport = "tcp"
		}
		if nvmeTransport != "tcp" && nvmeTransport != "rdma" {
			return nil, fmt.Errorf("launcher: NVMe transport %q invalid; want tcp or rdma", nvmeTransport)
		}
		if nvmeTransport == "rdma" && !cfg.ExternalNVMe {
			return nil, fmt.Errorf("launcher: NVMe/RDMA requires external NVMe node addressing")
		}
		nvmeListen := fmt.Sprintf("127.0.0.1:%d", replica.NVMeListenPort)
		if cfg.ExternalNVMe {
			host, err := hostFromAddr(replica.DataAddr)
			if err != nil {
				return nil, fmt.Errorf("launcher: external NVMe volume=%s replica=%s: %w", plan.VolumeID, replica.ReplicaID, err)
			}
			nvmeListen = fmt.Sprintf("%s:%d", host, replica.NVMeListenPort)
			args = append(args, "--allow-external-nvme-bind")
		}
		args = append(args,
			"--nvme-listen="+nvmeListen,
			"--nvme-transport="+nvmeTransport,
			"--nvme-subsysnqn="+replica.NVMeSubsystemNQN,
			fmt.Sprintf("--nvme-ns=%d", replica.NVMeNSID),
		)
		if cfg.NVMeMaxH2CDataLength != 0 && cfg.NVMeMaxH2CDataLength != 32768 && nvmeTransport == "rdma" {
			return nil, fmt.Errorf("launcher: NVMe MaxH2CDataLength is TCP-only")
		}
		if cfg.NVMeMaxH2CDataLength != 0 && nvmeTransport == "tcp" {
			args = append(args, fmt.Sprintf("--nvme-max-h2c-data-length=%d", cfg.NVMeMaxH2CDataLength))
		}
	default:
		iscsiListen := fmt.Sprintf("127.0.0.1:%d", replica.ISCSIListenPort)
		if cfg.ExternalISCSI {
			host, err := hostFromAddr(replica.DataAddr)
			if err != nil {
				return nil, fmt.Errorf("launcher: external iSCSI volume=%s replica=%s: %w", plan.VolumeID, replica.ReplicaID, err)
			}
			iscsiListen = fmt.Sprintf("%s:%d", host, replica.ISCSIListenPort)
			args = append(args, "--allow-external-iscsi-bind")
		}
		args = append(args,
			"--iscsi-listen="+iscsiListen,
			"--iscsi-iqn="+replica.ISCSIQualifiedName,
		)
	}
	return args, nil
}

func hostFromAddr(addr string) (string, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("node address %q is not host:port: %w", addr, err)
	}
	if host == "" {
		return "", fmt.Errorf("node address %q has empty host", addr)
	}
	if isLocalhostOrLoopbackHost(host) {
		return "", fmt.Errorf("node address %q is loopback; external node-loss endpoints require non-loopback node addresses", addr)
	}
	return host, nil
}

func isLocalhostOrLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func replicaKubernetesNodeName(replica lifecycle.BlockVolumeReplicaWorkload) string {
	if replica.KubernetesNodeName != "" {
		return replica.KubernetesNodeName
	}
	return replica.ServerID
}

func blockVolumeStatusPort(plan lifecycle.BlockVolumeWorkloadPlan, replica lifecycle.BlockVolumeReplicaWorkload) (int, error) {
	const offset = 20000
	base := replica.ISCSIListenPort
	if plan.Protocol == "nvme" && replica.NVMeListenPort > 0 {
		base = replica.NVMeListenPort
	}
	if base <= 0 {
		return 0, fmt.Errorf("launcher: status endpoint requires a positive frontend port for volume=%s replica=%s", plan.VolumeID, replica.ReplicaID)
	}
	port := base + offset
	if port > 65535 {
		return 0, fmt.Errorf("launcher: derived status port %d overflows TCP port range for volume=%s replica=%s frontend_port=%d", port, plan.VolumeID, replica.ReplicaID, base)
	}
	return port, nil
}

// blockVolumeUID is the image's user (the blockvolume container runs as it
// unless it needs privileges).
const blockVolumeUID = "65532:65532"

// lockVolume is the node's host volume lock directory: one directory per
// node, so a second process for a volume on that node is refused whichever
// pod runs it.
func lockVolume() volume {
	return volume{Name: "locks", HostPath: &hostPath{Path: durable.HostVolumeLockDir, Type: "DirectoryOrCreate"}}
}

func blockVolumeInitContainers(plan lifecycle.BlockVolumeWorkloadPlan, replica lifecycle.BlockVolumeReplicaWorkload, cfg K8sRenderConfig) []container {
	// The kubelet creates a missing lock directory as root; the image's user
	// must own it to create its lock files (as the tmpfiles.d entry does on a
	// systemd host).
	out := []container{{
		Name:    "lock-permissions",
		Image:   cfg.Image,
		Command: []string{"/usr/local/bin/sw-block"},
		Args:    []string{"prepare-dir", "--base", durable.HostVolumeLockDir, "--path", durable.HostVolumeLockDir, "--owner", blockVolumeUID, "--mode", "0700"},
		VolumeMounts: []volumeMount{{
			Name:      "locks",
			MountPath: durable.HostVolumeLockDir,
		}},
		SecurityContext: &containerSecurityContext{RunAsUser: int64Ptr(0)},
	}}
	if cfg.StateHostPathBase == "" {
		return out
	}
	root := durableRoot(plan, replica, cfg)
	return append(out, container{
		Name:    "state-permissions",
		Image:   cfg.Image,
		Command: []string{"/usr/local/bin/sw-block"},
		Args:    []string{"prepare-dir", "--base", stateMountPath, "--path", root, "--owner", blockVolumeUID},
		VolumeMounts: []volumeMount{{
			Name:      "state",
			MountPath: stateMountPath,
		}},
		SecurityContext: &containerSecurityContext{RunAsUser: int64Ptr(0)},
	})
}

func durableRoot(plan lifecycle.BlockVolumeWorkloadPlan, replica lifecycle.BlockVolumeReplicaWorkload, cfg K8sRenderConfig) string {
	if plan.LayoutID != "" {
		id, _ := layout.ParseVolumeID(plan.LayoutID) // blockVolumeArgs validates before rendering.
		return path.Join(cfg.DurableRootBase, replica.ReplicaID, layout.VolumeDir(plan.VolumeID, id))
	}
	return path.Join(cfg.DurableRootBase, plan.VolumeID, replica.ReplicaID)
}

func blockVolumeEnv(cfg K8sRenderConfig) []envVar {
	ref := cfg.ISCSICHAP
	if ref.Name == "" {
		return nil
	}
	if ref.UsernameKey == "" {
		ref.UsernameKey = "chapUsername"
	}
	if ref.SecretKey == "" {
		ref.SecretKey = "chapSecret"
	}
	return []envVar{
		{
			Name: "SW_BLOCK_ISCSI_CHAP_USERNAME",
			ValueFrom: &envVarSource{SecretKeyRef: secretKeySelector{
				Name: ref.Name,
				Key:  ref.UsernameKey,
			}},
		},
		{
			Name: "SW_BLOCK_ISCSI_CHAP_SECRET",
			ValueFrom: &envVarSource{SecretKeyRef: secretKeySelector{
				Name: ref.Name,
				Key:  ref.SecretKey,
			}},
		},
	}
}

func workloadName(volumeID, replicaID string) string {
	return "sw-blockvolume-" + dnsLabel(volumeID) + "-" + dnsLabel(replicaID)
}

func dnsLabel(s string) string {
	var b bytes.Buffer
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
			continue
		}
		b.WriteByte('-')
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "x"
	}
	return out
}

func intPtr(v int) *int { return &v }

func int64Ptr(v int64) *int64 { return &v }

func boolPtr(v bool) *bool { return &v }

type blockVolumeDeployment struct {
	APIVersion string         `yaml:"apiVersion"`
	Kind       string         `yaml:"kind"`
	Metadata   metadata       `yaml:"metadata"`
	Spec       deploymentSpec `yaml:"spec"`
}

type metadata struct {
	Name            string            `yaml:"name,omitempty"`
	Namespace       string            `yaml:"namespace,omitempty"`
	Labels          map[string]string `yaml:"labels,omitempty"`
	Annotations     map[string]string `yaml:"annotations,omitempty"`
	OwnerReferences []ownerReference  `yaml:"ownerReferences,omitempty"`
}

type ownerReference struct {
	APIVersion string `yaml:"apiVersion"`
	Kind       string `yaml:"kind"`
	Name       string `yaml:"name"`
	UID        string `yaml:"uid"`
	Controller *bool  `yaml:"controller,omitempty"`
}

type deploymentSpec struct {
	Replicas *int               `yaml:"replicas"`
	Strategy deploymentStrategy `yaml:"strategy"`
	Selector selector           `yaml:"selector"`
	Template podTemplate        `yaml:"template"`
}

type deploymentStrategy struct {
	Type string `yaml:"type"`
}

type selector struct {
	MatchLabels map[string]string `yaml:"matchLabels"`
}

type podTemplate struct {
	Metadata metadata `yaml:"metadata"`
	Spec     podSpec  `yaml:"spec"`
}

type podSpec struct {
	HostNetwork    bool              `yaml:"hostNetwork"`
	DNSPolicy      string            `yaml:"dnsPolicy"`
	NodeSelector   map[string]string `yaml:"nodeSelector,omitempty"`
	InitContainers []container       `yaml:"initContainers,omitempty"`
	Containers     []container       `yaml:"containers"`
	Volumes        []volume          `yaml:"volumes,omitempty"`

	Tolerations       []toleration `yaml:"tolerations"`
	PriorityClassName string       `yaml:"priorityClassName,omitempty"`
}

type toleration struct {
	Key      string `yaml:"key,omitempty"`
	Operator string `yaml:"operator"`
	Effect   string `yaml:"effect,omitempty"`
}

type container struct {
	Name            string                    `yaml:"name"`
	Image           string                    `yaml:"image"`
	Command         []string                  `yaml:"command,omitempty"`
	Args            []string                  `yaml:"args"`
	Env             []envVar                  `yaml:"env,omitempty"`
	VolumeMounts    []volumeMount             `yaml:"volumeMounts,omitempty"`
	SecurityContext *containerSecurityContext `yaml:"securityContext,omitempty"`
}

type containerSecurityContext struct {
	RunAsUser  *int64 `yaml:"runAsUser,omitempty"`
	Privileged *bool  `yaml:"privileged,omitempty"`
}

type envVar struct {
	Name      string        `yaml:"name"`
	ValueFrom *envVarSource `yaml:"valueFrom,omitempty"`
}

type envVarSource struct {
	SecretKeyRef secretKeySelector `yaml:"secretKeyRef"`
}

type secretKeySelector struct {
	Name string `yaml:"name"`
	Key  string `yaml:"key"`
}

type volumeMount struct {
	Name      string `yaml:"name"`
	MountPath string `yaml:"mountPath"`
	ReadOnly  bool   `yaml:"readOnly,omitempty"`
}

type volume struct {
	Name     string        `yaml:"name"`
	EmptyDir *emptyDir     `yaml:"emptyDir,omitempty"`
	HostPath *hostPath     `yaml:"hostPath,omitempty"`
	Secret   *secretVolume `yaml:"secret,omitempty"`
}

type secretVolume struct {
	SecretName string `yaml:"secretName"`
}

type emptyDir struct{}

type hostPath struct {
	Path string `yaml:"path"`
	Type string `yaml:"type,omitempty"`
}
