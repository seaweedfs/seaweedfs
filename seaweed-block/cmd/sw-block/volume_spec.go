package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// volumeSpec is one blockvolume's settings, the one source of both forms
// they take: the flags sw-block mini passes to its blockvolume child
// (args), and the settings file volume start writes for the
// sw-blockvolume@<volume> unit (env), whose ExecStart passes each key to
// the same flag. A test renders env through the shipped unit and compares
// it with args, so the two cannot drift.
type volumeSpec struct {
	Master, ServerID, VolumeID, ReplicaID string
	DataAddr, CtrlAddr, StatusAddr        string
	DurableRoot                           string
	Blocks                                uint64
	BlockSize                             int // 0: blockvolume's default (walstore)
	Chunk                                 bool
	ChunkFiler, ChunkPath, LayoutID       string        // with Chunk
	ChunkTLS                              link.TLSFiles // with Chunk: SeaweedFS gRPC TLS; zero: plaintext
	NVMeListen, NQN                       string
	ISCSIListen, IQN                      string // optional (volume start)
}

// args are the blockvolume flags, in the order mini has always passed them.
func (v volumeSpec) args() []string {
	a := []string{"--master", v.Master, "--server-id", v.ServerID, "--volume-id", v.VolumeID, "--replica-id", v.ReplicaID,
		"--data-addr", v.DataAddr, "--ctrl-addr", v.CtrlAddr, "--status-addr", v.StatusAddr, "--durable-root", v.DurableRoot}
	blocks := strconv.FormatUint(v.Blocks, 10)
	if !v.Chunk {
		a = append(a, "--durable-impl", "walstore", "--durable-blocks", blocks)
	} else {
		a = append(a, "--durable-impl", "walstore-chunk", "--durable-blocks", blocks, "--durable-blocksize", strconv.Itoa(v.BlockSize),
			"--chunk-filer", v.ChunkFiler, "--chunk-path", v.ChunkPath, "--chunk-control-endpoint", "--workspace-lease", "--layout-id", v.LayoutID)
		if v.ChunkTLS.Enabled() {
			a = append(a, "--chunk-tls-cert", v.ChunkTLS.Cert, "--chunk-tls-key", v.ChunkTLS.Key, "--chunk-ca", v.ChunkTLS.CA)
		}
	}
	a = append(a, "--nvme-listen", v.NVMeListen, "--nvme-subsysnqn", v.NQN)
	if v.ISCSIListen != "" {
		a = append(a, "--iscsi-listen", v.ISCSIListen, "--iscsi-iqn", v.IQN)
	}
	return a
}

// blockvolumeEnvDefaults are deploy/config/blockvolume.env's values (a test
// keeps them equal): what the unit passes for a key the spec does not set.
var blockvolumeEnvDefaults = map[string]string{
	"SWB_MASTER_ADDR": "127.0.0.1:9180", "SWB_SERVER_ID": "s1", "SWB_VOLUME_ID": "v1", "SWB_REPLICA_ID": "r1",
	"SWB_DATA_ADDR": "127.0.0.1:9201", "SWB_CTRL_ADDR": "127.0.0.1:9202", "SWB_STATUS_ADDR": "127.0.0.1:9203",
	"SWB_HEARTBEAT_INTERVAL": "2s", "SWB_RECOVER_TIMEOUT": "30s",
	"SWB_DURABLE_ROOT": "/var/lib/sw-block-volume/volumes", "SWB_DURABLE_IMPL": "walstore",
	"SWB_DURABLE_BLOCKS": "65536", "SWB_DURABLE_BLOCKSIZE": "4096",
	"SWB_NVME_LISTEN": "127.0.0.1:4420", "SWB_NVME_SUBSYSNQN": "nqn.2026-05.io.seaweedfs:v1", "SWB_NVME_NS": "1",
	"SWB_NVME_MAX_H2C_DATA_LENGTH": "0", "SWB_UBLK_DEVICE": "-1", "SWB_UBLK_QUEUES": "0", "SWB_UBLK_QUEUE_DEPTH": "0",
	"SWB_ISCSI_LISTEN": "", "SWB_ISCSI_IQN": "", "SWB_ISCSI_PORTAL_ADDR": "", "SWB_ISCSI_LUN": "0", "SWB_ISCSI_DATAOUT_TIMEOUT": "0",
	"SWB_REPLICATION_ACK": "best-effort", "SWB_WAL_RETENTION_LSNS": "0", "SWB_RECOVERY_MODE": "legacy",
	"SWB_DEGRADED_PROBE_INTERVAL": "0", "SWB_DEGRADED_PROBE_COOLDOWN_BASE": "5s", "SWB_DEGRADED_PROBE_COOLDOWN_CAP": "60s",
	"SWB_CHUNK_FILER": "", "SWB_CHUNK_PATH": "/swblock/chunks", "SWB_CHUNK_COLLECTION": "", "SWB_CHUNK_REPLICATION": "",
	"SWB_CHUNK_CAPTURE_INTERVAL": "0", "SWB_CHUNK_SNAPSHOT_SCHEDULE": "daily:7", "SWB_CHUNK_UPLOAD_CONCURRENCY": "8",
	"SWB_CHUNK_CONTROL_ENDPOINT": "false", "SWB_WORKSPACE_LEASE": "false", "SWB_VOLUME_EXTRA_ARGS": "",
}

// env is the unit's settings file for v: every key of the shipped
// defaults, with the spec's values over them. The layout id and the
// SeaweedFS TLS files have no keys of their own: they go in
// SWB_VOLUME_EXTRA_ARGS (extraArgs).
func (v volumeSpec) env() map[string]string {
	e := make(map[string]string, len(blockvolumeEnvDefaults))
	for k, val := range blockvolumeEnvDefaults {
		e[k] = val
	}
	set := map[string]string{
		"SWB_MASTER_ADDR": v.Master, "SWB_SERVER_ID": v.ServerID, "SWB_VOLUME_ID": v.VolumeID, "SWB_REPLICA_ID": v.ReplicaID,
		"SWB_DATA_ADDR": v.DataAddr, "SWB_CTRL_ADDR": v.CtrlAddr, "SWB_STATUS_ADDR": v.StatusAddr,
		"SWB_DURABLE_ROOT": v.DurableRoot, "SWB_DURABLE_IMPL": "walstore", "SWB_DURABLE_BLOCKS": strconv.FormatUint(v.Blocks, 10),
		"SWB_NVME_LISTEN": v.NVMeListen, "SWB_NVME_SUBSYSNQN": v.NQN,
		"SWB_ISCSI_LISTEN": v.ISCSIListen, "SWB_ISCSI_IQN": v.IQN,
	}
	if v.Chunk {
		set["SWB_DURABLE_IMPL"] = "walstore-chunk"
		set["SWB_DURABLE_BLOCKSIZE"] = strconv.Itoa(v.BlockSize)
		set["SWB_CHUNK_FILER"], set["SWB_CHUNK_PATH"] = v.ChunkFiler, v.ChunkPath
		set["SWB_CHUNK_CONTROL_ENDPOINT"], set["SWB_WORKSPACE_LEASE"] = "true", "true"
		set["SWB_VOLUME_EXTRA_ARGS"] = v.extraArgs()
	}
	for k, val := range set {
		e[k] = val
	}
	return e
}

// extraArgs is a walstore-chunk volume's SWB_VOLUME_EXTRA_ARGS: its layout
// id and, with SeaweedFS TLS, the TLS files. The units pass these words after
// their own flags, so a volume without TLS keeps the settings an earlier
// release wrote, and the units stay those an earlier blockvolume runs with.
func (v volumeSpec) extraArgs() string {
	a := "--layout-id " + v.LayoutID
	if t := v.ChunkTLS; t.Enabled() {
		a += " --chunk-tls-cert " + t.Cert + " --chunk-tls-key " + t.Key + " --chunk-ca " + t.CA
	}
	return a
}

// settingsChunkTLS is the SeaweedFS TLS files a volume's settings name in
// SWB_VOLUME_EXTRA_ARGS (extraArgs, or a hand edit), read as blockvolume's
// stdlib flags read them: -name or --name, then =value or, unless the flag is
// a bool, the next word; parsing ends at "--" or the first word that is not a
// flag. Zero when they name none.
func settingsChunkTLS(e map[string]string) link.TLSFiles {
	var t link.TLSFiles
	files := map[string]*string{"chunk-tls-cert": &t.Cert, "chunk-tls-key": &t.Key, "chunk-ca": &t.CA}
	w := strings.Fields(e["SWB_VOLUME_EXTRA_ARGS"])
	for i := 0; i < len(w); i++ {
		name, ok := strings.CutPrefix(w[i], "-")
		if !ok || name == "" || name == "-" {
			break
		}
		name, val, eq := strings.Cut(strings.TrimPrefix(name, "-"), "=")
		if !eq && !blockvolumeBoolFlags[name] {
			if i+1 == len(w) {
				break
			}
			i++
			val = w[i]
		}
		if p := files[name]; p != nil {
			*p = val
		}
	}
	return t
}

var blockvolumeBoolFlags = map[string]bool{
	"allow-external-iscsi-bind": true, "allow-external-nvme-bind": true, "allow-external-status-bind": true,
	"attach-rights": true, "nvme-login": true, "restart-note": true, "iscsi-one-host": true,
	"chunk-control-endpoint": true, "chunk-detach-plain-supported": true, "chunk-detach-precopy": true,
	"chunk-maintenance-gc": true, "durable-wal-multiblock-records": true, "durable-wal-recovery-test-disable-flusher": true, "space-back": true,
	"runtime-rebuild-endpoint": true, "status-recovery": true, "t0-print-ready": true, "t1-readiness": true,
	"version": true, "workspace-lease": true,
}

// renderEnv is a settings file: KEY=VALUE lines in key order, each value
// quoted for systemd's EnvironmentFile when it is not plain.
func renderEnv(header string, e map[string]string) string {
	keys := make([]string, 0, len(e))
	for k := range e {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(header)
	for _, k := range keys {
		val := e[k]
		if strings.ContainsAny(val, " \t\"'\\$#") {
			val = strconv.Quote(val)
		}
		fmt.Fprintf(&b, "%s=%s\n", k, val)
	}
	return b.String()
}
