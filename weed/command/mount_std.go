//go:build linux || darwin || freebsd

package command

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"

	"github.com/seaweedfs/seaweedfs/weed/util/version"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mount"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/mount/unmount"

	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/grace"
)

func RunMount(option *MountOptions, umask os.FileMode) bool {
	if err := configureMountMemory(option); err != nil {
		fmt.Println(err)
		return false
	}
	cacheMinFree, parseErr := parseCacheMinFreeSpace(option)
	if parseErr != nil {
		fmt.Println(parseErr)
		return false
	}

	// basic checks
	chunkSizeLimitMB := *mountOptions.chunkSizeLimitMB
	if chunkSizeLimitMB <= 0 {
		fmt.Printf("Please specify a reasonable buffer size.\n")
		return false
	}
	if err := checkIdmap(runtime.GOOS, *option.idmap, *option.defaultPermissions); err != nil {
		fmt.Println(err)
		return false
	}
	if err := checkFilerTokenFile(option); err != nil {
		fmt.Println(err)
		return false
	}

	sseWrite := option.sseS3Write != nil && *option.sseS3Write
	if err := checkSSES3Write(runtime.GOOS, option); err != nil {
		fmt.Println(err)
		return false
	}

	filerAddresses, grpcDialOption, cipher, bucketRootPath, ok := connectToFiler(option)
	if !ok {
		return true
	}

	filerMountRootPath := *option.filerMountRootPath
	var sseReader *mount.SSES3Reader
	if *option.sseS3Read {
		bucketPath, ok := bucketPathForMountRoot(filerMountRootPath, bucketRootPath)
		if !ok || !*option.readOnly || *option.allowOthers {
			glog.Errorf("-sseS3Read requires a bucket-root mount, -readOnly and -allowOthers=false")
			return false
		}
		if resolveMountRoot(filerMountRootPath) != bucketPath {
			glog.Errorf("-sseS3Read requires -filer.path=%s", bucketPath)
			return false
		}
		for _, opt := range option.extraOptions {
			for _, token := range strings.Split(opt, ",") {
				switch token {
				case "allow_other", "allow_root", "rw":
					glog.Errorf("-sseS3Read is incompatible with mount option %q", token)
					return false
				}
			}
		}
		var err error
		sseReader, err = mount.NewSSES3Reader(context.Background(), bucketPath, *option.sseS3ReadEndpoint)
		if err != nil {
			glog.Errorf("configure SSE-S3 reads: %v", err)
			return false
		}
	} else if sseWrite {
		var err error
		sseReader, err = mount.NewSSES3ReaderForMount(context.Background(), bucketRootPath, resolveMountRoot(filerMountRootPath), *option.sseS3WriteEndpoint)
		if err != nil {
			glog.Errorf("configure SSE-S3 writes: %v", err)
			return false
		}
	}

	// clean up mount point
	dir := util.ResolvePath(*option.dir)
	if dir == "" {
		fmt.Printf("Please specify the mount directory via \"-dir\"")
		return false
	}

	if *option.localSocket == "" {
		mountDirHash := util.HashToInt32([]byte(dir))
		if mountDirHash < 0 {
			mountDirHash = -mountDirHash
		}
		*option.localSocket = fmt.Sprintf("/tmp/seaweedfs-mount-%d.sock", mountDirHash)
	}

	// A mount on a directory that is mounted already, whose weed mount answers
	// on the handover socket, takes that mount over instead of replacing it:
	// open files, locks and working directories inside it carry on. When no
	// process answers (none, a crashed one, an older weed), the mount proceeds
	// as it always did.
	skipAutofs := option.hasAutofs != nil && *option.hasAutofs
	handoverSocket := ""
	if !sseWrite && handoverSupported(option) {
		handoverSocket = handoverSocketPath(*option.localSocket)
	}
	// The mount table and the hello name the directory by its absolute path;
	// the local socket keeps the name it always had.
	handoverDir := dir
	if abs, err := filepath.Abs(dir); err == nil {
		handoverDir = abs
	}
	takeover := handoverSocket != "" && liveMount(handoverDir, skipAutofs) && mount.HandoverAnswers(handoverSocket)
	if takeover {
		glog.V(0).Infof("%s is mounted and its weed mount answers on %s: taking the mount over", dir, handoverSocket)
	}

	// A takeover works on the live mount: it never unmounts, whatever happens.
	if !takeover {
		if err := unmount.Unmount(dir); err != nil {
			glog.V(1).Infof("pre-mount cleanup unmount %s: %v", dir, err)
		}
	}

	// Once this process has told its successor to go, what it leaves behind is
	// the successor's: the sockets it re-binds, and the mount itself.
	var handoverSvc atomic.Pointer[mount.HandoverService]
	handedOver := func() bool {
		svc := handoverSvc.Load()
		return svc != nil && svc.Committed()
	}
	unlessHandedOver := func(f func()) func() {
		return func() {
			if !handedOver() {
				f()
			}
		}
	}

	// start on local unix socket. In a takeover the running process still owns
	// it and the handover socket: they are bound after it said go.
	var montSocketListener net.Listener
	var removeLocalSocket func()
	if !takeover {
		listener, cleanup, err := listenMountSocket(*option.localSocket, handoverSocket != "")
		if err != nil {
			glog.Fatalf("local socket: %v", err)
		}
		montSocketListener = listener
		removeLocalSocket = cleanup
	}
	removeMountSocket := unlessHandedOver(func() {
		if removeLocalSocket != nil {
			removeLocalSocket()
		}
	})
	defer removeMountSocket()
	grace.OnInterrupt(removeMountSocket)
	var handoverListener *net.UnixListener
	if handoverSocket != "" && !takeover {
		if listener, err := mount.ListenHandover(handoverSocket, false); err != nil {
			glog.Warningf("handover socket: %v; a new weed mount on %s will replace this mount instead of taking it over", err, dir)
		} else {
			handoverListener = listener
			removeHandoverSocket := unlessHandedOver(mountSocketCleanup(handoverSocket))
			defer removeHandoverSocket()
			grace.OnInterrupt(removeHandoverSocket)
		}
	}

	// detect mount folder mode
	if *option.dirAutoCreate {
		if err := os.MkdirAll(dir, os.FileMode(0777)&^umask); err != nil {
			removeMountSocket()
			glog.Fatalf("failed to create directory %s:%v", dir, err)
		}
	}
	fileInfo, err := os.Stat(dir)

	// collect uid, gid
	uid, gid := uint32(0), uint32(0)
	mountMode := os.ModeDir | 0777
	if err == nil {
		mountMode = os.ModeDir | os.FileMode(0777)&^umask
		uid, gid = util.GetFileUidGid(fileInfo)
		fmt.Printf("mount point owner uid=%d gid=%d mode=%s\n", uid, gid, mountMode)
	} else {
		fmt.Printf("can not stat %s\n", dir)
		return false
	}

	// detect uid, gid
	if uid == 0 {
		if u, err := user.Current(); err == nil {
			if parsedId, pe := strconv.ParseUint(u.Uid, 10, 32); pe == nil {
				uid = uint32(parsedId)
			}
			if parsedId, pe := strconv.ParseUint(u.Gid, 10, 32); pe == nil {
				gid = uint32(parsedId)
			}
			fmt.Printf("current uid=%d gid=%d\n", uid, gid)
		}
	}

	// mapping uid, gid
	uidGidMapper, err := meta_cache.NewUidGidMapper(*option.uidMap, *option.gidMap)
	if err != nil {
		fmt.Printf("failed to parse %s %s: %v\n", *option.uidMap, *option.gidMap, err)
		return false
	}

	// Ensure target mount point availability
	if isValid := takeover || checkMountPointAvailable(dir, skipAutofs); !isValid {
		removeMountSocket()
		glog.Fatalf("Target mount point is not available: %s, please check!", dir)
		return true
	}

	serverFriendlyName := strings.ReplaceAll(*option.filer, ",", "+")

	// When autofs/systemd-mount is used, FsName must be "fuse" so util-linux/mount can recognize
	// it as a pseudo filesystem. Otherwise, preserve the descriptive name for mount/df output.
	fsName := serverFriendlyName + ":" + filerMountRootPath
	if *option.volumeName != "" {
		fsName = *option.volumeName
	}
	if skipAutofs {
		fsName = "fuse"
	}

	maxBackground := 128
	if option.fuseMaxBackground != nil && *option.fuseMaxBackground > 0 {
		maxBackground = *option.fuseMaxBackground
	}
	congestionThreshold := 0
	if option.fuseCongestionThreshold != nil && *option.fuseCongestionThreshold > 0 {
		congestionThreshold = *option.fuseCongestionThreshold
	}

	// mount fuse
	fuseMountOptions := &fuse.MountOptions{
		AllowOther:               *option.allowOthers,
		MaxBackground:            maxBackground,
		CongestionThreshold:      congestionThreshold,
		MaxWrite:                 1024 * 1024 * 2,
		MaxReadAhead:             1024 * 1024 * 2,
		IgnoreSecurityLabels:     false,
		RememberInodes:           false,
		FsName:                   fsName,
		Name:                     "seaweedfs",
		SingleThreaded:           false,
		DisableXAttrs:            *option.disableXAttr,
		Debug:                    *option.debugFuse,
		EnableLocks:              true,
		ExplicitDataCacheControl: false,
		DirectMount:              true,
		DirectMountFlags:         0,
		IDMappedMount:            *option.idmap,
		//SyncRead:                 false, // set to false to enable the FUSE_CAP_ASYNC_READ capability
		EnableAcl: true,
		// A mount that may be handed over reads its device in a way the
		// server can be stopped in.
		Stoppable: handoverSocket != "",
	}
	if *option.defaultPermissions {
		fuseMountOptions.Options = append(fuseMountOptions.Options, "default_permissions")
	}
	if *option.nonempty {
		fuseMountOptions.Options = append(fuseMountOptions.Options, "nonempty")
	}
	if *option.readOnly {
		if runtime.GOOS == "darwin" {
			fuseMountOptions.Options = append(fuseMountOptions.Options, "rdonly")
		} else {
			fuseMountOptions.Options = append(fuseMountOptions.Options, "ro")
		}
	}
	if runtime.GOOS == "darwin" {
		// https://github-wiki-see.page/m/macfuse/macfuse/wiki/Mount-Options
		ioSizeMB := 1
		for ioSizeMB*2 <= *option.chunkSizeLimitMB && ioSizeMB*2 <= 32 {
			ioSizeMB *= 2
		}
		fuseMountOptions.Options = append(fuseMountOptions.Options, "daemon_timeout=600")
		if runtime.GOARCH == "amd64" {
			fuseMountOptions.Options = append(fuseMountOptions.Options, "noapplexattr")
		}
		if option.novncache != nil && *option.novncache {
			fuseMountOptions.Options = append(fuseMountOptions.Options, "novncache")
		}
		fuseMountOptions.Options = append(fuseMountOptions.Options, "slow_statfs")
		fuseMountOptions.Options = append(fuseMountOptions.Options, "volname="+volumeName(*option.filer, filerMountRootPath, dir, *option.volumeName))
		fuseMountOptions.Options = append(fuseMountOptions.Options, fmt.Sprintf("iosize=%d", ioSizeMB*1024*1024))
	}
	// Last, so an option given on the command line wins over the default
	// this mount picked for it.
	fuseMountOptions.Options = append(fuseMountOptions.Options, option.extraOptions...)

	if option.writebackCache != nil {
		fuseMountOptions.EnableWriteback = *option.writebackCache
	}
	if option.asyncDio != nil {
		fuseMountOptions.EnableAsyncDio = *option.asyncDio
	}
	if option.nfsExport != nil {
		fuseMountOptions.EnableExportSupport = *option.nfsExport
	}
	if option.cacheSymlink != nil && *option.cacheSymlink {
		fuseMountOptions.EnableSymlinkCaching = true
	}

	mountRoot := resolveMountRoot(filerMountRootPath)
	cacheDirForRead, cacheDirForWrite := resolveCacheDirs(option)

	seaweedFileSystem := buildSeaweedFileSystem(option, fileSystemParams{
		sseS3Reader:      sseReader,
		sseS3CSIWrite:    sseWrite,
		sseS3Incremental: option.sseS3Incremental != nil && *option.sseS3Incremental,
		eagerFilerCreate: sseWrite,
		dir:              dir,
		mountRoot:        mountRoot,
		bucketRootPath:   bucketRootPath,
		filerAddresses:   filerAddresses,
		grpcDialOption:   grpcDialOption,
		cipher:           cipher,
		uidGidMapper:     uidGidMapper,
		uid:              uid,
		gid:              gid,
		mountMode:        mountMode,
		mountCtime:       fileInfo.ModTime(),
		umask:            umask,
		chunkSizeLimitMB: chunkSizeLimitMB,
		cacheDirForRead:  cacheDirForRead,
		cacheDirForWrite: cacheDirForWrite,
		cacheMinFree:     cacheMinFree,
		takeover:         takeover,
		kernelMountFlags: kernelMountFlags(fuseMountOptions.Options),
	})

	// A takeover finds the mount root there: the running mount serves it, and
	// refuses a successor of another root before anything is created.
	if !takeover && !createMountRoot(seaweedFileSystem, mountRoot, bucketRootPath, filerAddresses) {
		return false
	}

	var server *fuse.Server
	if takeover {
		server = takeOverMount(seaweedFileSystem, dir, handoverDir, handoverSocket, fuseMountOptions)
		// This process serves the mount now, and the old one is gone. A
		// socket that cannot be bound costs what is reached through it
		// (quota updates, the next handover); exiting would cost the mount.
		if listener, cleanup, err := listenMountSocket(*option.localSocket, true); err != nil {
			glog.Errorf("take over %s: local socket, mount.configure will not reach this mount: %v", dir, err)
		} else {
			montSocketListener = listener
			removeLocalSocket = cleanup
		}
		if ln, err := mount.ListenHandover(handoverSocket, true); err != nil {
			glog.Errorf("take over %s: handover socket, this mount cannot be handed over again: %v", dir, err)
		} else {
			handoverListener = ln
			removeHandoverSocket := unlessHandedOver(mountSocketCleanup(handoverSocket))
			defer removeHandoverSocket()
			grace.OnInterrupt(removeHandoverSocket)
		}
	} else {
		server, err = fuse.NewServer(seaweedFileSystem, dir, fuseMountOptions)
		if err != nil {
			// A failed mount is an environment problem (no /dev/fuse, fusermount not
			// setuid, stale mount point); the goroutine dump Fatalf adds buries it.
			removeMountSocket()
			glog.Exitf("Mount fail: %v", err)
		}
	}
	if *option.idmap && server.KernelSettings().Flags64()&fuse.CAP_ALLOW_IDMAP == 0 {
		glog.Warningf("-idmap: this kernel does not support ID-mapped FUSE mounts (Linux 6.12 or later), so ID-mapped bind mounts of %s will fail", dir)
	}
	grace.OnInterrupt(unlessHandedOver(func() {
		if err := unmount.Unmount(dir); err != nil {
			glog.Errorf("failed to unmount %s: %v", dir, err)
		}
	}))

	if mountOptions.fuseCommandPid != 0 {
		// send a signal to the parent process to notify that the mount is ready
		err = syscall.Kill(mountOptions.fuseCommandPid, syscall.SIGTERM)
		if err != nil {
			fmt.Printf("failed to notify parent process: %v\n", err)
			return false
		}
	}

	if montSocketListener != nil {
		serveMountGrpc(seaweedFileSystem, montSocketListener)
	}

	err = seaweedFileSystem.StartBackgroundTasks()
	if err != nil {
		fmt.Printf("failed to start background tasks: %v\n", err)
		return false
	}

	glog.V(0).Infof("mounted %s%s to %v", *option.filer, mountRoot, dir)
	glog.V(0).Infof("This is SeaweedFS version %s %s %s", version.Version(), runtime.GOOS, runtime.GOARCH)

	if handoverListener != nil {
		service := seaweedFileSystem.NewHandoverService(server, handoverListener, mount.HandoverOptions{
			MountDir: handoverDir,
		})
		handoverSvc.Store(service)
		go service.Serve()
		glog.V(0).Infof("handover: listening on %s", handoverSocket)
	}

	server.Serve()

	// Wait for any pending background flushes (writebackCache async mode)
	// before clearing caches, to prevent data loss during clean unmount.
	seaweedFileSystem.WaitForAsyncFlush()

	seaweedFileSystem.ClearCacheDir()

	return true
}

// checkIdmap refuses -idmap on an OS other than Linux and with
// -defaultPermissions=false. The kernel accepts FUSE_ALLOW_IDMAP only with
// default_permissions, and go-fuse then adds that option on its own, so the
// kernel would ignore -defaultPermissions=false.
func checkIdmap(goos string, idmap, defaultPermissions bool) error {
	switch {
	case !idmap:
		return nil
	case goos != "linux":
		return fmt.Errorf("-idmap is only supported on Linux")
	case !defaultPermissions:
		return fmt.Errorf("-idmap requires -defaultPermissions")
	}
	return nil
}

func checkSSES3Write(goos string, option *MountOptions) error {
	if option.sseS3Write == nil || !*option.sseS3Write {
		if option.sseS3Incremental != nil && *option.sseS3Incremental {
			return fmt.Errorf("-sseS3Write.incremental requires -sseS3Write")
		}
		return nil
	}
	switch {
	case goos != "linux":
		return fmt.Errorf("-sseS3Write is only supported on Linux")
	case *option.sseS3Read:
		return fmt.Errorf("-sseS3Write cannot be used with -sseS3Read")
	case *option.readOnly:
		return fmt.Errorf("-sseS3Write cannot be used with -readOnly")
	case !*option.defaultPermissions:
		return fmt.Errorf("-sseS3Write requires -defaultPermissions")
	case *option.collection == "":
		return fmt.Errorf("-sseS3Write requires -collection")
	case (option.writebackCache != nil && *option.writebackCache) || hasExtraMountOption(option, "writeback_cache"):
		return fmt.Errorf("-sseS3Write cannot be used with -writebackCache or -o writeback_cache")
	case option.nfsExport != nil && *option.nfsExport:
		return fmt.Errorf("-sseS3Write cannot be used with -nfsExport")
	case option.ttlSec != nil && *option.ttlSec != 0:
		return fmt.Errorf("-sseS3Write cannot be used with -ttl")
	}
	return nil
}
