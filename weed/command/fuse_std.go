//go:build darwin || freebsd || linux

package command

import (
	"fmt"
	"math"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mount"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

type parameter struct {
	name  string
	value string
}

func runFuse(cmd *Command, args []string) bool {
	rawArgs := strings.Join(args, " ")
	rawArgsLen := len(rawArgs)
	option := strings.Builder{}
	options := []parameter{}
	masterProcess := true
	fusermountPath := ""

	// first parameter
	i := 0
	for i = 0; i < rawArgsLen && rawArgs[i] != ' '; i++ {
		option.WriteByte(rawArgs[i])
	}
	options = append(options, parameter{"arg0", option.String()})
	option.Reset()

	for i++; i < rawArgsLen; i++ {

		// space separator check for filled option
		if rawArgs[i] == ' ' {
			if option.Len() > 0 {
				options = append(options, parameter{option.String(), "true"})
				option.Reset()
			}

			// dash separator read option until next space
		} else if rawArgs[i] == '-' {
			for i++; i < rawArgsLen && rawArgs[i] != ' '; i++ {
				option.WriteByte(rawArgs[i])
			}
			// ignore "-o"
			if option.String() != "o" {
				options = append(options, parameter{option.String(), "true"})
			}
			option.Reset()

			// equal separator start option with pending value
		} else if rawArgs[i] == '=' {
			name := option.String()
			option.Reset()

			for i++; i < rawArgsLen && rawArgs[i] != ',' && rawArgs[i] != ' '; i++ {
				// double quote separator read option until next double quote
				if rawArgs[i] == '"' {
					for i++; i < rawArgsLen && rawArgs[i] != '"'; i++ {
						option.WriteByte(rawArgs[i])
					}

					// single quote separator read option until next single quote
				} else if rawArgs[i] == '\'' {
					for i++; i < rawArgsLen && rawArgs[i] != '\''; i++ {
						option.WriteByte(rawArgs[i])
					}

					// add chars before comma
				} else if rawArgs[i] != ' ' {
					option.WriteByte(rawArgs[i])
				}
			}

			options = append(options, parameter{name, option.String()})
			option.Reset()

			// comma separator just read current option
		} else if rawArgs[i] == ',' {
			options = append(options, parameter{option.String(), "true"})
			option.Reset()

			// what is not a separator fill option buffer
		} else {
			option.WriteByte(rawArgs[i])
		}
	}

	// get residual option data
	if option.Len() > 0 {
		// add value to pending option
		options = append(options, parameter{option.String(), "true"})
		option.Reset()
	}

	// scan each parameter
	for i := 0; i < len(options); i++ {
		parameter := options[i]

		switch parameter.name {
		case "child":
			masterProcess = false
			if parsed, err := strconv.ParseInt(parameter.value, 10, 64); err == nil {
				if parsed > math.MaxInt || parsed <= 0 {
					panic(fmt.Errorf("parent PID %d is invalid", parsed))
				}
				mountOptions.fuseCommandPid = int(parsed)
			} else {
				panic(fmt.Errorf("parent PID %s is invalid: %w", parameter.value, err))
			}
		case "arg0":
			mountOptions.dir = &parameter.value
		case "filer":
			mountOptions.filer = &parameter.value
		case "filer.path":
			mountOptions.filerMountRootPath = &parameter.value
		case "filer.tokenFile":
			mountOptions.filerTokenFile = &parameter.value
		case "volumeName":
			mountOptions.volumeName = &parameter.value
		case "dirAutoCreate":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.dirAutoCreate = &parsed
			} else {
				panic(fmt.Errorf("dirAutoCreate: %s", err))
			}
		case "collection":
			mountOptions.collection = &parameter.value
		case "replication":
			mountOptions.replication = &parameter.value
		case "disk":
			mountOptions.diskType = &parameter.value
		case "ttl":
			if parsed, err := strconv.ParseInt(parameter.value, 0, 32); err == nil {
				intValue := int(parsed)
				mountOptions.ttlSec = &intValue
			} else {
				panic(fmt.Errorf("ttl: %s", err))
			}
		case "chunkSizeLimitMB":
			if parsed, err := strconv.ParseInt(parameter.value, 0, 32); err == nil {
				intValue := int(parsed)
				mountOptions.chunkSizeLimitMB = &intValue
			} else {
				panic(fmt.Errorf("chunkSizeLimitMB: %s", err))
			}
		case "cacheMetaTtlSec":
			if parsed, err := strconv.ParseInt(parameter.value, 0, 32); err == nil {
				intValue := int(parsed)
				mountOptions.cacheMetaTtlSec = &intValue
			} else {
				panic(fmt.Errorf("cacheMetaTtlSec: %s", err))
			}
		case "dirIdleEvictSec":
			if parsed, err := strconv.ParseInt(parameter.value, 0, 32); err == nil {
				intValue := int(parsed)
				mountOptions.dirIdleEvictSec = &intValue
			} else {
				panic(fmt.Errorf("dirIdleEvictSec: %s", err))
			}
		case "concurrentWriters":
			if parsed, err := strconv.ParseInt(parameter.value, 0, 32); err == nil {
				intValue := int(parsed)
				mountOptions.concurrentWriters = &intValue
			} else {
				panic(fmt.Errorf("concurrentWriters: %s", err))
			}
		case "concurrentReaders":
			if parsed, err := strconv.ParseInt(parameter.value, 0, 32); err == nil {
				intValue := int(parsed)
				mountOptions.concurrentReaders = &intValue
			} else {
				panic(fmt.Errorf("concurrentReaders: %s", err))
			}
		case "cacheDir":
			mountOptions.cacheDirForRead = &parameter.value
		case "cacheCapacityMB":
			if parsed, err := strconv.ParseInt(parameter.value, 0, 64); err == nil {
				mountOptions.cacheSizeMBForRead = &parsed
			} else {
				panic(fmt.Errorf("cacheCapacityMB: %s", err))
			}
		case "cacheDirWrite":
			mountOptions.cacheDirForWrite = &parameter.value
		case "cacheMinFreeSpace":
			mountOptions.cacheMinFreeSpace = &parameter.value
		case "writeBufferSizeMB":
			if parsed, err := strconv.ParseInt(parameter.value, 0, 64); err == nil {
				mountOptions.writeBufferSizeMB = &parsed
			} else {
				panic(fmt.Errorf("writeBufferSizeMB: %s", err))
			}
		case "dataCenter":
			mountOptions.dataCenter = &parameter.value
		case "allowOthers":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.allowOthers = &parsed
			} else {
				panic(fmt.Errorf("allowOthers: %s", err))
			}
		case "umask":
			mountOptions.umaskString = &parameter.value
		case "nonempty":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.nonempty = &parsed
			} else {
				panic(fmt.Errorf("nonempty: %s", err))
			}
		case "defaultPermissions":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.defaultPermissions = &parsed
			} else {
				panic(fmt.Errorf("defaultPermissions: %s", err))
			}
		case "idmap":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.idmap = &parsed
			} else {
				panic(fmt.Errorf("idmap: %s", err))
			}
		case "volumeServerAccess":
			mountOptions.volumeServerAccess = &parameter.value
		case "sseS3Read":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.sseS3Read = &parsed
			} else {
				panic(fmt.Errorf("sseS3Read: %s", err))
			}
		case "sseS3Write":
			parsed, err := strconv.ParseBool(parameter.value)
			if err != nil {
				panic(fmt.Errorf("sseS3Write: %s", err))
			}
			mountOptions.sseS3Write = &parsed
		case "sseS3Write.incremental":
			parsed, err := strconv.ParseBool(parameter.value)
			if err != nil {
				panic(fmt.Errorf("sseS3Write.incremental: %s", err))
			}
			mountOptions.sseS3Incremental = &parsed
		case "sseS3Write.endpoint":
			mountOptions.sseS3WriteEndpoint = &parameter.value
		case "sseS3Read.endpoint":
			mountOptions.sseS3ReadEndpoint = &parameter.value
		case "map.uid":
			mountOptions.uidMap = &parameter.value
		case "map.gid":
			mountOptions.gidMap = &parameter.value
		case "readOnly":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.readOnly = &parsed
			} else {
				panic(fmt.Errorf("readOnly: %s", err))
			}
		case "disableXAttr":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {

				mountOptions.disableXAttr = &parsed
			} else {
				panic(fmt.Errorf("disableXAttr: %s", err))
			}
		case "cpuprofile":
			mountCpuProfile = &parameter.value
		case "memprofile":
			mountMemProfile = &parameter.value
		case "readRetryTime":
			if parsed, err := time.ParseDuration(parameter.value); err == nil {
				mountReadRetryTime = &parsed
			} else {
				panic(fmt.Errorf("readRetryTime: %s", err))
			}
		case "retryTimeLimit":
			if parsed, err := time.ParseDuration(parameter.value); err == nil {
				mountRetryTimeLimit = &parsed
			} else {
				panic(fmt.Errorf("retryTimeLimit: %s", err))
			}
		case "fusermount.path":
			fusermountPath = parameter.value
		case "config_dir":
			if err := util.ConfigurationFileDirectory.Set(parameter.value); err != nil {
				panic(fmt.Errorf("config_dir %s: %w", parameter.value, err))
			}
		// FUSE performance options
		case "writebackCache":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.writebackCache = &parsed
			} else {
				fmt.Fprintf(os.Stderr, "failed to parse 'writebackCache' value %q: %v\n", parameter.value, err)
				return false
			}
		case "appendDirectIO":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.appendDirectIO = &parsed
			} else {
				fmt.Fprintf(os.Stderr, "failed to parse 'appendDirectIO' value %q: %v\n", parameter.value, err)
				return false
			}
		case "concurrentWriteMerge":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.concurrentWriteMerge = &parsed
			} else {
				fmt.Fprintf(os.Stderr, "failed to parse 'concurrentWriteMerge' value %q: %v\n", parameter.value, err)
				return false
			}
		case "asyncDio":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.asyncDio = &parsed
			} else {
				fmt.Fprintf(os.Stderr, "failed to parse 'asyncDio' value %q: %v\n", parameter.value, err)
				return false
			}
		case "cacheSymlink":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.cacheSymlink = &parsed
			} else {
				fmt.Fprintf(os.Stderr, "failed to parse 'cacheSymlink' value %q: %v\n", parameter.value, err)
				return false
			}
		// macOS-specific FUSE options
		case "sys.novncache":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.novncache = &parsed
			} else {
				fmt.Fprintf(os.Stderr, "failed to parse 'sys.novncache' value %q: %v\n", parameter.value, err)
				return false
			}
		case "autofs":
			if parsed, err := strconv.ParseBool(parameter.value); err == nil {
				mountOptions.hasAutofs = &parsed
			} else {
				fmt.Fprintf(os.Stderr, "failed to parse 'autofs' value %q: %v\n", parameter.value, err)
				return false
			}
		case "_netdev":
			// _netdev is used for systemd/fstab parser to signify that this is a network mount but systemd
			// mount sometimes can't strip them off. Meanwhile, fuse3 would refuse to run with _netdev, we
			// strip them here if it fails to be stripped by the caller.
			//(See https://github.com/seaweedfs/seaweedfs/wiki/fstab/948a70df5c0d9d2d27561b96de53bde07a29d2db)
			glog.V(0).Infof("ignoring _netdev mount option")
		default:
			t := parameter.name
			if parameter.value != "true" {
				t = fmt.Sprintf("%s=%s", parameter.name, parameter.value)
			}
			mountOptions.extraOptions = append(mountOptions.extraOptions, t)
		}
	}

	if err := checkIdmap(runtime.GOOS, *mountOptions.idmap, *mountOptions.defaultPermissions); err != nil {
		panic(err)
	}
	// The child checks it as well, but its output is discarded, so a bad
	// value has to fail here with a readable error.
	if _, err := parseCacheMinFreeSpace(&mountOptions); err != nil {
		panic(err)
	}
	if err := checkSSES3Write(runtime.GOOS, &mountOptions); err != nil {
		panic(err)
	}
	if *mountOptions.sseS3Write {
		if err := mount.CheckSSES3WriteEndpoint(*mountOptions.sseS3WriteEndpoint); err != nil {
			panic(err)
		}
	}
	if *mountOptions.sseS3Read {
		if err := mount.CheckSSES3ReadEndpoint(*mountOptions.sseS3ReadEndpoint); err != nil {
			panic(err)
		}
	}

	util_http.InitGlobalHttpClient()

	// the master starts the child and exits once the child mounted or failed
	if masterProcess {
		arg0, err := os.Executable()
		if err != nil {
			panic(err)
		}

		// pass our PID to the child process
		pid := os.Getpid()
		argv := append(os.Args, "-o", "child="+strconv.Itoa(pid))

		c := make(chan os.Signal, 1)
		signal.Notify(c, syscall.SIGTERM)

		attr := os.ProcAttr{}
		attr.Env = os.Environ()

		child, err := os.StartProcess(arg0, argv, &attr)

		if err != nil {
			panic(fmt.Errorf("master process can not start child process: %s", err))
		}

		SetCommandExitStatus(waitForMountChild(c, child))
		return true
	}

	if fusermountPath != "" {
		if err := os.Setenv("PATH", fusermountPath); err != nil {
			panic(fmt.Errorf("setenv: %s", err))
		}
	} else if os.Getenv("PATH") == "" {
		if err := os.Setenv("PATH", "/bin:/sbin:/usr/bin:/usr/sbin"); err != nil {
			panic(fmt.Errorf("setenv: %s", err))
		}
	}

	util.LogTransparentHugePages()

	// just call "weed mount" command
	return runMount(cmdMount, []string{})
}

// waitForMountChild returns 0 once the child signals that the mount is ready,
// or a non-zero exit status when the child exits before that.
func waitForMountChild(ready <-chan os.Signal, child *os.Process) int {
	exited := make(chan int, 1)
	go func() {
		state, err := child.Wait()
		if err != nil || state.ExitCode() <= 0 {
			exited <- 1
			return
		}
		exited <- state.ExitCode()
	}()

	select {
	case <-ready:
		return 0
	case status := <-exited:
		// the ready signal may still be in flight when the child exits right after sending it
		select {
		case <-ready:
			return 0
		case <-time.After(time.Second):
		}
		fmt.Fprintf(os.Stderr, "mount process %d exited before the mount was ready\n", child.Pid)
		return status
	}
}
