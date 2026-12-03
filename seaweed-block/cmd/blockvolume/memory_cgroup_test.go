package main

import (
	"errors"
	"os"
	"testing"
)

func TestMemoryLimitUsesCgroupUnlessExplicit(t *testing.T) {
	base := []string{"--master", "127.0.0.1:1", "--server-id", "h1", "--volume-id", "v1", "--replica-id", "r1", "--data-addr", "127.0.0.1:2", "--ctrl-addr", "127.0.0.1:3"}
	t.Setenv("GOMEMLIMIT", "")
	files := map[string]string{
		"/proc/self/mountinfo": "29 23 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup rw\n",
		"/proc/self/cgroup":    "0::/system.slice/volume.service\n",
		"/sys/fs/cgroup/system.slice/volume.service/memory.max": "2147483648\n",
		"/sys/fs/cgroup/system.slice/memory.max":                "max\n",
		"/sys/fs/cgroup/memory.max":                             "max\n",
	}
	read := func(name string) ([]byte, error) {
		if s, ok := files[name]; ok {
			return []byte(s), nil
		}
		return nil, os.ErrNotExist
	}
	f, err := parseFlagsWithCgroup(base, read)
	if err != nil || f.memoryLimitMiB != 1843 {
		t.Fatalf("2 GiB cgroup: limit=%d err=%v, want 1843 MiB", f.memoryLimitMiB, err)
	}
	for _, value := range []string{"192", "0"} {
		f, err = parseFlagsWithCgroup(append(append([]string{}, base...), "--memory-limit-mib", value), func(string) ([]byte, error) { t.Fatal("explicit flag read cgroup"); return nil, os.ErrNotExist })
		want := int64(192)
		if value == "0" {
			want = 0
		}
		if err != nil || f.memoryLimitMiB != want {
			t.Fatalf("explicit %s: %d %v", value, f.memoryLimitMiB, err)
		}
	}
}

func TestCgroupMemoryLimitHierarchyAndFallback(t *testing.T) {
	for _, tc := range []struct {
		name, membership, leaf, parent string
		want                           int64
		wantErr                        bool
	}{
		{"parent bounds child", "0::/parent/child\n", "2147483648", "1073741824", 921, false},
		{"unlimited", "0::/parent/child\n", "max", "max", 0, false},
		{"legacy hierarchy", "1:memory:/parent/child\n", "2147483648", "max", 0, false},
		{"malformed", "0::/parent/child\n", "garbage", "max", 0, true},
		{"overflow safe", "0::/parent/child\n", "9223372036854775807", "max", 7916483719987, false},
		{"escape refused", "0::/../child\n", "max", "max", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := map[string]string{"/proc/self/mountinfo": "29 23 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup rw\n", "/proc/self/cgroup": tc.membership, "/sys/fs/cgroup/parent/child/memory.max": tc.leaf, "/sys/fs/cgroup/parent/memory.max": tc.parent, "/sys/fs/cgroup/memory.max": "max"}
			got, err := cgroupMemoryLimitMiB(func(name string) ([]byte, error) {
				if s, ok := files[name]; ok {
					return []byte(s), nil
				}
				return nil, os.ErrNotExist
			})
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Fatalf("got %d,%v want %d error=%v", got, err, tc.want, tc.wantErr)
			}
		})
	}
	if n, err := cgroupMemoryLimitMiB(func(string) ([]byte, error) { return nil, os.ErrNotExist }); n != 0 || err != nil {
		t.Fatalf("no proc cgroup: %d %v", n, err)
	}
	denied := errors.New("permission denied")
	if _, err := cgroupMemoryLimitMiB(func(string) ([]byte, error) { return nil, denied }); !errors.Is(err, denied) {
		t.Fatalf("read error hidden: %v", err)
	}
}

func TestCgroupMemoryLimitMountViews(t *testing.T) {
	for _, tc := range []struct {
		name, group, mountinfo string
		files                  map[string]string
		want                   int64
		wantErr                bool
	}{
		{"alternate mount", "/slice/holder", "29 23 0:26 / /cg rw - cgroup2 cgroup rw", map[string]string{"/cg/slice/holder/memory.max": "2147483648", "/cg/slice/memory.max": "max", "/cg/memory.max": "max"}, 1843, false},
		{"subtree mount", "/slice/holder", "29 23 0:26 /slice /cg rw - cgroup2 cgroup rw", map[string]string{"/cg/holder/memory.max": "2147483648", "/cg/memory.max": "1073741824", "/memory.max": "1048576"}, 921, false},
		{"namespace root", "/", "29 23 0:26 / /cg rw - cgroup2 cgroup rw", map[string]string{"/cg/memory.max": "1073741824"}, 921, false},
		{"escaped mount", "/holder", `29 23 0:26 / /cg\040memory rw - cgroup2 cgroup rw`, map[string]string{"/cg memory/holder/memory.max": "2147483648", "/cg memory/memory.max": "max"}, 1843, false},
		{"memory controller absent", "/holder", "29 23 0:26 / /cg rw - cgroup2 cgroup rw", nil, 0, false},
		{"wider ancestry", "/slice/holder", "29 23 0:26 / /cg rw - cgroup2 cgroup rw\n30 23 0:26 /slice /nested rw - cgroup2 cgroup rw", map[string]string{"/cg/slice/holder/memory.max": "2147483648", "/cg/slice/memory.max": "1073741824", "/cg/memory.max": "max", "/nested/holder/memory.max": "2147483648", "/nested/memory.max": "max"}, 921, false},
		{"unresolved view", "/holder", "29 23 0:26 /other /cg rw - cgroup2 cgroup rw", nil, 0, true},
		{"parent-relative mount root", "/holder", "29 23 0:26 /.. /cg rw - cgroup2 cgroup rw", nil, 0, true},
		{"valid alternative to parent-relative root", "/holder", "29 23 0:26 /.. /hidden rw - cgroup2 cgroup rw\n30 23 0:26 / /cg rw - cgroup2 cgroup rw", map[string]string{"/cg/holder/memory.max": "2147483648", "/cg/memory.max": "max"}, 1843, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := func(name string) ([]byte, error) {
				switch name {
				case "/proc/self/cgroup":
					return []byte("0::" + tc.group + "\n"), nil
				case "/proc/self/mountinfo":
					return []byte(tc.mountinfo + "\n"), nil
				}
				if s, ok := tc.files[name]; ok {
					return []byte(s), nil
				}
				return nil, os.ErrNotExist
			}
			got, err := cgroupMemoryLimitMiB(read)
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Fatalf("got %d,%v want %d", got, err, tc.want)
			}
		})
	}
}

func TestVersionDoesNotReadCgroup(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	f, err := parseFlagsWithCgroup([]string{"--version"}, func(string) ([]byte, error) { t.Error("version read cgroup"); return nil, errors.New("unreadable") })
	if err != nil || !f.version {
		t.Fatalf("version: %v %+v", err, f)
	}
}
