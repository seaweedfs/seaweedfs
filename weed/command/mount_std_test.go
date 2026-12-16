//go:build linux || darwin || freebsd

package command

import "testing"

func Test_bucketPathForMountRoot(t *testing.T) {
	tests := []struct {
		name      string
		mountRoot string
		expected  string
		ok        bool
	}{
		{
			name:      "bucket root mount",
			mountRoot: "/buckets/test",
			expected:  "/buckets/test",
			ok:        true,
		},
		{
			name:      "bucket root with trailing slash",
			mountRoot: "/buckets/test/",
			expected:  "/buckets/test",
			ok:        true,
		},
		{
			name:      "subdirectory mount",
			mountRoot: "/buckets/test/data",
			expected:  "",
			ok:        false,
		},
		{
			name:      "non-bucket mount",
			mountRoot: "/data/test",
			expected:  "",
			ok:        false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotPath, gotOK := bucketPathForMountRoot(tt.mountRoot, "/buckets")
			if gotOK != tt.ok {
				t.Fatalf("expected ok=%v, got %v", tt.ok, gotOK)
			}
			if gotPath != tt.expected {
				t.Fatalf("expected path %q, got %q", tt.expected, gotPath)
			}
		})
	}
}

func TestCheckIdmap(t *testing.T) {
	tests := []struct {
		name               string
		goos               string
		idmap              bool
		defaultPermissions bool
		ok                 bool
	}{
		{"off", "darwin", false, false, true},
		{"linux", "linux", true, true, true},
		{"not linux", "darwin", true, true, false},
		{"without default permissions", "linux", true, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkIdmap(tt.goos, tt.idmap, tt.defaultPermissions)
			if (err == nil) != tt.ok {
				t.Fatalf("checkIdmap(%q, %v, %v) = %v, want ok=%v", tt.goos, tt.idmap, tt.defaultPermissions, err, tt.ok)
			}
		})
	}
}

func TestCheckSSES3Write(t *testing.T) {
	for _, tc := range []struct {
		name, os, collection               string
		readMode, ro, perm, writeback, nfs bool
		ttl                                int
		extra                              []string
		want                               string
	}{
		{"Linux kernel permissions", "linux", "data", false, false, true, false, false, 0, nil, ""},
		{"non-Linux", "darwin", "data", false, false, true, false, false, 0, nil, "-sseS3Write is only supported on Linux"},
		{"separate read option", "linux", "data", true, false, true, false, false, 0, nil, "-sseS3Write cannot be used with -sseS3Read"},
		{"read-only", "linux", "data", false, true, true, false, false, 0, nil, "-sseS3Write cannot be used with -readOnly"},
		{"no kernel permission checks", "linux", "data", false, false, false, false, false, 0, nil, "-sseS3Write requires -defaultPermissions"},
		{"no collection", "linux", "", false, false, true, false, false, 0, nil, "-sseS3Write requires -collection"},
		{"writeback", "linux", "data", false, false, true, true, false, 0, nil, "-sseS3Write cannot be used with -writebackCache or -o writeback_cache"},
		{"writeback mount option", "linux", "data", false, false, true, false, false, 0, []string{"noatime,writeback_cache"}, "-sseS3Write cannot be used with -writebackCache or -o writeback_cache"},
		{"NFS", "linux", "data", false, false, true, false, true, 0, nil, "-sseS3Write cannot be used with -nfsExport"},
		{"TTL", "linux", "data", false, false, true, false, false, 60, nil, "-sseS3Write cannot be used with -ttl"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			enabled := true
			option := &MountOptions{
				ttlSec:             &tc.ttl,
				sseS3Write:         &enabled,
				sseS3Read:          &tc.readMode,
				readOnly:           &tc.ro,
				defaultPermissions: &tc.perm,
				collection:         &tc.collection,
				writebackCache:     &tc.writeback,
				nfsExport:          &tc.nfs,
				extraOptions:       tc.extra,
			}
			err := checkSSES3Write(tc.os, option)
			var got string
			if err != nil {
				got = err.Error()
			}
			if got != tc.want {
				t.Fatalf("checkSSES3Write returned %q, want %q", got, tc.want)
			}
			enabled = false
			if err := checkSSES3Write(tc.os, option); err != nil {
				t.Fatalf("checkSSES3Write without -sseS3Write returned %v", err)
			}
		})
	}
}

func TestIncrementalRequiresSSES3Write(t *testing.T) {
	enabled := true
	if err := checkSSES3Write("linux", &MountOptions{sseS3Incremental: &enabled}); err == nil {
		t.Fatal("incremental without encrypted writes must fail")
	}
}
