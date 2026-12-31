package csi

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// blkid answers "nothing found" for an empty device and also for one that it
// could not read: with exit 2, and another blkid than util-linux's with exit 0
// and no output. Only a device that the stage itself has read as empty is
// formatted; any other fails the stage, with nothing written.
func TestMkfsRunsOnlyOnADeviceThatReadsEmpty(t *testing.T) {
	bin := t.TempDir()
	calls := filepath.Join(bin, "calls")
	for name, body := range map[string]string{
		"blkid":     "exit $NOTHING_FOUND",
		"mkfs.ext4": `echo mkfs >> "` + calls + `"`,
		"mount":     `echo mount >> "` + calls + `"`,
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin)
	deviceWith := func(offset int, data ...byte) string {
		t.Helper()
		content := make([]byte, 64<<10)
		copy(content[offset:], data)
		path := filepath.Join(t.TempDir(), "device")
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for _, tc := range []struct {
		name, device string
		formatted    bool
	}{
		{"an empty device", deviceWith(0), true},
		{"what an interrupted mkfs.ext4 left behind its superblock", deviceWith(2048, 1, 2, 3), true},
		{"an ext4 superblock that blkid did not see", deviceWith(1024+56, 0x53, 0xEF), false},
		{"an XFS superblock that blkid did not see", deviceWith(0, 'X', 'F', 'S', 'B'), false},
		{"a device whose reads fail", t.TempDir(), false}, // a directory: read gives an error
		{"a device that is gone", filepath.Join(bin, "gone"), false},
	} {
		for _, exit := range []string{"2", "0"} {
			t.Run(tc.name+", blkid exits "+exit, func(t *testing.T) {
				t.Setenv("NOTHING_FOUND", exit)
				if err := os.WriteFile(calls, nil, 0o600); err != nil {
					t.Fatal(err)
				}
				err := new(realMountUtil).FormatAndMount(context.Background(), tc.device, "/staging", "ext4", nil, nil)
				ran, readErr := os.ReadFile(calls)
				if readErr != nil {
					t.Fatal(readErr)
				}
				want := ""
				if tc.formatted {
					want = "mkfs\nmount\n"
				}
				if string(ran) != want || (err == nil) != tc.formatted {
					t.Errorf("ran %q, error %v; want %q", ran, err, want)
				}
			})
		}
	}
}

// cutOffSuperblock is the first sector, up to its last byte that is not zero, of
// a 400 MiB file whose mkfs.xfs 6.6.0 was killed at its 30th write.
const cutOffSuperblock = "" +
	"584653420000100000000000000190000000000000000000000000000000000066a6d570876749c69ac99e8cb9b68c10" +
	"0000000000010007ffffffffffffffffffffffffffffffffffffffffffffffff00000001000064000000000400000000" +
	"00004000b4a50200020000080000000000000000000000000c0909030f00011900000000000000000000000000000000" +
	"0000000000014fe400000000000000000000000000000000000000000000000000000000000000080000000000000000" +
	"00000000000000010000018a0000018a000000000000000f0000000b00000000be5a6c5b00000004"

// An mkfs.xfs that is killed, or whose write fails, leaves a superblock marked
// "in progress". blkid finds an XFS there, but no kernel mounts it: the stage
// runs mkfs.xfs again. A finished XFS has no mark, and one whose checksum does
// not fit the mark is damaged: neither is formatted.
func TestAnMkfsXFSThatWasCutOffIsRunAgain(t *testing.T) {
	bin := t.TempDir()
	calls := filepath.Join(bin, "calls")
	for name, body := range map[string]string{
		"blkid":    `echo "$2: TYPE=\"xfs\""`,
		"mkfs.xfs": `echo "mkfs.xfs $*" >> "` + calls + `"`,
		"mount":    `echo "mount $*" >> "` + calls + `"`,
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin)
	xfs := func(inProgress byte, damaged bool) string {
		t.Helper()
		superblock := make([]byte, 4096)
		copy(superblock, "XFSB")
		binary.BigEndian.PutUint16(superblock[102:], 4096) // the size of a sector, which the checksum covers
		superblock[126] = inProgress
		binary.LittleEndian.PutUint32(superblock[224:], crc32.Checksum(superblock, crc32.MakeTable(crc32.Castagnoli)))
		if damaged {
			superblock[126] = 1
		}
		path := filepath.Join(t.TempDir(), "device")
		if err := os.WriteFile(path, superblock, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	captured, err := hex.DecodeString(cutOffSuperblock)
	if err != nil {
		t.Fatal(err)
	}
	realOne := filepath.Join(t.TempDir(), "device")
	if err := os.WriteFile(realOne, append(captured, make([]byte, 4096-len(captured))...), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, device, fsType, want string
		wantErr                    bool
	}{
		{"a real one, cut off", realOne, "xfs", "mkfs.xfs -m bigtime=0 -f /dev/x\nmount -t xfs /dev/x /staging\n", false},
		{"cut off", xfs(1, false), "xfs", "mkfs.xfs -m bigtime=0 -f /dev/x\nmount -t xfs /dev/x /staging\n", false},
		{"finished", xfs(0, false), "xfs", "mount -t xfs /dev/x /staging\n", false},
		{"finished, and the byte of the mark is damaged", xfs(0, true), "xfs", "mount -t xfs /dev/x /staging\n", false},
		{"cut off, and the claim asks for ext4", xfs(1, false), "ext4", "mount -t ext4 /dev/x /staging\n", false},
		{"a superblock that cannot be read", t.TempDir(), "xfs", "", true}, // a directory: read gives an error
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(calls, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			options := []string{"-m", "bigtime=0"}
			err := new(realMountUtil).FormatAndMount(context.Background(), tc.device, "/staging", tc.fsType, options, nil)
			ran, readErr := os.ReadFile(calls)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if got := strings.ReplaceAll(string(ran), tc.device, "/dev/x"); got != tc.want || (err != nil) != tc.wantErr {
				t.Errorf("ran %q, error: %v; want %q, error: %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}
