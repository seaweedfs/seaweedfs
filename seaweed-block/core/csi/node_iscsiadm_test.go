package csi

import (
	"bytes"
	"context"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// iscsiadm of one version cannot log in with the iscsid of another, and the
// iscsid that runs is the node's: the plugin's container uses the node's own
// iscsiadm, and that of its image only where the node has none.
func TestThePluginUsesTheISCSIAdmOfTheNode(t *testing.T) {
	const enter = "nsenter --target=1 --mount -- "
	for _, tc := range []struct{ name, own, node, has, want, link string }{
		{"in a container", "mnt:[2]", "mnt:[1]", "/usr/sbin/iscsiadm", enter + "/usr/sbin/iscsiadm", ""},
		{"in a container, a node with /sbin", "mnt:[2]", "mnt:[1]", "/sbin/iscsiadm", enter + "/sbin/iscsiadm", ""},
		{"in a container, a node with a link", "mnt:[2]", "mnt:[1]", "/usr/sbin/iscsiadm", enter + "/usr/sbin/iscsiadm", "/only/on/the/node/iscsiadm"},
		{"in a container, a node without iscsiadm", "mnt:[2]", "mnt:[1]", "/usr/sbin/other", "iscsiadm", ""},
		{"in a container that does not see the node's processes", "mnt:[2]", "mnt:[2]", "/usr/sbin/iscsiadm", "iscsiadm", ""},
		{"the namespace of process 1 cannot be read", "mnt:[2]", "", "/usr/sbin/iscsiadm", "iscsiadm", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := t.TempDir()
			for pid, ns := range map[string]string{"self": tc.own, "1": tc.node} {
				dir := filepath.Join(proc, pid, "ns")
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				if ns == "" {
					continue
				}
				if err := os.Symlink(ns, filepath.Join(dir, "mnt")); err != nil {
					t.Fatal(err)
				}
			}
			program := filepath.Join(proc, "1", "root", tc.has)
			if err := os.MkdirAll(filepath.Dir(program), 0o755); err != nil {
				t.Fatal(err)
			}
			if tc.link != "" {
				if err := os.Symlink(tc.link, program); err != nil {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(program, nil, 0o755); err != nil {
				t.Fatal(err)
			}
			var said bytes.Buffer
			log.SetOutput(&said)
			t.Cleanup(func() { log.SetOutput(os.Stderr) })
			util := &realISCSIUtil{procRoot: proc}
			for range 2 {
				cmd := util.iscsiadm(context.Background(), "-m", "session")
				if got, want := strings.Join(cmd.Args, " "), tc.want+" -m session"; got != want {
					t.Fatalf("runs %q, want %q", got, want)
				}
			}
			if got, want := strings.Count(said.String(), "the node has no iscsiadm"), strings.Count(tc.name, "without iscsiadm"); got != want {
				t.Fatalf("said %d times that the node has no iscsiadm, want %d", got, want)
			}
		})
	}
}
