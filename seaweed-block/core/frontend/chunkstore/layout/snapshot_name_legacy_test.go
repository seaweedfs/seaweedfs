package layout

import "testing"

func TestLegacySnapshotNamesRemainReadableAndDeletable(t *testing.T) {
	for _, version := range []int{0, 1} {
		for _, name := range []string{"bad/name", "../x", ".", ".."} {
			h := idleHead()
			h.Version = version
			root := RootName{Hash: Sum([]byte("r"))}
			snap := Snapshot{Root: root}
			if version == 1 {
				snap.Gen = 7
			}
			h.Snapshots = map[string]Snapshot{name: snap}
			b, err := h.Encode()
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := DecodeHead(b, h.Gen, h.VolumeID)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := decoded.Snapshots[name]; !ok {
				t.Fatal("legacy name lost")
			}
			// Restore uses the existing source name; it must still admit a dependent.
			if _, _, err := decoded.AddDependent(name, Dependent{Target: "restored", TargetID: idFor("restored"), Root: root}, root); err != nil {
				t.Fatalf("restore source %q: %v", name, err)
			}
			var next Head
			var changed bool
			if version == 1 {
				next, changed, err = decoded.DeleteSnapshotAt(name, 7)
			} else {
				next, changed, err = decoded.DeleteSnapshot(name)
			}
			if err != nil || !changed || len(next.Snapshots) != 0 {
				t.Fatalf("delete %q: %v", name, err)
			}
		}
	}
}
