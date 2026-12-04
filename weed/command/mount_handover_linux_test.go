//go:build linux

package command

import "testing"

// The kernel escapes some characters of the paths in /proc/self/mountinfo; a
// mount directory with a space must still be found there.
func TestUnescapeMountInfoPath(t *testing.T) {
	for in, want := range map[string]string{
		`/srv/team\040share`: "/srv/team share",
		`/a\011b\012c\134d`:  "/a\tb\nc\\d",
		"/plain":             "/plain",
		`/short\04`:          `/short\04`,
		`/not\09octal`:       `/not\09octal`,
	} {
		if got := unescapeMountInfoPath(in); got != want {
			t.Errorf("unescapeMountInfoPath(%q) = %q, want %q", in, got, want)
		}
	}
}
