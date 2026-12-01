package layout

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// A HEAD carrying a version field was written by a newer format (v1.1
// writes version 1 and its own fields). This reader answers that it is
// newer (ErrHeadNewerVersion, which wraps ErrMalformed so every final
// refusal stays final, and whose text names a newer binary, never
// corruption); a HEAD without the field decodes as before, and a version
// field that is not a positive number is malformed (not newer).
func TestHeadWithAVersionIsRefusedAsNewer(t *testing.T) {
	h := idleHead()
	b, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(b, []byte(`{"volume_id"`)) {
		t.Fatalf("setup: HEAD bytes %s", b)
	}
	// A newer HEAD at the top level: the version first, its own fields
	// after the v1.0 ones.
	newer := append([]byte(`{"version":1,`), b[1:len(b)-1]...)
	newer = append(newer, []byte(`,"current_bytes":10,"ext":{"later":1}}`)...)
	var top map[string]json.RawMessage
	if err := json.Unmarshal(newer, &top); err != nil || top["current_bytes"] == nil || top["ext"] == nil || top["version"] == nil {
		t.Fatalf("setup: the newer HEAD's top-level fields: %v %v", top, err)
	}
	_, err = DecodeHead(newer, 1, h.VolumeID)
	if !errors.Is(err, ErrHeadNewerVersion) || !errors.Is(err, ErrMalformed) {
		t.Fatalf("a HEAD of a newer version: %v; want ErrHeadNewerVersion, wrapping ErrMalformed", err)
	}
	if msg := err.Error(); !strings.Contains(msg, "written by a newer version: use a newer binary") || strings.Contains(msg, "corrupt") {
		t.Fatalf("the refusal's text: %q", msg)
	}
	if _, err := DecodeHead(b, 1, h.VolumeID); err != nil {
		t.Fatalf("a v1.0 HEAD: %v", err)
	}
	for _, v := range []string{`0`, `-1`, `"1"`, `1.5`} {
		bad := append([]byte(`{"version":`+v+`,`), b[1:]...)
		if _, err := DecodeHead(bad, 1, h.VolumeID); !errors.Is(err, ErrMalformed) || errors.Is(err, ErrHeadNewerVersion) {
			t.Fatalf("version %s: %v; want ErrMalformed", v, err)
		}
	}
}
