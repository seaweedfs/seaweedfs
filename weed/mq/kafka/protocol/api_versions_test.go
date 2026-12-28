package protocol

import (
	"encoding/binary"
	"testing"
)

// A client newer than the gateway reads the answer to its ApiVersions in the v0 layout: an error,
// then the versions to ask again with.
func TestApiVersionsNewerThanSupported(t *testing.T) {
	h := NewTestHandlerWithMock(&FastMockHandler{})
	t.Cleanup(h.groupCoordinator.Close)
	got, err := h.buildUnsupportedVersionResponse(1, uint16(APIKeyApiVersions), 5)
	if err != nil {
		t.Fatal(err)
	}
	// error_code, then an array of api_key, min_version, max_version
	if len(got) != 2+4+6*len(SupportedApiKeys) || int16(binary.BigEndian.Uint16(got)) != ErrorCodeUnsupportedVersion ||
		binary.BigEndian.Uint32(got[2:]) != uint32(len(SupportedApiKeys)) {
		t.Fatalf("not an ApiVersions v0 body with UNSUPPORTED_VERSION: %x", got)
	}
	for entry := got[6:]; len(entry) > 0; entry = entry[6:] {
		if APIKey(binary.BigEndian.Uint16(entry)) == APIKeyApiVersions {
			if highest := binary.BigEndian.Uint16(entry[4:]); h.validateAPIVersion(uint16(APIKeyApiVersions), highest) != nil {
				t.Errorf("offered ApiVersions v%d, which is refused", highest)
			}
			return
		}
	}
	t.Error("ApiVersions is not among the offered keys")
}
