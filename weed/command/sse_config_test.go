package command

import (
	"bytes"
	"encoding/hex"
	"testing"
)

// SFTP and WebDAV enable SSE-S3 decryption from [s3.sse] in security.toml
// (or WEED_S3_SSE_KEK / WEED_S3_SSE_KEY), not through new CLI flags.
func TestNoSSEFlagsRegistered(t *testing.T) {
	for _, c := range []struct {
		cmd  *Command
		flag string
	}{
		{cmdSftp, "sse"},
		{cmdWebDav, "sse"},
		{cmdFiler, "sftp.sse"},
		{cmdFiler, "webdav.sse"},
		{cmdServer, "sftp.sse"},
		{cmdServer, "webdav.sse"},
		{cmdMini, "webdav.sse"},
	} {
		if f := c.cmd.Flag.Lookup(c.flag); f != nil {
			t.Errorf("weed %s unexpectedly registers -%s", c.cmd.Name(), c.flag)
		}
	}
}

// weed mini's synthetic dev KEK only silences S3/IAM startup warnings; it must
// skip automatic WebDAV SSE-S3 activation when no operator KEK is configured.
func TestEnsureMiniDevSSES3KeysSkipsAutoWebDAVSSE(t *testing.T) {
	t.Setenv("WEED_S3_SSE_KEK", "")
	t.Setenv("WEED_S3_SSE_KEY", "")
	t.Setenv("WEED_S3_SSE_KEK_PASSPHRASE", "")
	if !ensureMiniDevSSES3Keys(t.TempDir()) {
		t.Fatal("ensureMiniDevSSES3Keys returned false when no operator KEK was configured")
	}

	t.Setenv("WEED_S3_SSE_KEK", hex.EncodeToString(bytes.Repeat([]byte{0x42}, 32)))
	t.Setenv("WEED_S3_SSE_KEY", "")
	if ensureMiniDevSSES3Keys(t.TempDir()) {
		t.Fatal("ensureMiniDevSSES3Keys returned true when an operator KEK was configured")
	}
}
