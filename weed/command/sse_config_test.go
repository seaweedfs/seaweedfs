package command

import "testing"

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
