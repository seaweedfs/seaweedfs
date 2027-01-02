package security

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"strings"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// notLists are values that viper reads as an empty text.
var notLists = []string{`{name = "a"}`, `{}`, `[["a"]]`, `[{name = "a"}]`}

func TestTlsListsAsArrays(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t, dir)
	serverCert, serverKey := ca.issue(t, dir, "master", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	files := fmt.Sprintf("grpc.ca = %q\ngrpc.master.cert = %q\ngrpc.master.key = %q\n", ca.file, serverCert, serverKey)
	for _, name := range []string{"volume", "filer", "blackbox", "intruder"} {
		cert, key := ca.issue(t, dir, name, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
		files += fmt.Sprintf("grpc.%s.cert = %q\ngrpc.%s.key = %q\n", name, cert, name, key)
	}
	load := func(t *testing.T, settings string) *util.ViperProxy {
		t.Helper()
		v := viper.New()
		v.SetConfigType("toml")
		require.NoError(t, v.ReadConfig(strings.NewReader(files+settings)))
		return util.NewViperProxy(v)
	}

	t.Run("names of clients", func(t *testing.T) {
		v := load(t, `
grpc.master.allowed_commonNames = ["volume", " filer"]
grpc.health_check_commonNames = ["blackbox"]
`)
		addr := startServerWithAllOptions(t, v, "grpc.master")
		for name, want := range map[string]codes.Code{
			"volume":   codes.Unimplemented,
			"filer":    codes.Unimplemented,
			"blackbox": codes.PermissionDenied,
			"intruder": codes.Unavailable,
		} {
			require.Equal(t, want, status.Code(callOther(t, addr, LoadClientTLS(v, "grpc."+name))), name)
		}
	})

	t.Run("names of servers", func(t *testing.T) {
		addr := startServerWithAllOptions(t, load(t, ""), "grpc.master")
		for _, key := range []string{"grpc.allowed_server_commonNames", "grpc.volume.allowed_server_commonNames"} {
			require.NoError(t, healthCheck(t, addr, LoadClientTLS(load(t, key+` = ["filer", "master"]`), "grpc.volume")), key)
			require.Error(t, healthCheck(t, addr, LoadClientTLS(load(t, key+` = ["filer"]`), "grpc.volume")), key)
		}
		_, err := TryLoadClientTLS(load(t, `grpc.volume.master_allowed_server_commonNames = ["master"]`), "grpc.volume", "grpc.volume")
		require.ErrorContains(t, err, "grpc.volume.master_allowed_server_commonnames")
	})

	t.Run("cipher suites", func(t *testing.T) {
		var config tls.Config
		require.NoError(t, FixTlsConfig(load(t, `tls.cipher_suites = ["TLS_AES_128_GCM_SHA256", "TLS_AES_256_GCM_SHA384"]`), &config))
		require.Equal(t, []uint16{tls.TLS_AES_128_GCM_SHA256, tls.TLS_AES_256_GCM_SHA384}, config.CipherSuites)
	})

	for _, value := range notLists {
		for _, key := range []string{"grpc.master.allowed_commonNames", "grpc.health_check_commonNames", "grpc.allowed_wildcard_domain", "tls.cipher_suites"} {
			_, _, err := TryLoadServerTLS(load(t, key+" = "+value), "grpc.master")
			require.ErrorContains(t, err, key, value)
		}
		for _, key := range []string{"grpc.volume.allowed_server_commonNames", "grpc.allowed_server_commonNames", "grpc.allowed_server_wildcard_domain"} {
			_, err := TryLoadClientTLS(load(t, key+" = "+value), "grpc.volume", "grpc.volume")
			require.ErrorContains(t, err, key, value)
		}
		require.ErrorContains(t, FixTlsConfig(load(t, "tls.cipher_suites = "+value), &tls.Config{}), "tls.cipher_suites", value)
	}
	_, err := TryLoadClientTLS(load(t, `grpc.volume.master_allowed_server_commonNames = {name = "a"}`), "grpc.volume", "grpc.volume")
	require.ErrorContains(t, err, "grpc.volume.master_allowed_server_commonnames")
}
