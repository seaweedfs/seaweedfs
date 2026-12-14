package kafka

import (
	"strings"
	"testing"

	"github.com/Shopify/sarama"
)

func TestConfigureSASLTLSRejectsPartialMTLSConfig(t *testing.T) {
	tests := []struct {
		name string
		cfg  SASLTLSConfig
	}{
		{
			name: "missing key",
			cfg: SASLTLSConfig{
				TLSEnabled:    true,
				TLSClientCert: "/tmp/client.crt",
			},
		},
		{
			name: "missing cert",
			cfg: SASLTLSConfig{
				TLSEnabled:   true,
				TLSClientKey: "/tmp/client.key",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ConfigureSASLTLS(sarama.NewConfig(), tt.cfg)
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), "both tls_client_cert and tls_client_key must be provided") {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestConfigureSASLTLSConfiguresSCRAMSHA256(t *testing.T) {
	config := sarama.NewConfig()
	err := ConfigureSASLTLS(config, SASLTLSConfig{
		SASLEnabled:   true,
		SASLMechanism: "SCRAM-SHA-256",
		SASLUsername:  "alice",
		SASLPassword:  "secret",
	})
	if err != nil {
		t.Fatalf("ConfigureSASLTLS returned error: %v", err)
	}

	if !config.Net.SASL.Enable {
		t.Fatal("expected SASL to be enabled")
	}
	if config.Net.SASL.Mechanism != sarama.SASLTypeSCRAMSHA256 {
		t.Fatalf("unexpected mechanism: %v", config.Net.SASL.Mechanism)
	}
	if config.Net.SASL.SCRAMClientGeneratorFunc == nil {
		t.Fatal("expected SCRAM client generator")
	}
}

// Validate reads no files, so a target registry can check settings whose
// certificate paths exist only on the gateways that send.
func TestValidateChecksWithoutReadingFiles(t *testing.T) {
	valid := []SASLTLSConfig{
		{},
		{SASLEnabled: true},
		{SASLEnabled: true, SASLMechanism: "scram-sha-512"},
		{TLSEnabled: true, TLSCACert: "/nonexistent/ca.pem", TLSClientCert: "/nonexistent/c.pem", TLSClientKey: "/nonexistent/k.pem"},
		{TLSClientCert: "/nonexistent/c.pem"},
	}
	for _, cfg := range valid {
		if err := cfg.Validate(); err != nil {
			t.Errorf("Validate(%+v) = %v, want nil", cfg, err)
		}
	}
	invalid := []SASLTLSConfig{
		{SASLEnabled: true, SASLMechanism: "GSSAPI"},
		{TLSEnabled: true, TLSClientKey: "/nonexistent/k.pem"},
	}
	for _, cfg := range invalid {
		if err := cfg.Validate(); err == nil {
			t.Errorf("Validate(%+v) = nil, want an error", cfg)
		}
	}
}
