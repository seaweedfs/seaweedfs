package kafka

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"

	"github.com/IBM/sarama"
	"github.com/seaweedfs/seaweedfs/weed/security/certreload"
	"github.com/xdg-go/scram"
)

// SASLTLSConfig holds SASL and TLS configuration for Kafka connections.
type SASLTLSConfig struct {
	SASLEnabled   bool
	SASLMechanism string
	SASLUsername  string
	SASLPassword  string

	TLSEnabled            bool
	TLSCACert             string
	TLSClientCert         string
	TLSClientKey          string
	TLSInsecureSkipVerify bool
}

// Validate checks the settings that need no files: a known SASL mechanism and a
// client certificate given together with its key.
func (st SASLTLSConfig) Validate() error {
	if st.SASLEnabled {
		if _, _, err := saslMechanism(st.SASLMechanism); err != nil {
			return err
		}
	}
	if st.TLSEnabled && (st.TLSClientCert == "") != (st.TLSClientKey == "") {
		return fmt.Errorf("both tls_client_cert and tls_client_key must be provided for mTLS, or neither")
	}
	return nil
}

func saslMechanism(name string) (sarama.SASLMechanism, func() sarama.SCRAMClient, error) {
	switch mechanism := strings.ToUpper(name); mechanism {
	case "PLAIN", "":
		return sarama.SASLTypePlaintext, nil, nil
	case "SCRAM-SHA-256":
		return sarama.SASLTypeSCRAMSHA256, func() sarama.SCRAMClient {
			return &scramClient{HashGeneratorFcn: scram.SHA256}
		}, nil
	case "SCRAM-SHA-512":
		return sarama.SASLTypeSCRAMSHA512, func() sarama.SCRAMClient {
			return &scramClient{HashGeneratorFcn: scram.SHA512}
		}, nil
	default:
		return "", nil, fmt.Errorf("unsupported SASL mechanism: %s", mechanism)
	}
}

// ConfigureSASLTLS applies SASL and TLS settings to a sarama config.
func ConfigureSASLTLS(config *sarama.Config, st SASLTLSConfig) error {
	if err := st.Validate(); err != nil {
		return err
	}
	if st.SASLEnabled {
		config.Net.SASL.Enable = true
		config.Net.SASL.User = st.SASLUsername
		config.Net.SASL.Password = st.SASLPassword
		config.Net.SASL.Mechanism, config.Net.SASL.SCRAMClientGeneratorFunc, _ = saslMechanism(st.SASLMechanism)
	}

	if st.TLSEnabled {
		tlsConfig := &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: st.TLSInsecureSkipVerify,
		}

		if st.TLSCACert != "" {
			caCert, err := os.ReadFile(st.TLSCACert)
			if err != nil {
				return fmt.Errorf("failed to read CA certificate: %w", err)
			}
			caCertPool := x509.NewCertPool()
			if !caCertPool.AppendCertsFromPEM(caCert) {
				return fmt.Errorf("failed to parse CA certificate")
			}
			tlsConfig.RootCAs = caCertPool
		}

		if st.TLSClientCert != "" && st.TLSClientKey != "" {
			getClientCert, err := certreload.ClientCertificateFromFiles(st.TLSClientCert, st.TLSClientKey)
			if err != nil {
				return fmt.Errorf("failed to load client certificate/key: %w", err)
			}
			tlsConfig.GetClientCertificate = getClientCert
		}

		config.Net.TLS.Enable = true
		config.Net.TLS.Config = tlsConfig
	}

	return nil
}

// scramClient implements the sarama.SCRAMClient interface.
type scramClient struct {
	*scram.ClientConversation
	scram.HashGeneratorFcn
}

func (c *scramClient) Begin(userName, password, authzID string) (err error) {
	client, err := c.HashGeneratorFcn.NewClient(userName, password, authzID)
	if err != nil {
		return err
	}
	c.ClientConversation = client.NewConversation()
	return nil
}

func (c *scramClient) Step(challenge string) (string, error) {
	return c.ClientConversation.Step(challenge)
}

func (c *scramClient) Done() bool {
	return c.ClientConversation.Done()
}
