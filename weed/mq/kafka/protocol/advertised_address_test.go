package protocol

import "testing"

func TestGetAdvertisedAddress(t *testing.T) {
	for _, tc := range []struct {
		env, gateway, host string
		port               int
	}{
		{"", "", "localhost", 9093},
		{"", "10.0.0.1:19092", "10.0.0.1", 19092},
		{"", "0.0.0.0:19092", "localhost", 19092},
		// `weed mq.kafka.gateway` always sets the variable from -ip
		{"kafka.example.com", "0.0.0.0:19092", "kafka.example.com", 19092},
		{"kafka.example.com", "[::]:19092", "kafka.example.com", 19092},
		{"kafka.example.com", "", "kafka.example.com", 9093},
		{"::1", "[::1]:19092", "::1", 19092},
	} {
		t.Setenv("KAFKA_ADVERTISED_HOST", tc.env)
		host, port := (&Handler{}).GetAdvertisedAddress(tc.gateway)
		if host != tc.host || port != tc.port {
			t.Errorf("env %q, gateway %q: got %s:%d, want %s:%d", tc.env, tc.gateway, host, port, tc.host, tc.port)
		}
	}
}
