package netguard

import (
	"net"
	"testing"
)

func TestCheckIPByPolicy(t *testing.T) {
	cases := []struct {
		ip                     string
		public, private, local bool
	}{
		{"8.8.8.8", true, true, true},
		{"10.1.2.3", false, true, true},
		{"100.64.0.1", false, true, true},
		{"127.0.0.1", false, false, true},
		{"::1", false, false, true},
		{"169.254.169.254", false, false, false},
		{"169.254.1.1", false, false, false},
		{"fe80::1", false, false, false},
		{"0.0.0.0", false, false, false},
		{"64:ff9b::a9fe:a9fe", false, false, false},
		{"fd00:ec2::254", false, false, false},
		{"fd00::1", false, true, true},
		{"100.100.100.200", false, false, false},
		{"64:ff9b::6464:64c8", false, false, false},
	}
	for _, c := range cases {
		ip := net.ParseIP(c.ip)
		for policy, want := range map[Policy]bool{Public: c.public, Private: c.private, Local: c.local} {
			if got := CheckIP("e", ip, policy) == nil; got != want {
				t.Errorf("%s under policy %d: allowed %v, want %v", c.ip, policy, got, want)
			}
		}
	}
}

func TestIsMetadataHost(t *testing.T) {
	cases := []struct {
		host string
		want bool
	}{
		{"metadata.google.internal", true},
		{"metadata.google.internal.", true},
		{"METADATA.GOOGLE.INTERNAL", true},
		{"METADATA.GOOGLE.INTERNAL.", true},
		{"metadata", true},
		{"metadata.", true},
		{"Metadata.", true},
		{"metadata.google.internal..", false},
		{"example.com", false},
		{"example.com.", false},
		{"not-metadata", false},
		{"metadata.example.com", false},
		{"", false},
		{".", false},
	}
	for _, c := range cases {
		if got := IsMetadataHost(c.host); got != c.want {
			t.Errorf("IsMetadataHost(%q) = %v, want %v", c.host, got, c.want)
		}
	}
}
