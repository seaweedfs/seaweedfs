package tests

import (
	"slices"
	"strings"
	"testing"
)

// commandFlags returns the flags of the named workload's first container.
func commandFlags(t *testing.T, documents []map[string]interface{}, kind, name string) []string {
	t.Helper()
	workload := findDocument(documents, kind, name)
	if workload == nil {
		t.Fatalf("no %s %s", kind, name)
	}
	var flags []string
	for _, part := range firstContainer(workload)["command"].([]interface{}) {
		for _, word := range strings.Fields(part.(string)) {
			if strings.HasPrefix(word, "-") {
				flags = append(flags, word)
			}
		}
	}
	return flags
}

// weed exits on a flag it does not define.
func TestNoFlagsWeedLacks(t *testing.T) {
	_, documents := render(t, "global.seaweedfs.enableSecurity=true", "sftp.enabled=true", "volume.pulseSeconds=5")
	for _, flag := range commandFlags(t, documents, "Deployment", "vector-test-seaweedfs-sftp") {
		if strings.HasPrefix(flag, "-cert.file") || strings.HasPrefix(flag, "-key.file") {
			t.Errorf("weed sftp has no %s", flag)
		}
	}
	for _, flag := range commandFlags(t, documents, "StatefulSet", "vector-test-seaweedfs-volume") {
		if strings.HasPrefix(flag, "-pulseSeconds") {
			t.Errorf("weed volume has no %s", flag)
		}
	}
}

func TestAllInOneRackAndDataCenter(t *testing.T) {
	for _, c := range []struct {
		name     string
		settings []string
		want     []string
	}{
		{"filer values", []string{"filer.rack=r1", "filer.dataCenter=d1"}, []string{"-dataCenter=d1", "-rack=r1"}},
		{"allInOne wins", []string{"filer.rack=r1", "filer.dataCenter=d1", "allInOne.rack=r2", "allInOne.dataCenter=d2"}, []string{"-dataCenter=d2", "-rack=r2"}},
		{"unset", nil, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, documents := render(t, append([]string{"allInOne.enabled=true"}, c.settings...)...)
			var got []string
			for _, flag := range commandFlags(t, documents, "Deployment", "vector-test-seaweedfs-all-in-one") {
				if strings.Contains(flag, "rack=") || strings.Contains(flag, "dataCenter=") {
					got = append(got, flag)
				}
			}
			if !slices.Equal(got, c.want) {
				t.Fatalf("got %q, want %q", got, c.want)
			}
		})
	}
}

// weed s3 serves the Iceberg catalog on its own default port unless the flag says otherwise.
func TestS3IcebergPortFlag(t *testing.T) {
	for _, c := range []struct {
		name     string
		settings []string
		want     string
	}{
		{"default", nil, "-port.iceberg=0"},
		{"null", []string{"s3.icebergPort=null"}, "-port.iceberg=0"},
		{"zero", []string{"s3.icebergPort=0"}, "-port.iceberg=0"},
		{"set", []string{"s3.icebergPort=8181"}, "-port.iceberg=8181"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, documents := render(t, append([]string{"s3.enabled=true"}, c.settings...)...)
			flags := commandFlags(t, documents, "Deployment", "vector-test-seaweedfs-s3")
			if !slices.Contains(flags, c.want) {
				t.Errorf("no %s in %q", c.want, flags)
			}
		})
	}
}
