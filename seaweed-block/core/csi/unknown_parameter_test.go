package csi

import (
	"context"
	"strings"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A typing error in a StorageClass must not make another volume than the one
// that was asked for: "replicationfactor: 3" is not a volume with one replica.
func TestCreateVolumeRefusesAParameterThatNothingReads(t *testing.T) {
	type parameter struct {
		key, value string
		want       codes.Code
	}
	parameters := []parameter{
		{"replicationfactor", "3", codes.InvalidArgument},
		{"Protocol", "nvme", codes.InvalidArgument},
		{"mkfs-options", "-m bigtime=0", codes.InvalidArgument},
		{"replicationFactor", "3", codes.OK},
		{"protocol", "nvme", codes.OK},
		{"frontendProtocol", "nvme", codes.OK},
		{"stage2_multipath", "false", codes.OK},
		{storageClassProtocolParameter, "nvme", codes.OK},
		{storageClassMkfsOptionsParameter, "-m bigtime=0", codes.OK},
		{"csi.storage.k8s.io/pv/name", "pv-1", codes.OK},
		{"fsType", "xfs", codes.OK}, // the provisioner reads it in any case, and hands it on
	}
	for _, of := range []string{"Provisioner", "ControllerPublish", "NodeStage", "NodePublish"} {
		parameters = append(parameters, parameter{"csi" + of + "SecretName", "chap", codes.OK}, parameter{"csi" + of + "SecretNamespace", "default", codes.OK})
	}
	for _, tc := range parameters {
		t.Run(tc.key, func(t *testing.T) {
			provisioner := &stubProvisioner{}
			_, err := NewControllerServerWithProvisioner(&stubLookup{}, provisioner).CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
				Name:               "v1",
				CapacityRange:      &csipb.CapacityRange{RequiredBytes: 1 << 30},
				VolumeCapabilities: []*csipb.VolumeCapability{testVolumeCapability()},
				Parameters:         map[string]string{tc.key: tc.value},
			})
			if status.Code(err) != tc.want {
				t.Fatalf("err=%v, want %v", err, tc.want)
			}
			if err != nil && (len(provisioner.calls) != 0 || !strings.Contains(err.Error(), `"`+tc.key+`"`) || !strings.Contains(err.Error(), "replicationFactor")) {
				t.Fatalf("provisioner calls=%v, err=%v, want no call and an error that names the parameter and the ones there are", provisioner.calls, err)
			}
		})
	}
}
