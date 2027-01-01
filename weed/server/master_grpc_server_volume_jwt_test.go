package weed_server

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

// A token looked up for a file id, over gRPC or /dir/lookup, must pass the
// volume server's check for that file, a file id with a "_<delta>" suffix
// included.
func TestLookupVolumeTokenAuthorizesTheFileId(t *testing.T) {
	ms := newLeaderMaster()
	ms.guard = security.NewGuard(nil, "write-key", 10, "", 0, "", "")
	node := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "node1", map[string]uint32{"": 10})
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{Id: 7, Size: 100}}, node)

	for _, fileId := range []string{"7,01637037d6", "7,01637037d6_1"} {
		resp, err := ms.LookupVolume(context.Background(), &master_pb.LookupVolumeRequest{VolumeOrFileIds: []string{fileId}})
		if err != nil {
			t.Fatalf("lookup %s: %v", fileId, err)
		}
		if len(resp.VolumeIdLocations) != 1 || resp.VolumeIdLocations[0].Auth == "" {
			t.Fatalf("lookup %s answer = %+v, want one location with a token", fileId, resp.VolumeIdLocations)
		}
		if !volumeAccepts(resp.VolumeIdLocations[0].Auth, fileId) {
			t.Errorf("the volume server refuses the gRPC token looked up for %s", fileId)
		}

		w := httptest.NewRecorder()
		ms.maybeAddJwtAuthorization(w, fileId, true, false)
		if token := strings.TrimPrefix(w.Header().Get("Authorization"), security.BearerPrefix); !volumeAccepts(token, fileId) {
			t.Errorf("the volume server refuses the /dir/lookup token for %s", fileId)
		}
	}
}

// The token of an assignment passes for the file ids that were asked for and not
// for the ones after them.
func TestVolumeTokenHoldsForTheAssignedFileIds(t *testing.T) {
	const fid = "7,01637037d6"
	ms := newLeaderMaster()
	ms.guard = security.NewGuard(nil, "write-key", 10, "", 0, "", "")
	node := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "node1", map[string]uint32{"": 10})
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{Id: 7, Size: 100}}, node)

	assign := func(count uint64) (string, string) {
		resp, err := ms.Assign(context.Background(), &master_pb.AssignRequest{Count: count, WritableVolumeCount: 1, ExpectedDataSize: 1})
		if err != nil || resp.Auth == "" {
			t.Fatalf("assign %d: %+v, %v", count, resp, err)
		}
		return resp.Fid, resp.Auth
	}
	dirAssign := func(count string) (string, string) {
		w := httptest.NewRecorder()
		ms.dirAssignHandler(w, httptest.NewRequest("GET", "/dir/assign?writableVolumeCount=1&dataSize=1&count="+count, nil))
		var result operation.AssignResult
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || result.Fid == "" {
			t.Fatalf("dir assign %s: %s, %v", count, w.Body, err)
		}
		return result.Fid, strings.TrimPrefix(w.Header().Get("Authorization"), security.BearerPrefix)
	}
	check := func(name, token, fileId string, want bool) {
		t.Helper()
		if got := volumeAccepts(token, fileId); got != want {
			t.Errorf("%s token for %s: accepted %v, want %v", name, fileId, got, want)
		}
	}
	for _, one := range []func() (string, string){func() (string, string) { return assign(1) }, func() (string, string) { return dirAssign("1") }} {
		fid, token := one()
		check("one", token, fid, true)
		check("one", token, fid+"_0", true)
		check("one", token, fid+"_1", false)
		check("one", token, fid+"_9223372036854775807", false)
		check("one", token, fid+"_x", false)
	}
	for _, three := range []func() (string, string){func() (string, string) { return assign(3) }, func() (string, string) { return dirAssign("3") }} {
		fid, token := three()
		check("three", token, fid, true)
		check("three", token, fid+"_2", true)
		check("three", token, fid+"_3", false)
	}

	lookup := string(ms.writeJwt(fid+"_2", false))
	check("lookup", lookup, fid+"_2", true)
	check("lookup", lookup, fid+"_3", false)
	// Volume servers of older versions compare with the first file id.
	claims := &security.SeaweedFileIdClaims{}
	if _, err := security.DecodeJwt(security.SigningKey("write-key"), security.EncodedJwt(lookup), claims); err != nil || claims.Fid != fid {
		t.Errorf("lookup token names %q, want %q (%v)", claims.Fid, fid, err)
	}

	// Masters and filers of older versions sign only the first file id.
	uncounted := expirySignedToken(t, security.SigningKey("write-key"), fid, time.Now().Add(time.Minute))
	check("uncounted", uncounted, fid, true)
	check("uncounted", uncounted, fid+"_4294967294", true)
	check("uncounted", uncounted, fid+"_4294967295", false)
}

func volumeAccepts(token, fileId string) bool {
	vid, fid, _ := strings.Cut(fileId, ",")
	r := httptest.NewRequest("DELETE", "/"+fileId, nil)
	r.Header.Set("Authorization", security.BearerPrefix+token)
	return (&VolumeServer{}).checkJwtAuthorizationWithKey(r, vid, fid, security.SigningKey("write-key"), nil)
}
