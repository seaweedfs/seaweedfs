package volume_server_http_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/test/volume_server/matrix"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

func TestChunkManifestExpansionAndBypass(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	clusterHarness := framework.StartVolumeCluster(t, matrix.P1())
	conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress())
	defer conn.Close()

	const volumeID = uint32(102)
	framework.AllocateVolume(t, grpcClient, volumeID, "")

	client := framework.NewHTTPClient()

	chunkFID := framework.NewFileID(volumeID, 772005, 0x5E6F7081)
	chunkPayload := []byte("chunk-manifest-expanded-content")
	chunkUploadResp := framework.UploadBytes(t, client, clusterHarness.VolumeAdminURL(), chunkFID, chunkPayload)
	_ = framework.ReadAllAndClose(t, chunkUploadResp)
	if chunkUploadResp.StatusCode != http.StatusCreated {
		t.Fatalf("chunk upload expected 201, got %d", chunkUploadResp.StatusCode)
	}

	manifest := &operation.ChunkManifest{
		Name: "manifest.bin",
		Mime: "application/octet-stream",
		Size: int64(len(chunkPayload)),
		Chunks: []*operation.ChunkInfo{
			{
				Fid:    chunkFID,
				Offset: 0,
				Size:   int64(len(chunkPayload)),
			},
		},
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal chunk manifest: %v", err)
	}

	manifestFID := framework.NewFileID(volumeID, 772006, 0x6F708192)
	manifestUploadReq, err := http.NewRequest(http.MethodPost, clusterHarness.VolumeAdminURL()+"/"+manifestFID+"?cm=true", bytes.NewReader(manifestBytes))
	if err != nil {
		t.Fatalf("create manifest upload request: %v", err)
	}
	manifestUploadReq.Header.Set("Content-Type", "application/json")
	manifestUploadResp := framework.DoRequest(t, client, manifestUploadReq)
	_ = framework.ReadAllAndClose(t, manifestUploadResp)
	if manifestUploadResp.StatusCode != http.StatusCreated {
		t.Fatalf("manifest upload expected 201, got %d", manifestUploadResp.StatusCode)
	}

	expandedReadResp := framework.ReadBytes(t, client, clusterHarness.VolumeAdminURL(), manifestFID)
	expandedReadBody := framework.ReadAllAndClose(t, expandedReadResp)
	if expandedReadResp.StatusCode != http.StatusOK {
		t.Fatalf("manifest expanded read expected 200, got %d", expandedReadResp.StatusCode)
	}
	if string(expandedReadBody) != string(chunkPayload) {
		t.Fatalf("manifest expanded read mismatch: got %q want %q", string(expandedReadBody), string(chunkPayload))
	}
	if expandedReadResp.Header.Get("X-File-Store") != "chunked" {
		t.Fatalf("manifest expanded read expected X-File-Store=chunked, got %q", expandedReadResp.Header.Get("X-File-Store"))
	}

	bypassReadResp := framework.DoRequest(t, client, mustNewRequest(t, http.MethodGet, clusterHarness.VolumeAdminURL()+"/"+manifestFID+"?cm=false"))
	bypassReadBody := framework.ReadAllAndClose(t, bypassReadResp)
	if bypassReadResp.StatusCode != http.StatusOK {
		t.Fatalf("manifest bypass read expected 200, got %d", bypassReadResp.StatusCode)
	}
	if bypassReadResp.Header.Get("X-File-Store") != "" {
		t.Fatalf("manifest bypass read expected empty X-File-Store header, got %q", bypassReadResp.Header.Get("X-File-Store"))
	}

	var gotManifest operation.ChunkManifest
	if err = json.Unmarshal(bypassReadBody, &gotManifest); err != nil {
		t.Fatalf("manifest bypass read expected JSON payload, got decode error: %v body=%q", err, string(bypassReadBody))
	}
	if len(gotManifest.Chunks) != 1 || gotManifest.Chunks[0].Fid != chunkFID {
		t.Fatalf("manifest bypass read payload mismatch: %+v", gotManifest)
	}
}

// With jwt.signing.read set, the server reads a manifest's chunks with a token
// of its own, whether it holds the chunk or a peer does.
func TestChunkManifestReadWithReadJWT(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	profile := matrix.P3()
	clusterHarness := framework.StartMultiVolumeClusterAuto(t, profile, 2)
	client := framework.NewHTTPClient()
	// one volume on each server
	volumeIDs := []uint32{111, 112}
	for i, volumeID := range volumeIDs {
		conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress(i))
		defer conn.Close()
		framework.AllocateVolume(t, grpcClient, volumeID, "")
		if !framework.WaitForMasterReplicaCount(t, client, clusterHarness.MasterURL(), volumeID, 1, 10*time.Second) {
			t.Fatalf("master did not report volume %d within deadline", volumeID)
		}
	}

	upload := func(server int, fid, query string, body []byte) {
		genJwt := security.GenJwtForVolumeServer
		if query != "" {
			genJwt = security.GenJwtForChunkManifest
		}
		req := newUploadRequest(t, clusterHarness.VolumeAdminURL(server)+"/"+fid+query, body)
		req.Header.Set("Authorization", "Bearer "+string(genJwt(security.SigningKey(profile.JWTSigningKey), 60, fid)))
		resp := framework.DoRequest(t, client, req)
		answer := framework.ReadAllAndClose(t, resp)
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("upload %s: %d %s", fid, resp.StatusCode, answer)
		}
	}
	localFID := framework.NewFileID(volumeIDs[0], 772011, 0x5E6F7081)
	peerFID := framework.NewFileID(volumeIDs[1], 772012, 0x6F708192)
	upload(0, localFID, "", []byte("held here, "))
	upload(1, peerFID, "", []byte("held by a peer"))
	manifestBytes, err := json.Marshal(&operation.ChunkManifest{
		Name: "manifest.bin",
		Size: 25,
		Chunks: []*operation.ChunkInfo{
			{Fid: localFID, Offset: 0, Size: 11},
			{Fid: peerFID, Offset: 11, Size: 14},
		},
	})
	if err != nil {
		t.Fatalf("marshal chunk manifest: %v", err)
	}
	manifestFID := framework.NewFileID(volumeIDs[0], 772013, 0x708192A3)
	upload(0, manifestFID, "?cm=true", manifestBytes)

	req := mustNewRequest(t, http.MethodGet, clusterHarness.VolumeAdminURL(0)+"/"+manifestFID)
	req.Header.Set("Authorization", "Bearer "+string(security.GenJwtForVolumeServer(security.SigningKey(profile.JWTReadKey), 60, manifestFID)))
	resp := framework.DoRequest(t, client, req)
	body := framework.ReadAllAndClose(t, resp)
	if resp.StatusCode != http.StatusOK || string(body) != "held here, held by a peer" {
		t.Fatalf("manifest read = %d %q", resp.StatusCode, body)
	}
}

func TestChunkManifestDeleteRemovesChildChunks(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	clusterHarness := framework.StartVolumeCluster(t, matrix.P1())
	conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress())
	defer conn.Close()

	const volumeID = uint32(104)
	framework.AllocateVolume(t, grpcClient, volumeID, "")

	client := framework.NewHTTPClient()

	chunkFID := framework.NewFileID(volumeID, 772008, 0x8192A3B4)
	chunkPayload := []byte("chunk-manifest-delete-content")
	chunkUploadResp := framework.UploadBytes(t, client, clusterHarness.VolumeAdminURL(), chunkFID, chunkPayload)
	_ = framework.ReadAllAndClose(t, chunkUploadResp)
	if chunkUploadResp.StatusCode != http.StatusCreated {
		t.Fatalf("chunk upload expected 201, got %d", chunkUploadResp.StatusCode)
	}

	manifest := &operation.ChunkManifest{
		Name: "manifest-delete.bin",
		Mime: "application/octet-stream",
		Size: int64(len(chunkPayload)),
		Chunks: []*operation.ChunkInfo{
			{
				Fid:    chunkFID,
				Offset: 0,
				Size:   int64(len(chunkPayload)),
			},
		},
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal chunk manifest: %v", err)
	}

	manifestFID := framework.NewFileID(volumeID, 772009, 0x92A3B4C5)
	manifestUploadReq, err := http.NewRequest(http.MethodPost, clusterHarness.VolumeAdminURL()+"/"+manifestFID+"?cm=true", bytes.NewReader(manifestBytes))
	if err != nil {
		t.Fatalf("create manifest upload request: %v", err)
	}
	manifestUploadReq.Header.Set("Content-Type", "application/json")
	manifestUploadResp := framework.DoRequest(t, client, manifestUploadReq)
	_ = framework.ReadAllAndClose(t, manifestUploadResp)
	if manifestUploadResp.StatusCode != http.StatusCreated {
		t.Fatalf("manifest upload expected 201, got %d", manifestUploadResp.StatusCode)
	}

	// Deleting the manifest looks its chunks up on the master, which learns
	// about the hand-allocated volume only from a later heartbeat.
	if !framework.WaitForMasterReplicaCount(t, client, clusterHarness.MasterURL(), volumeID, 1, 10*time.Second) {
		t.Fatalf("master did not report volume %d within deadline", volumeID)
	}

	deleteResp := framework.DoRequest(t, client, mustNewRequest(t, http.MethodDelete, clusterHarness.VolumeAdminURL()+"/"+manifestFID))
	deleteBody := framework.ReadAllAndClose(t, deleteResp)
	if deleteResp.StatusCode != http.StatusAccepted {
		t.Fatalf("manifest delete expected 202, got %d: %s", deleteResp.StatusCode, deleteBody)
	}
	var deleteResult map[string]int64
	if err = json.Unmarshal(deleteBody, &deleteResult); err != nil {
		t.Fatalf("decode manifest delete response: %v body=%q", err, string(deleteBody))
	}
	if deleteResult["size"] != int64(len(chunkPayload)) {
		t.Fatalf("manifest delete expected size=%d, got %d", len(chunkPayload), deleteResult["size"])
	}

	manifestReadAfterDelete := framework.ReadBytes(t, client, clusterHarness.VolumeAdminURL(), manifestFID)
	_ = framework.ReadAllAndClose(t, manifestReadAfterDelete)
	if manifestReadAfterDelete.StatusCode != http.StatusNotFound {
		t.Fatalf("manifest read after delete expected 404, got %d", manifestReadAfterDelete.StatusCode)
	}

	chunkReadAfterDelete := framework.ReadBytes(t, client, clusterHarness.VolumeAdminURL(), chunkFID)
	_ = framework.ReadAllAndClose(t, chunkReadAfterDelete)
	if chunkReadAfterDelete.StatusCode != http.StatusNotFound {
		t.Fatalf("chunk read after manifest delete expected 404, got %d", chunkReadAfterDelete.StatusCode)
	}
}

func TestChunkManifestDeleteFailsWhenChildDeletionFails(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	clusterHarness := framework.StartVolumeCluster(t, matrix.P1())
	conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress())
	defer conn.Close()

	const volumeID = uint32(105)
	framework.AllocateVolume(t, grpcClient, volumeID, "")

	client := framework.NewHTTPClient()
	manifest := &operation.ChunkManifest{
		Name: "manifest-delete-failure.bin",
		Mime: "application/octet-stream",
		Size: 1,
		Chunks: []*operation.ChunkInfo{
			{
				Fid:    "not-a-valid-fid",
				Offset: 0,
				Size:   1,
			},
		},
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal chunk manifest: %v", err)
	}

	manifestFID := framework.NewFileID(volumeID, 772010, 0xA3B4C5D6)
	manifestUploadReq, err := http.NewRequest(http.MethodPost, clusterHarness.VolumeAdminURL()+"/"+manifestFID+"?cm=true", bytes.NewReader(manifestBytes))
	if err != nil {
		t.Fatalf("create manifest upload request: %v", err)
	}
	manifestUploadReq.Header.Set("Content-Type", "application/json")
	manifestUploadResp := framework.DoRequest(t, client, manifestUploadReq)
	_ = framework.ReadAllAndClose(t, manifestUploadResp)
	if manifestUploadResp.StatusCode != http.StatusCreated {
		t.Fatalf("manifest upload expected 201, got %d", manifestUploadResp.StatusCode)
	}

	deleteResp := framework.DoRequest(t, client, mustNewRequest(t, http.MethodDelete, clusterHarness.VolumeAdminURL()+"/"+manifestFID))
	deleteBody := framework.ReadAllAndClose(t, deleteResp)
	if deleteResp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("manifest delete with invalid child fid expected 500, got %d body=%q", deleteResp.StatusCode, string(deleteBody))
	}

	manifestBypassRead := framework.DoRequest(t, client, mustNewRequest(t, http.MethodGet, clusterHarness.VolumeAdminURL()+"/"+manifestFID+"?cm=false"))
	manifestBypassBody := framework.ReadAllAndClose(t, manifestBypassRead)
	if manifestBypassRead.StatusCode != http.StatusOK {
		t.Fatalf("manifest bypass read after failed delete expected 200, got %d", manifestBypassRead.StatusCode)
	}
	var gotManifest operation.ChunkManifest
	if err = json.Unmarshal(manifestBypassBody, &gotManifest); err != nil {
		t.Fatalf("manifest bypass read expected JSON payload, got decode error: %v body=%q", err, string(manifestBypassBody))
	}
	if len(gotManifest.Chunks) != 1 || gotManifest.Chunks[0].Fid != "not-a-valid-fid" {
		t.Fatalf("manifest payload mismatch after failed delete: %+v", gotManifest)
	}
}
