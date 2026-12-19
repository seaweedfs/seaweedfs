package gcp

import (
	"bytes"
	"context"
	"crypto/rand"
	"net"
	"regexp"
	"sync"
	"testing"

	kms "cloud.google.com/go/kms/apiv1"
	"cloud.google.com/go/kms/apiv1/kmspb"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	seaweedkms "github.com/seaweedfs/seaweedfs/weed/kms"
)

// The names each method's HTTP binding takes: Encrypt cryptoKeys/** (a key or a key
// version), Decrypt cryptoKeys/* (a key only).
var (
	encryptName = regexp.MustCompile(`^projects/[^/]+/locations/[^/]+/keyRings/[^/]+/cryptoKeys/[^/]+(/cryptoKeyVersions/[^/]+)?$`)
	decryptName = regexp.MustCompile(`^projects/[^/]+/locations/[^/]+/keyRings/[^/]+/cryptoKeys/[^/]+$`)
)

type wrapped struct {
	key       string
	plaintext []byte
	aad       []byte
}

// fakeCloudKMS holds what Encrypt returned, and decrypts only the exact ciphertext under
// the key and AAD it was encrypted with, as Cloud KMS does.
type fakeCloudKMS struct {
	kmspb.UnimplementedKeyManagementServiceServer
	mu      sync.Mutex
	wrapped map[string]wrapped
}

func (f *fakeCloudKMS) Encrypt(_ context.Context, req *kmspb.EncryptRequest) (*kmspb.EncryptResponse, error) {
	m := encryptName.FindStringSubmatch(req.Name)
	if m == nil {
		return nil, status.Errorf(codes.InvalidArgument, "Resource name [%s] does not match any known resource name pattern.", req.Name)
	}
	key, version := req.Name, req.Name+"/cryptoKeyVersions/1"
	if m[1] != "" {
		key, version = req.Name[:len(req.Name)-len(m[1])], req.Name
	}
	// Binary, as Cloud KMS ciphertext is, and never valid UTF-8.
	ciphertext := make([]byte, 113)
	rand.Read(ciphertext)
	ciphertext[0] = 0xff
	f.mu.Lock()
	defer f.mu.Unlock()
	f.wrapped[string(ciphertext)] = wrapped{key: key, plaintext: req.Plaintext, aad: req.AdditionalAuthenticatedData}
	return &kmspb.EncryptResponse{Name: version, Ciphertext: ciphertext}, nil
}

func (f *fakeCloudKMS) Decrypt(_ context.Context, req *kmspb.DecryptRequest) (*kmspb.DecryptResponse, error) {
	if !decryptName.MatchString(req.Name) {
		return nil, status.Errorf(codes.InvalidArgument, "Resource name [%s] does not match any known resource name pattern.", req.Name)
	}
	f.mu.Lock()
	w, ok := f.wrapped[string(req.Ciphertext)]
	f.mu.Unlock()
	if !ok || w.key != req.Name || !bytes.Equal(w.aad, req.AdditionalAuthenticatedData) {
		return nil, status.Error(codes.InvalidArgument, "Decryption failed: the ciphertext is invalid.")
	}
	return &kmspb.DecryptResponse{Plaintext: w.plaintext}, nil
}

func newFakeCloudKMSProvider(t *testing.T) *GCPKMSProvider {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	kmspb.RegisterKeyManagementServiceServer(server, &fakeCloudKMS{wrapped: map[string]wrapped{}})
	go server.Serve(ln)
	t.Cleanup(server.Stop)

	client, err := kms.NewKeyManagementClient(context.Background(),
		option.WithEndpoint(ln.Addr().String()),
		option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return &GCPKMSProvider{client: client, projectID: "p"}
}

func TestDataKeyRoundTrip(t *testing.T) {
	p := newFakeCloudKMSProvider(t)
	const key = "projects/p/locations/us-east1/keyRings/r/cryptoKeys/k"
	ctx := context.Background()

	for _, tc := range []struct {
		name              string
		keyID             string
		encryptionContext map[string]string
	}{
		{"no context", key, nil},
		{"one pair", key, map[string]string{"aws:s3:arn": "arn:aws:s3:::bucket/object"}},
		{"several pairs", key, map[string]string{"aws:s3:arn": "arn:aws:s3:::bucket/object", "department": "finance", "project": "alpha", "team": "storage", "tier": "gold"}},
		{"key version", key + "/cryptoKeyVersions/1", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Several rounds, so a context whose AAD order depended on map iteration would fail.
			for i := 0; i < 20; i++ {
				gen, err := p.GenerateDataKey(ctx, &seaweedkms.GenerateDataKeyRequest{KeyID: tc.keyID, KeySpec: seaweedkms.KeySpecAES256, EncryptionContext: tc.encryptionContext})
				if err != nil {
					t.Fatalf("GenerateDataKey: %v", err)
				}
				if gen.KeyID != key {
					t.Fatalf("GenerateDataKey KeyID = %s, want %s", gen.KeyID, key)
				}
				dec, err := p.Decrypt(ctx, &seaweedkms.DecryptRequest{CiphertextBlob: gen.CiphertextBlob, EncryptionContext: tc.encryptionContext})
				if err != nil {
					t.Fatalf("round %d: Decrypt: %v", i, err)
				}
				if !bytes.Equal(dec.Plaintext, gen.Plaintext) {
					t.Fatalf("round %d: Decrypt gave a different data key", i)
				}
				if dec.KeyID != gen.KeyID {
					t.Fatalf("Decrypt KeyID = %s, GenerateDataKey KeyID = %s", dec.KeyID, gen.KeyID)
				}
			}
		})
	}
}
