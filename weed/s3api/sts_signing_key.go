package s3api

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	stsSigningKeyDir  = "/etc/iam"
	stsSigningKeyName = "sts_signing_key"
	stsSigningKeySize = 32
)

var stsSigningKeyRetryInterval = time.Second

// defaultSTSSigningKey returns the key of the sessions when the IAM config has
// none, and what it is: filerKey, which is jwt.filer_signing.key, else the SSE-S3
// key, else one that the filer keeps for all gateways. The last is for
// keepOnFiler, or a filerKey that is too short for sessions.
func defaultSTSSigningKey(filerKey []byte, filerAddress func() string, keepOnFiler bool) (key []byte, source string, err error) {
	if len(filerKey) >= sts.MinSigningKeyLength {
		return filerKey, "jwt.filer_signing.key", nil
	}
	if key = GetSSES3KeyManager().GetMasterKey(); len(key) > 0 {
		return key, "the SSE-S3 key", nil
	}
	missing := "no signing key found for STS service"
	if len(filerKey) > 0 {
		missing = fmt.Sprintf("jwt.filer_signing.key has %d characters, but STS sessions need a key of at least %d", len(filerKey), sts.MinSigningKeyLength)
	} else if !keepOnFiler {
		return nil, "", errors.New(missing + "; please provide 'signingKey' in IAM config, configure 'jwt.filer_signing.key' in security.toml, or ensure SSE-S3 is initialized")
	}
	path := stsSigningKeyDir + "/" + stsSigningKeyName
	if key, err = loadOrCreateSTSSigningKey(filerAddress()); err != nil {
		return nil, "", fmt.Errorf("%s, and none could be kept on the filer at %s: %w", missing, path, err)
	}
	return key, "the key at " + path + " on the filer", nil
}

// loadOrCreateSTSSigningKey returns the STS signing key kept on the filer,
// creating it on first use, so every gateway sharing the filer signs and
// validates session tokens with the same key. It refuses when an SSE-S3 key
// is configured or kept on the filer, since gateways that load it sign with it.
func loadOrCreateSTSSigningKey(filerAddress string) (key []byte, err error) {
	v := util.GetViper()
	if v.GetString(sseS3KEKConfigKey) != "" || v.GetString(sseS3KeyConfigKey) != "" {
		return nil, fmt.Errorf("the SSE-S3 key set by %s or %s was not loaded", sseS3KEKConfigKey, sseS3KeyConfigKey)
	}
	grpcDialOption := security.LoadClientTLS(v, "grpc.client")
	err = pb.WithGrpcFilerClient(false, 0, pb.ServerAddress(filerAddress), grpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, kekErr := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: SSES3KEKDirectory, Name: SSES3KEKFileName})
		if kekErr == nil {
			return fmt.Errorf("the SSE-S3 KEK at %s exists on the filer but was not loaded", defaultKEKPath)
		}
		if !errors.Is(kekErr, filer_pb.ErrNotFound) {
			return kekErr
		}
		stored, readErr := filer.ReadInsideFiler(ctx, client, stsSigningKeyDir, stsSigningKeyName)
		if readErr == nil && len(stored) > 0 {
			key = stored
			return nil
		}
		if readErr != nil && !errors.Is(readErr, filer_pb.ErrNotFound) {
			return readErr
		}
		fresh := make([]byte, stsSigningKeySize)
		if _, randErr := rand.Read(fresh); randErr != nil {
			return randErr
		}
		now := time.Now().Unix()
		createErr := filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
			Directory: stsSigningKeyDir,
			OExcl:     true,
			Entry: &filer_pb.Entry{
				Name: stsSigningKeyName,
				Attributes: &filer_pb.FuseAttributes{
					Mtime:    now,
					Crtime:   now,
					FileMode: uint32(0600),
					FileSize: stsSigningKeySize,
				},
				Content: fresh,
			},
		})
		if createErr == nil {
			key = fresh
			return nil
		}
		if !errors.Is(createErr, filer_pb.ErrEntryAlreadyExists) {
			return createErr
		}
		// Another gateway created it first; with per-filer stores it can
		// reach this filer a little after the create was refused.
		for {
			stored, readErr = filer.ReadInsideFiler(ctx, client, stsSigningKeyDir, stsSigningKeyName)
			if readErr == nil && len(stored) > 0 {
				key = stored
				return nil
			}
			if readErr != nil && !errors.Is(readErr, filer_pb.ErrNotFound) {
				return readErr
			}
			select {
			case <-ctx.Done():
				return createErr
			case <-time.After(stsSigningKeyRetryInterval):
			}
		}
	})
	return key, err
}
