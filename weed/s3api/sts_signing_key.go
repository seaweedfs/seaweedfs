package s3api

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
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

// loadOrCreateSTSSigningKey returns the STS signing key kept on the filer,
// creating it on first use, so every gateway sharing the filer signs and
// validates session tokens with the same key.
func loadOrCreateSTSSigningKey(filerAddress string) (key []byte, err error) {
	grpcDialOption := security.LoadClientTLS(util.GetViper(), "grpc.client")
	err = pb.WithGrpcFilerClient(false, 0, pb.ServerAddress(filerAddress), grpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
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
