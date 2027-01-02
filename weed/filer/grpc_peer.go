package filer

import (
	"context"
	"errors"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"google.golang.org/grpc"
)

func (f *Filer) peerCallContext(ctx context.Context) context.Context {
	if f != nil && f.PeerContext != nil {
		return f.PeerContext(ctx)
	}
	return ctx
}

func (f *Filer) peerSubscriptionContext(ctx context.Context) context.Context {
	if f != nil && f.PeerSubscriptionContext != nil {
		return f.PeerSubscriptionContext(ctx)
	}
	if f != nil && f.PeerContext != nil {
		return f.PeerContext(ctx)
	}
	return security.WithMetadataSubscriptionCredentials(ctx, nil)
}

// ErrPeerUnproven is for a filer that the master lists but that did not prove to
// have the signing key: anyone who reaches the master can register an address.
var ErrPeerUnproven = errors.New("no proof that it has the signing key, which filers of an older version do not give")

// ReadPeerConfiguration asks peer, which client calls, for its configuration. With
// ErrPeerUnproven it returns what peer answered, and nothing of peer's metadata
// may be taken.
func (f *Filer) ReadPeerConfiguration(ctx context.Context, client filer_pb.SeaweedFilerClient, peer pb.ServerAddress) (*filer_pb.GetFilerConfigurationResponse, error) {
	req, keys := &filer_pb.GetFilerConfigurationRequest{}, f.peerProofKeys()
	if len(keys) > 0 {
		req.Challenge = security.NewPeerChallenge()
	}
	resp, err := client.GetFilerConfiguration(f.peerCallContext(ctx), req)
	if err != nil {
		return nil, err
	}
	if len(keys) > 0 && !security.IsPeerProven(resp.Proofs, req.Challenge, peer.ToGrpcAddress(), keys...) {
		return resp, fmt.Errorf("filer %s: %w", peer, ErrPeerUnproven)
	}
	return resp, nil
}

// CheckPeerProof is ReadPeerConfiguration for a caller that only needs to know
// whether it may take metadata from peer.
func (f *Filer) CheckPeerProof(ctx context.Context, client filer_pb.SeaweedFilerClient, peer pb.ServerAddress) error {
	if len(f.peerProofKeys()) == 0 {
		return nil
	}
	_, err := f.ReadPeerConfiguration(ctx, client, peer)
	return err
}

func (f *Filer) peerProofKeys() []security.SigningKey {
	if f == nil || f.PeerProofKeys == nil {
		return nil
	}
	return f.PeerProofKeys()
}

// A metadata stream can fetch many log chunks over its lifetime. Resolve the
// credential for each volume lookup, rather than retaining the stream's token.
type peerLookupClient struct {
	filer_pb.SeaweedFilerClient
	peerContext func(context.Context) context.Context
}

func (c peerLookupClient) LookupVolume(ctx context.Context, req *filer_pb.LookupVolumeRequest, opts ...grpc.CallOption) (*filer_pb.LookupVolumeResponse, error) {
	return c.SeaweedFilerClient.LookupVolume(c.peerContext(ctx), req, opts...)
}
