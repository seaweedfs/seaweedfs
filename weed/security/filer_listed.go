package security

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/util/http/client"
	"google.golang.org/grpc/metadata"
)

// listedFilers has a listedFiler for each filer that the master, or another
// filer, named to this process. It is found by gRPC and by HTTP address.
var listedFilers sync.Map

type listedFiler struct {
	grpcAddress string
	// signed is the last authorization and what was sent instead of it: a client
	// makes the same token for all calls of a second.
	signed atomic.Pointer[[2]string]
}

// NoteListedFiler has the tokens sent to a filer name it, so that no other filer
// accepts them. A filer given by hand may have another name for itself than the
// one it is reached by, and gets its tokens as they are.
func NoteListedFiler(httpAddress, grpcAddress string) {
	for _, address := range []string{httpAddress, grpcAddress} {
		if known, ok := listedFilers.Load(address); !ok || known.(*listedFiler).grpcAddress != grpcAddress {
			listedFilers.Store(address, &listedFiler{grpcAddress: grpcAddress})
		}
	}
}

// signForListedFiler signs authorization anew for the filer at address. It is
// returned as it is when the filer was not listed, or this process does not have
// the key, as with a scoped token that it was given.
func signForListedFiler(authorization, address string) string {
	known, listed := listedFilers.Load(address)
	if !listed {
		return authorization
	}
	filer := known.(*listedFiler)
	if last := filer.signed.Load(); last != nil && last[0] == authorization {
		return last[1]
	}
	scheme, token, _ := strings.Cut(authorization, " ")
	if !strings.EqualFold(scheme+" ", BearerPrefix) {
		return authorization
	}
	signer := reissueWithClientKeys(EncodedJwt(strings.TrimSpace(token)))
	if signer == nil {
		return authorization
	}
	signed := BearerPrefix + string(signer(filer.grpcAddress))
	filer.signed.Store(&[2]string{authorization, signed})
	return signed
}

// endpointFilerClientKeys has the *filerClientKeys of the endpoints that were
// given a security file of their own.
var endpointFilerClientKeys sync.Map

// reissueWithClientKeys signs with the key that token was signed with, so a token
// for one cluster is never signed with the key of another.
func reissueWithClientKeys(token EncodedJwt) (signer PeerTokenSigner) {
	reissue := func(source, _ any) bool {
		if keys, err := source.(*filerClientKeys).get(); err == nil {
			signer = ReissueForPeer(token, 0, keys.grpc, keys.shared, keys.read)
		}
		return signer == nil
	}
	if reissue(globalFilerClientKeys, nil) {
		endpointFilerClientKeys.Range(reissue)
	}
	return signer
}

func signContextForListedFiler(ctx context.Context, address string) context.Context {
	if _, listed := listedFilers.Load(address); !listed {
		return ctx
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	values := md.Get("authorization")
	if len(values) == 0 {
		return ctx
	}
	signed := make([]string, len(values))
	for i, value := range values {
		signed[i] = signForListedFiler(value, address)
	}
	md.Set("authorization", signed...)
	return metadata.NewOutgoingContext(ctx, md)
}

func init() {
	client.BeforeRequest = func(req *http.Request) {
		if authorization := req.Header.Get("Authorization"); authorization != "" {
			req.Header.Set("Authorization", signForListedFiler(authorization, req.URL.Host))
		}
	}
}
