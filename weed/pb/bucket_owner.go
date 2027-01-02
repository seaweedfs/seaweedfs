package pb

import (
	"context"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

const (
	// BucketShardVersionKey marks a request that a filer sent on to the owner
	// of the bucket.
	BucketShardVersionKey = "x-seaweedfs-bucket-shard-version"
	// BucketOwnerKey is in the header of the answer: the bucket, the address of
	// the owner, and its signature.
	BucketOwnerKey = "x-seaweedfs-bucket-owner"

	bucketOwnerCheckTimeout  = 3 * time.Second
	bucketOwnerCheckInterval = time.Minute
)

func BucketOwnerHeader(bucketPath string, owner ServerAddress, signature int32) metadata.MD {
	return metadata.MD{BucketOwnerKey: {url.PathEscape(bucketPath), string(owner), strconv.Itoa(int(signature))}}
}

// bucketOwners is what the connection to one filer learned of the owners of
// buckets. Requests for these skip the filer.
type bucketOwners struct {
	filer string // grpc address
	opts  []grpc.DialOption

	mu     sync.RWMutex
	owners map[string]string      // bucket path to grpc address
	checks map[string]*filerCheck // by grpc address
}

// redirectedKey marks a call sent to the owner, which the connection to the
// owner does not send on again.
type redirectedKey struct{}

type filerCheck struct {
	at      time.Time
	reached bool
}

// owner returns the address to use for req, "" for the filer itself.
func (o *bucketOwners) owner(req any) (bucket, owner string) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	if len(o.owners) == 0 {
		return "", ""
	}
	for i, path := range filer_pb.RequestPaths(req) {
		found := ""
		for known := range o.owners {
			if strings.HasPrefix(string(path), known) && (len(path) == len(known) || path[len(known)] == '/') {
				found = known
			}
		}
		if found == "" || i > 0 && found != bucket {
			return "", ""
		}
		if len(path) == len(found) {
			switch req.(type) {
			case *filer_pb.CreateEntryRequest, *filer_pb.UpdateEntryRequest, *filer_pb.DeleteEntryRequest:
				return "", "" // the filer answers once it lists the change itself
			}
		}
		bucket = found
	}
	return bucket, o.owners[bucket]
}

// forget sends bucket to the filer again, and owner is checked anew only after
// an interval, as answers keep naming it.
func (o *bucketOwners) forget(bucket, owner string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.owners, bucket)
	if check := o.checks[owner]; check != nil {
		check.at, check.reached = time.Now(), false
	}
}

// learn takes the owner from the header of an answer, once it was reached: its
// address may mean something else to this client, or nothing.
func (o *bucketOwners) learn(ctx context.Context, header metadata.MD) {
	named := header.Get(BucketOwnerKey)
	if len(named) != 3 {
		return
	}
	bucket, err := url.PathUnescape(named[0])
	signature, sigErr := strconv.ParseInt(named[2], 10, 32)
	owner := ServerAddress(named[1]).ToGrpcAddress()
	if err != nil || sigErr != nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if owner == o.filer {
		delete(o.owners, bucket)
		return
	}
	NoteListedFiler(ServerAddress(named[1]))
	if o.owners == nil {
		o.owners, o.checks = make(map[string]string), make(map[string]*filerCheck)
	}
	if check := o.checks[owner]; check != nil && (check.reached || time.Since(check.at) < bucketOwnerCheckInterval) {
		if check.reached {
			o.owners[bucket] = owner
		}
		return
	}
	check := &filerCheck{at: time.Now()}
	o.checks[owner] = check
	go func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bucketOwnerCheckTimeout)
		defer cancel()
		err := WithGrpcClient(ctx, false, 0, func(conn *grpc.ClientConn) error {
			resp, err := filer_pb.NewSeaweedFilerClient(conn).GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
			if err == nil && resp.Signature != int32(signature) {
				err = status.Errorf(codes.NotFound, "another filer answers")
			}
			return err
		}, owner, false, o.opts...)
		if err != nil {
			glog.V(0).Infof("bucket %s stays with filer %s, as its owner %s is out of reach: %v", bucket, o.filer, owner, err)
			return
		}
		o.mu.Lock()
		defer o.mu.Unlock()
		o.owners[bucket], check.reached = owner, true
	}()
}

// mayHaveChanged reports whether the owner may have done what req asks for,
// although the call failed with err. gRPC names the peer of every call that got
// a connection. Sent again, such a request finds its own change: the caller has
// to know that an answer was lost.
func mayHaveChanged(req any, err error, sentTo *peer.Peer) bool {
	return sentTo.Addr != nil && filer_pb.ChangesBucket(req) && !filer_pb.IsNotWriteOwner(err)
}

func (o *bucketOwners) unary(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if ctx.Value(redirectedKey{}) != nil || !strings.HasPrefix(method, "/"+filer_pb.SeaweedFiler_ServiceDesc.ServiceName+"/") {
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	var header metadata.MD
	opts = append(opts[:len(opts):len(opts)], grpc.Header(&header))
	if bucket, owner := o.owner(req); owner != "" {
		var sentTo peer.Peer
		err := WithGrpcClient(ctx, false, 0, func(conn *grpc.ClientConn) error {
			return conn.Invoke(context.WithValue(ctx, redirectedKey{}, true), method, req, reply, append(opts, grpc.Peer(&sentTo))...)
		}, owner, false, o.opts...)
		if status.Code(err) != codes.Unavailable {
			o.learn(ctx, header)
			return err
		}
		o.forget(bucket, owner)
		if mayHaveChanged(req, err, &sentTo) {
			return err
		}
	}
	err := invoker(ctx, method, req, reply, cc, opts...)
	o.learn(ctx, header)
	return err
}

func (o *bucketOwners) stream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	if desc.ClientStreams || ctx.Value(redirectedKey{}) != nil || !strings.HasPrefix(method, "/"+filer_pb.SeaweedFiler_ServiceDesc.ServiceName+"/") {
		return streamer(ctx, desc, cc, method, opts...)
	}
	s := &ownerStream{owners: o, ctx: ctx}
	s.open = func(conn *grpc.ClientConn) (grpc.ClientStream, error) {
		if conn != nil {
			return conn.NewStream(context.WithValue(ctx, redirectedKey{}, true), desc, method, append(opts[:len(opts):len(opts)], grpc.Peer(&s.sentTo))...)
		}
		return streamer(ctx, desc, cc, method, opts...)
	}
	return s, nil
}

// ownerStream opens the stream of a call once its request says where to.
type ownerStream struct {
	grpc.ClientStream
	owners           *bucketOwners
	ctx              context.Context
	open             func(*grpc.ClientConn) (grpc.ClientStream, error)
	bucket, owner    string
	sentTo           peer.Peer
	req              any
	closed, received bool
}

func (s *ownerStream) Context() context.Context {
	return s.ctx
}

func (s *ownerStream) SendMsg(m any) (err error) {
	if s.ClientStream != nil {
		return s.ClientStream.SendMsg(m)
	}
	s.req = m
	var conn *grpc.ClientConn
	if s.bucket, s.owner = s.owners.owner(m); s.owner != "" {
		cached, err := getOrCreateConnection(s.owner, false, s.owners.opts...)
		if err != nil {
			return err
		}
		conn = cached.ClientConn
	}
	if s.ClientStream, err = s.open(conn); err == nil {
		err = s.ClientStream.SendMsg(m)
	}
	if s.owner != "" && status.Code(err) == codes.Unavailable && !mayHaveChanged(m, err, &s.sentTo) {
		return s.reopen(err)
	}
	return s.check(err)
}

func (s *ownerStream) CloseSend() error {
	s.closed = true
	return s.ClientStream.CloseSend()
}

func (s *ownerStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if !s.received && s.owner != "" && status.Code(err) == codes.Unavailable && !mayHaveChanged(s.req, err, &s.sentTo) {
		if err = s.reopen(err); err == nil {
			err = s.ClientStream.RecvMsg(m)
		}
	}
	if !s.received {
		if header, headerErr := s.Header(); headerErr == nil {
			s.owners.learn(s.ctx, header)
		}
	}
	s.received = true
	return s.check(err)
}

// reopen sends the call to the filer, as the owner could not take it.
func (s *ownerStream) reopen(err error) error {
	s.check(err)
	s.owner = ""
	if s.ClientStream, err = s.open(nil); err != nil {
		return err
	}
	if err = s.ClientStream.SendMsg(s.req); err == nil && s.closed {
		err = s.ClientStream.CloseSend()
	}
	return err
}

func (s *ownerStream) check(err error) error {
	if s.owner != "" && status.Code(err) == codes.Unavailable {
		s.owners.forget(s.bucket, s.owner)
		InvalidateGrpcConnection(s.owner)
	}
	return err
}
