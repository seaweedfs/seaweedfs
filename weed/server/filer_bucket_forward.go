package weed_server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// GrpcBucketServerOptions returns the server options that send the requests
// for a bucket to the filer that owns it.
func (fs *FilerServer) GrpcBucketServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(fs.bucketUnary),
		grpc.ChainStreamInterceptor(fs.bucketStream),
	}
}

func (fs *FilerServer) bucketUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	if _, _, err := filerCopies(ctx); err != nil {
		return nil, err
	}
	target := fs.requestPath(req)
	if target == "" {
		return handler(ctx, req)
	}
	err = fs.atBucketOwner(ctx, target, func() (err error) {
		if md := fs.nameBucketOwner(ctx, target); md != nil {
			grpc.SetHeader(ctx, md)
		}
		resp, err = handler(fs.withServedBucket(ctx, target), req)
		if errors.Is(err, filer.ErrFollowsLog) {
			return fmt.Errorf("%w: %w", errHandedOver, err)
		}
		if err == nil && filer_pb.ChangesBucket(req) {
			err = fs.awaitCopied(ctx, target)
		}
		return err
	}, func(sendCtx context.Context, owner pb.ServerAddress) error {
		answer, err := newResponse(info.FullMethod)
		if err != nil {
			return err
		}
		resp = answer
		var header metadata.MD
		err = pb.WithGrpcClient(sendCtx, false, 0, func(conn *grpc.ClientConn) error {
			return ownerConn{conn}.Invoke(sendCtx, info.FullMethod, req, answer, grpc.Header(&header))
		}, owner.ToGrpcAddress(), false, fs.grpcDialOption)
		if named := header.Get(pb.BucketOwnerKey); len(named) > 0 {
			grpc.SetHeader(ctx, metadata.MD{pb.BucketOwnerKey: named})
		}
		// this filer lists the buckets itself
		if changed, ok := answer.(interface {
			GetMetadataEvent() *filer_pb.SubscribeMetadataResponse
		}); err == nil && ok && util.FullPath(fs.filer.DirBucketsPath).Child(fs.filer.DetectBucket(target)) == target {
			fs.awaitOwnerEvents(ctx, owner, changed.GetMetadataEvent().GetTsNs())
		}
		return err
	})
	return resp, err
}

// unlessSent marks the error of a call that got no connection to the owner:
// gRPC names the peer of every other one.
func unlessSent(err error, sentTo *peer.Peer) error {
	if sentTo.Addr != nil {
		return err
	}
	return fmt.Errorf("%w: %w", errNotSent, err)
}

// ownerConn is a connection to the owner of a bucket that marks the errors of
// the calls which did not get there.
type ownerConn struct {
	grpc.ClientConnInterface
}

func (c ownerConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	var sentTo peer.Peer
	err := c.ClientConnInterface.Invoke(ctx, method, args, reply, append(opts, grpc.Peer(&sentTo))...)
	if err != nil {
		return unlessSent(err, &sentTo)
	}
	return nil
}

func (fs *FilerServer) withBucketOwner(owner pb.ServerAddress, fn func(client filer_pb.SeaweedFilerClient) error) error {
	return pb.WithGrpcClient(context.Background(), false, 0, func(conn *grpc.ClientConn) error {
		return fn(filer_pb.NewSeaweedFilerClient(security.WithFilerClientAuth(ownerConn{conn}, nil)))
	}, owner.ToGrpcAddress(), false, fs.grpcDialOption)
}

// callAtBucketOwner makes a call that came inside another one, as the
// interceptor does for one that came by itself.
func callAtBucketOwner[Req, Resp any](fs *FilerServer, ctx context.Context, method string, req Req, handler func(context.Context, Req) (Resp, error)) (Resp, error) {
	resp, err := fs.bucketUnary(ctx, req, &grpc.UnaryServerInfo{FullMethod: "/filer_pb.SeaweedFiler/" + method}, func(ctx context.Context, req any) (any, error) {
		return handler(ctx, req.(Req))
	})
	typed, _ := resp.(Resp)
	return typed, err
}

func (fs *FilerServer) withServedBucket(ctx context.Context, path util.FullPath) context.Context {
	return context.WithValue(ctx, servedBucketKey{}, fs.filer.DetectBucket(path))
}

func newResponse(fullMethod string) (proto.Message, error) {
	service, method := path.Split(fullMethod)
	descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(path.Base(service) + "." + method))
	if err != nil {
		return nil, err
	}
	message, err := protoregistry.GlobalTypes.FindMessageByName(descriptor.(protoreflect.MethodDescriptor).Output().FullName())
	if err != nil {
		return nil, err
	}
	return message.New().Interface(), nil
}

// bucketStream sends a call that streams its answer to the owner.
// StreamMutateEntry has requests for any path, and asks for each.
func (fs *FilerServer) bucketStream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	var req proto.Message
	switch info.FullMethod {
	case filer_pb.SeaweedFiler_ListEntries_FullMethodName:
		req = &filer_pb.ListEntriesRequest{}
	case filer_pb.SeaweedFiler_ListEntriesRecursive_FullMethodName:
		req = &filer_pb.ListEntriesRecursiveRequest{}
	case filer_pb.SeaweedFiler_TraverseBfsMetadata_FullMethodName:
		req = &filer_pb.TraverseBfsMetadataRequest{}
	case filer_pb.SeaweedFiler_StreamRenameEntry_FullMethodName:
		req = &filer_pb.StreamRenameEntryRequest{}
	default:
		return handler(srv, stream)
	}
	if err := stream.RecvMsg(req); err != nil {
		return err
	}
	return fs.streamAtBucketOwner(req, stream, info.FullMethod, func() error {
		if md := fs.nameBucketOwner(stream.Context(), fs.requestPath(req)); md != nil {
			stream.SetHeader(md)
		}
		read := &readStream{ServerStream: stream, req: req, ctx: fs.withServedBucket(stream.Context(), fs.requestPath(req))}
		err := handler(srv, read)
		if errors.Is(err, filer.ErrFollowsLog) && !read.hasAnswered {
			return fmt.Errorf("%w: %w", errHandedOver, err)
		}
		return err
	})
}

func (fs *FilerServer) streamAtBucketOwner(req proto.Message, stream grpc.ServerStream, fullMethod string, here func() error) error {
	_, isRename := req.(*filer_pb.StreamRenameEntryRequest)
	if _, _, err := filerCopies(stream.Context()); err != nil && isRename {
		return err
	}
	return fs.atBucketOwner(stream.Context(), fs.requestPath(req), func() error {
		err := here()
		if err == nil && isRename {
			err = fs.awaitCopied(stream.Context(), fs.requestPath(req))
		}
		return err
	}, func(ctx context.Context, owner pb.ServerAddress) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		if mode := metadata.ValueFromIncomingContext(stream.Context(), filer_pb.TraverseModeHeaderKey); len(mode) > 0 {
			ctx = metadata.AppendToOutgoingContext(ctx, filer_pb.TraverseModeHeaderKey, mode[0])
		}
		return pb.WithGrpcClient(ctx, true, 0, func(conn *grpc.ClientConn) error {
			var sentTo peer.Peer
			forwarded, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, fullMethod, grpc.Peer(&sentTo))
			if err != nil {
				return unlessSent(err, &sentTo)
			}
			if err := forwarded.SendMsg(req); err != nil && err != io.EOF {
				return unlessSent(err, &sentTo)
			}
			if err := forwarded.CloseSend(); err != nil {
				return err
			}
			for first := true; ; first = false {
				resp, err := newResponse(fullMethod)
				if err != nil {
					return err
				}
				err = forwarded.RecvMsg(resp)
				if err != nil && err != io.EOF && first {
					err = unlessSent(err, &sentTo)
				}
				if filer_pb.IsNotWriteOwner(err) || errors.Is(err, errNotSent) {
					return err
				}
				if first {
					if header, headerErr := forwarded.Header(); headerErr == nil {
						stream.SetHeader(header)
					}
				}
				if err != nil {
					stream.SetTrailer(forwarded.Trailer())
				}
				if err == io.EOF {
					return nil
				} else if err != nil {
					return err
				}
				if err := stream.SendMsg(resp); err != nil {
					return err
				}
			}
		}, owner.ToGrpcAddress(), false, fs.grpcDialOption)
	})
}

// readStream hands a handler the request that was read to route it.
type readStream struct {
	grpc.ServerStream
	req proto.Message
	ctx context.Context

	hasAnswered bool
}

func (s *readStream) Context() context.Context { return s.ctx }

func (s *readStream) SendMsg(m any) error {
	rename, isRename := m.(*filer_pb.StreamRenameEntryResponse)
	isKeepAlive := isRename && rename.EventNotification.GetOldEntry() == nil && rename.EventNotification.GetNewEntry() == nil
	s.hasAnswered = s.hasAnswered || !isKeepAlive
	return s.ServerStream.SendMsg(m)
}

func (s *readStream) RecvMsg(m any) error {
	if s.req == nil {
		return s.ServerStream.RecvMsg(m)
	}
	proto.Merge(m.(proto.Message), s.req)
	s.req = nil
	return nil
}

// proxyToBucketOwner sends a request for a bucket that another filer owns to
// it, and has serve answer all others.
func (fs *FilerServer) proxyToBucketOwner(w http.ResponseWriter, r *http.Request, serve http.HandlerFunc) {
	target := util.FullPath(r.URL.Path)
	if fs.filer.DetectBucket(target) == "" {
		serve(w, r)
		return
	}
	count, isSet := 0, r.URL.Query().Has("filerCopies")
	if isSet {
		var err error
		if count, err = parseFilerCopies(r.URL.Query().Get("filerCopies")); err != nil {
			writeJsonError(w, r, http.StatusBadRequest, err)
			return
		}
	}
	ctx := r.Context()
	if version := r.Header.Get(bucketShardVersionKey); version != "" {
		ctx = withIncomingShardVersion(ctx, version)
	}
	err := fs.atBucketOwner(ctx, target, func() error {
		r := r.WithContext(fs.withServedBucket(r.Context(), target))
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			serve(w, r)
			return nil
		}
		if isSet {
			r = r.WithContext(context.WithValue(r.Context(), filerCopiesKey{}, count))
		}
		copied := &copiedWriter{ResponseWriter: w, r: r, await: func() error { return fs.awaitCopied(r.Context(), target) }}
		serve(copied, r)
		if !copied.hasBegun {
			copied.WriteHeader(http.StatusOK)
		}
		return nil
	}, func(ctx context.Context, owner pb.ServerAddress) error {
		md, _ := metadata.FromOutgoingContext(ctx)
		return fs.proxyToFiler(w, r, owner, md.Get(bucketShardVersionKey)[0])
	})
	if err != nil {
		glog.V(1).InfofCtx(ctx, "%s %s: %v", r.Method, target, err)
		if filer_pb.IsNotWriteOwner(err) {
			w.Header().Set(bucketShardVersionKey, "refused")
		}
		writeJsonError(w, r, http.StatusServiceUnavailable, err)
	}
}

func (fs *FilerServer) proxyToFiler(w http.ResponseWriter, r *http.Request, owner pb.ServerAddress, version string) (err error) {
	client := util_http.GetGlobalHttpClient()
	signer := fs.reissueHTTPForPeer(security.GetJwt(r), r.Method != http.MethodGet && r.Method != http.MethodHead)
	proxy := httputil.ReverseProxy{
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(&url.URL{Scheme: client.GetHttpScheme(), Host: owner.ToHttpAddress()})
			p.Out.Host = r.Host
			p.SetXForwarded()
			p.Out.Header.Set(bucketShardVersionKey, version)
			if basicAuth := fs.basicAuth.Load(); basicAuth != nil && basicAuth.Allows(r) && fs.basicAuthOriginAllowed(r) {
				replaceJwt(p.Out, r.Header.Get("Authorization"))
			} else if signer != nil {
				replaceJwt(p.Out, security.BearerPrefix+string(signer(owner.ToGrpcAddress())))
			}
		},
		Transport: client.GetClientTransport(),
		ModifyResponse: func(resp *http.Response) error {
			if resp.Header.Get(bucketShardVersionKey) != "" && r.ContentLength == 0 {
				return notWriteOwnerError(r.URL.Path, owner)
			}
			for name := range resp.Header {
				w.Header().Del(name)
			}
			return nil
		},
		ErrorHandler: func(_ http.ResponseWriter, _ *http.Request, proxyErr error) {
			var opErr *net.OpError
			if err = proxyErr; errors.As(err, &opErr) && opErr.Op == "dial" {
				err = fmt.Errorf("%w: %w", errNotSent, err)
			}
		},
	}
	if r.ContentLength != 0 && r.Body != nil {
		// left open for the next owner if this one can not be reached
		r = r.WithContext(r.Context())
		r.Body = io.NopCloser(r.Body)
	}
	proxy.ServeHTTP(w, r)
	return err
}

// replaceJwt makes authorization the only credential of r.
func replaceJwt(r *http.Request, authorization string) {
	if query := r.URL.Query(); query.Has("jwt") {
		query.Del("jwt")
		r.URL.RawQuery = query.Encode()
	}
	cookies := r.Cookies()
	r.Header.Del("Cookie")
	for _, cookie := range cookies {
		if cookie.Name != "AT" {
			r.AddCookie(cookie)
		}
	}
	r.Header.Set("Authorization", authorization)
}
