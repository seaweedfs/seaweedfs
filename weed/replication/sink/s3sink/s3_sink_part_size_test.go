package S3Sink

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/request"
	"github.com/aws/aws-sdk-go/aws/session"
	awss3 "github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

type lookupFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	volumeServer string
}

func (f *lookupFiler) LookupVolume(ctx context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	locations := map[string]*filer_pb.Locations{}
	for _, vid := range req.VolumeIds {
		locations[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.volumeServer}}}
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: locations}, nil
}

type multipartOnlyTransport struct{}

func (multipartOnlyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader("<InitiateMultipartUploadResult><UploadId>u</UploadId></InitiateMultipartUploadResult>")),
		Request:    req,
	}, nil
}

func TestS3SinkKeepPartSize(t *testing.T) {
	const minimum, chunkSize = 5 << 20, 10 << 20
	chunk := func(i int) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{FileId: "1,02", Offset: int64(i) * chunkSize, Size: chunkSize, ModifiedTsNs: 1}
	}

	// the manifest lists the first three chunks and spans all of them
	listed := []*filer_pb.FileChunk{chunk(0), chunk(1), chunk(2)}
	filer_pb.BeforeEntrySerialization(listed)
	manifestData, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: listed})
	require.NoError(t, err)
	manifest := &filer_pb.FileChunk{FileId: "1,01", Size: 3 * chunkSize, IsChunkManifest: true, ModifiedTsNs: 1}
	// the reader gets this manifest, the sizing read after it does not
	readOnceManifest := &filer_pb.FileChunk{FileId: "1,03", Size: 3 * chunkSize, IsChunkManifest: true, ModifiedTsNs: 1}
	var readOnceReads atomic.Int32

	volumeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/1,03" && readOnceReads.Add(1) > 1 {
			http.NotFound(w, r)
			return
		}
		w.Write(manifestData)
	}))
	defer volumeServer.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, &lookupFiler{volumeServer: strings.TrimPrefix(volumeServer.URL, "http://")})
	go grpcServer.Serve(listener)
	defer grpcServer.Stop()
	filerSource := &source.FilerSource{}
	require.NoError(t, filerSource.DoInitialize("", listener.Addr().String(), "/", false))
	filerSource.SetGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))

	for _, tc := range []struct {
		name   string
		chunks []*filer_pb.FileChunk
		want   int64
	}{
		{name: "data chunks", chunks: []*filer_pb.FileChunk{chunk(0), chunk(1)}, want: chunkSize},
		{name: "manifest and a data chunk", chunks: []*filer_pb.FileChunk{manifest, chunk(3)}, want: chunkSize},
		{name: "one manifest", chunks: []*filer_pb.FileChunk{manifest}, want: chunkSize},
		{name: "one data chunk", chunks: []*filer_pb.FileChunk{chunk(0)}, want: uploadPartSize},
		{name: "manifest the sizing read cannot get", chunks: []*filer_pb.FileChunk{readOnceManifest, chunk(3)}, want: uploadPartSize},
		{name: "data chunks of the minimum size", chunks: []*filer_pb.FileChunk{
			{FileId: "1,02", Size: minimum, ModifiedTsNs: 1},
			{FileId: "1,02", Offset: minimum, Size: minimum, ModifiedTsNs: 1},
		}, want: minimum},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess, err := session.NewSession(&aws.Config{
				Region:      aws.String("us-east-1"),
				Endpoint:    aws.String("https://example.invalid"),
				Credentials: credentials.NewStaticCredentials("k", "s", ""),
				HTTPClient:  &http.Client{Transport: multipartOnlyTransport{}},
				MaxRetries:  aws.Int(0),

				S3ForcePathStyle: aws.Bool(true),
			})
			require.NoError(t, err)
			conn := awss3.New(sess)
			// stop at the first part: only its size matters here
			var partSize int64
			conn.Handlers.Validate.PushBack(func(r *request.Request) {
				if part, ok := r.Params.(*awss3.UploadPartInput); ok {
					partSize, _ = aws.SeekerLen(part.Body)
					r.Error = errors.New("stop")
				}
			})
			s := &S3Sink{
				conn:                   conn,
				filerSource:            filerSource,
				bucket:                 "bucket",
				keepPartSize:           true,
				uploaderConcurrency:    1,
				uploaderMaxUploadParts: 1000,
				sourceDigestIsMd5:      func() bool { return false },
			}
			require.ErrorContains(t, s.CreateEntry("/f", &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Chunks: tc.chunks}, nil), "stop")
			require.Equal(t, tc.want, partSize)
		})
	}
}

func TestFitPartSize(t *testing.T) {
	const mb = 1 << 20
	for _, tc := range []struct {
		name     string
		size     int64
		maxParts int
		want     int64
	}{
		{name: "fits", size: 999 * 8 * mb, maxParts: 1000, want: 8 * mb},
		{name: "one part too many", size: 1000 * 8 * mb, maxParts: 1000, want: 8*mb + 1},
		{name: "large stream", size: 96000 * mb, maxParts: 10000, want: 96000*mb/10000 + 1},
		{name: "unset limit uses the S3 limit", size: 96000 * mb, maxParts: 0, want: 96000*mb/10000 + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := fitPartSize(8*mb, tc.size, tc.maxParts)
			require.Equal(t, tc.want, got)
			require.LessOrEqual(t, (tc.size+got-1)/got, int64(10000))
		})
	}
}
