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
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func TestS3SinkUploaderPartSizeKey(t *testing.T) {
	for _, tc := range []struct {
		name string
		keys map[string]int
		want int
	}{
		{name: "default", want: 8},
		{name: "uploader_part_size_mb", keys: map[string]int{"uploader_part_size_mb": 64}, want: 64},
		{name: "uploader_part_size", keys: map[string]int{"uploader_part_size": 16}, want: 16},
		{name: "both", keys: map[string]int{"uploader_part_size": 16, "uploader_part_size_mb": 64}, want: 16},
		{name: "below the minimum", keys: map[string]int{"uploader_part_size_mb": 1}, want: 5},
		{name: "zero", keys: map[string]int{"uploader_part_size_mb": 0}, want: 5},
		{name: "above the maximum", keys: map[string]int{"uploader_part_size_mb": 100000}, want: 5120},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := viper.New()
			for k, v := range tc.keys {
				config.Set("sink.s3."+k, v)
			}
			s := &S3Sink{}
			require.NoError(t, s.Initialize(config, "sink.s3."))
			require.Equal(t, tc.want, s.uploaderPartSizeMb)
		})
	}
}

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
	const minimum, chunkSize = 5 << 20, 8 << 20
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
		{name: "manifest the sizing read cannot get", chunks: []*filer_pb.FileChunk{readOnceManifest, chunk(3)}, want: 6 << 20},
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
				uploaderPartSizeMb:     6,
				uploaderConcurrency:    1,
				uploaderMaxUploadParts: 1000,
				sourceDigestIsMd5:      func() bool { return false },
			}
			require.ErrorContains(t, s.CreateEntry("/f", &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Chunks: tc.chunks}, nil), "stop")
			require.Equal(t, tc.want, partSize)
		})
	}
}
