package command

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var (
	filerCat FilerCatOptions
)

type FilerCatOptions struct {
	grpcDialOption grpc.DialOption
	filerAddress   pb.ServerAddress
	filerClient    filer_pb.SeaweedFilerClient
	output         *string
}

func (fco *FilerCatOptions) GetLookupFileIdFunction() wdclient.LookupFileIdFunctionType {
	return func(ctx context.Context, fileId string) (targetUrls []string, err error) {
		vid := filer.VolumeId(fileId)
		resp, err := fco.filerClient.LookupVolume(ctx, &filer_pb.LookupVolumeRequest{
			VolumeIds: []string{vid},
		})
		if err != nil {
			return nil, err
		}
		locations := resp.LocationsMap[vid]
		for _, loc := range locations.Locations {
			targetUrls = append(targetUrls, fmt.Sprintf("http://%s/%s", loc.Url, fileId))
		}
		return
	}
}

func init() {
	cmdFilerCat.Run = runFilerCat // break init cycle
	filerCat.output = cmdFilerCat.Flag.String("o", "", "write to file instead of stdout")
}

var cmdFilerCat = &Command{
	UsageLine: "filer.cat [-o <file>] http://localhost:8888/path/to/file",
	Short:     "copy one file to local",
	Long: `read one file to stdout or write to a file

`,
}

// cutGrpcPort takes the gRPC port off a host:port.grpcPort authority,
// which url.Parse refuses.
func cutGrpcPort(rawUrl string) (string, int) {
	_, rest, found := strings.Cut(rawUrl, "//")
	if !found {
		return rawUrl, 0
	}
	authority := rest[:strings.IndexAny(rest+"/", "/?#")]
	colon, dot := strings.LastIndex(authority, ":"), strings.LastIndex(authority, ".")
	if colon <= strings.LastIndex(authority, "@") || dot < colon {
		return rawUrl, 0
	}
	if _, err := strconv.ParseUint(authority[colon+1:dot], 10, 16); err != nil {
		return rawUrl, 0
	}
	grpcPort, err := strconv.ParseUint(authority[dot+1:], 10, 16)
	if err != nil || grpcPort == 0 {
		return rawUrl, 0
	}
	start := len(rawUrl) - len(rest)
	return rawUrl[:start+dot] + rawUrl[start+len(authority):], int(grpcPort)
}

func runFilerCat(cmd *Command, args []string) bool {

	*filerCat.output = util.ResolvePath(*filerCat.output)
	util.LoadSecurityConfiguration()

	if len(args) == 0 {
		return false
	}
	filerSource := args[len(args)-1]

	sourceUrl, grpcPort := cutGrpcPort(filerSource)
	filerUrl, err := url.Parse(sourceUrl)
	if err != nil {
		fmt.Printf("The last argument should be a URL on filer: %v\n", err)
		return false
	}
	urlPath := filerUrl.Path
	if strings.HasSuffix(urlPath, "/") {
		fmt.Printf("The last argument should be a file: %v\n", err)
		return false
	}

	filerCat.filerAddress = pb.NewServerAddressWithGrpcPort(filerUrl.Host, grpcPort)
	filerCat.grpcDialOption = security.LoadClientTLS(util.GetViper(), "grpc.client")

	dir, name := util.FullPath(urlPath).DirAndName()

	writer := os.Stdout
	if *filerCat.output != "" {

		fmt.Printf("saving %s to %s\n", filerSource, *filerCat.output)

		f, err := os.OpenFile(*filerCat.output, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0755)
		if err != nil {
			fmt.Printf("open file %s: %v\n", *filerCat.output, err)
			return false
		}
		defer f.Close()
		writer = f
	}

	err = pb.WithGrpcFilerClient(false, util.RandomInt32(), filerCat.filerAddress, filerCat.grpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {

		request := &filer_pb.LookupDirectoryEntryRequest{
			Name:      name,
			Directory: dir,
		}
		respLookupEntry, err := filer_pb.LookupEntry(context.Background(), client, request)
		if err != nil {
			return err
		}

		entry := respLookupEntry.Entry
		size, uncached := catSize(entry)

		// a file of a mounted remote has no chunks until it is cached
		if uncached {
			resp, err := client.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
				Directory: dir,
				Name:      name,
			})
			if err != nil {
				return fmt.Errorf("cache from remote: %w", err)
			}
			// the filer answers with the file it has now, which may be another one
			entry = resp.Entry
			if size, uncached = catSize(entry); uncached {
				return errors.New("cache from remote: the file changed and is not cached")
			}
		}

		// inline content, with zeros past its end if the file was grown
		if size == int64(len(entry.Content)) || entry.IsInlineFile() {
			return filer.WriteInlineContent(writer, entry.Content, 0, size)
		}

		filerCat.filerClient = client

		return filer.StreamContent(&filerCat, writer, entry.GetChunks(), 0, size)

	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "read %s: %v\n", filerSource, err)
		return false
	}

	return true
}

// catSize returns how much to read of a file, and whether it has to be cached
// from its remote first.
func catSize(entry *filer_pb.Entry) (size int64, uncached bool) {
	// some writers of inline content leave FileSize at zero
	size = max(int64(filer.FileSize(entry)), int64(len(entry.Content)))
	return size, entry.IsInRemoteOnly() && size > int64(len(entry.Content))
}
