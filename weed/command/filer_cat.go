package command

import (
	"context"
	"fmt"
	"io"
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

// outputFile is created or emptied when the first bytes for it are there, so a
// source that cannot be read leaves an existing file as it is.
type outputFile struct {
	name string
	file *os.File
}

func (o *outputFile) open() (err error) {
	if o.file == nil {
		o.file, err = os.OpenFile(o.name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0755)
	}
	return err
}

func (o *outputFile) Write(p []byte) (int, error) {
	if err := o.open(); err != nil {
		return 0, err
	}
	return o.file.Write(p)
}

// finish closes the file. A complete one is there even if it is empty.
func (o *outputFile) finish(complete bool) error {
	if complete {
		if err := o.open(); err != nil {
			return err
		}
	}
	if o.file == nil {
		return nil
	}
	return o.file.Close()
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

	var writer io.Writer = os.Stdout
	var output *outputFile
	if *filerCat.output != "" {

		fmt.Printf("saving %s to %s\n", filerSource, *filerCat.output)

		output = &outputFile{name: *filerCat.output}
		writer = output
	}

	err = pb.WithGrpcFilerClient(false, util.RandomInt32(), filerCat.filerAddress, filerCat.grpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {

		filerCat.filerClient = client

		return filer.StreamFile(client, &filerCat, writer, dir, name)

	})
	if output != nil {
		if closeErr := output.finish(err == nil); err == nil {
			err = closeErr
		}
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "read %s: %v\n", filerSource, err)
		return false
	}

	return true
}
