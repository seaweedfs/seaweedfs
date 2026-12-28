package filer_leveldb3

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/test/testutil"
	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

const (
	accessKey = "leveldb3_access_key"
	secretKey = "leveldb3_secret_key"
)

type process struct {
	cmd  *exec.Cmd
	done chan struct{}
}

// cluster is a master, a volume server and filers, each on its own leveldb
// store. Every request goes to the next filer.
type cluster struct {
	t      *testing.T
	weed   string
	dir    string
	master string
	filers []*filerNode
	next   *atomic.Uint32
	client filer_pb.SeaweedFilerClient
	s3     *s3.Client
}

type filerNode struct {
	*process
	name, address, grpc, s3 string
	conn                    *grpc.ClientConn
	args                    []string
}

func startCluster(t *testing.T, store string) *cluster {
	return startFilers(t, store, 1)
}

// startFilers puts the filers into the given groups, or all into the default one.
func startFilers(t *testing.T, store string, filers int, groups ...string) *cluster {
	weed, err := framework.FindOrBuildWeedBinary()
	require.NoError(t, err)
	c := &cluster{t: t, weed: weed, dir: t.TempDir(), next: &atomic.Uint32{}}
	for _, d := range []string{"config", "master", "volume"} {
		require.NoError(t, os.MkdirAll(filepath.Join(c.dir, d), 0o755))
	}
	config := filepath.Join(c.dir, "config")
	require.NoError(t, os.WriteFile(filepath.Join(config, "security.toml"), nil, 0o644))
	s3Config, err := testutil.WriteIAMConfig(config, accessKey, secretKey)
	require.NoError(t, err)

	names := []string{"master", "volume"}
	for i := range filers {
		names = append(names, fmt.Sprint("filer", i), fmt.Sprint("s3", i))
	}
	ports := testutil.MustFreeMiniPorts(t, names)
	port := func(i int) string { return strconv.Itoa(ports[i]) }
	c.master = "127.0.0.1:" + port(0)
	c.start("master", "master", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", "-port="+port(0), "-mdir="+filepath.Join(c.dir, "master"),
		"-peers=none", "-volumeSizeLimitMB=32", "-telemetry=false")
	require.True(t, testutil.WaitForPort(ports[0], time.Minute), "master: %s", c.logTail("master"))
	c.start("volume", "volume", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", "-port="+port(1), "-dir="+filepath.Join(c.dir, "volume"),
		"-max=20", "-master="+c.master)

	for i := range filers {
		n := &filerNode{name: names[2+2*i], address: "127.0.0.1:" + port(2+2*i), s3: "127.0.0.1:" + port(3+2*i),
			grpc: "127.0.0.1:" + strconv.Itoa(ports[2+2*i]+testutil.GrpcPortOffset)}
		config, storeDir := filepath.Join(c.dir, n.name+".config"), filepath.Join(c.dir, n.name+".store")
		require.NoError(t, os.MkdirAll(config, 0o755))
		require.NoError(t, os.MkdirAll(storeDir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(config, "filer.toml"), []byte(fmt.Sprintf("[%s]\nenabled = true\ndir = %q\n", store, storeDir)), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(config, "security.toml"), nil, 0o644))
		n.args = []string{"-config_dir=" + config, "filer", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", "-port=" + port(2+2*i), "-master=" + c.master,
			"-s3", "-s3.port=" + port(3+2*i), "-s3.config=" + s3Config, "-s3.port.iceberg=0", "-s3.port.lance=0"}
		if len(groups) > 0 {
			n.args = append(n.args, "-filerGroup="+groups[i])
		}
		n.conn, err = grpc.NewClient(n.grpc, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { n.conn.Close() })
		c.filers = append(c.filers, n)
	}
	c.connect()
	for _, n := range c.filers {
		c.startFiler(n)
	}
	require.Eventually(t, func() bool { return c.tryPut("/ready", []byte("x")) == nil }, time.Minute, 200*time.Millisecond,
		"volume: %s", c.logTail("volume"))
	master, err := grpc.NewClient(pb.ServerAddress(c.master).ToGrpcAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer master.Close()
	require.Eventually(t, func() bool {
		connected := 0
		for _, group := range slices.Compact(append([]string{""}, groups...)) {
			resp, err := master_pb.NewSeaweedClient(master).ListClusterNodes(context.Background(), &master_pb.ListClusterNodesRequest{ClientType: "filer", FilerGroup: group})
			if err == nil {
				connected += len(resp.ClusterNodes)
			}
		}
		return connected == filers
	}, time.Minute, 50*time.Millisecond, "a bucket goes only to a filer that is connected to the master")
	return c
}

func (c *cluster) connect() {
	c.client = filer_pb.NewSeaweedFilerClient(c)
	c.s3 = s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String("http://127.0.0.1"),
		UsePathStyle: true,
		Retryer:      aws.NopRetryer{},
		HTTPClient:   &http.Client{Transport: c},
		Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
	})
}

// only returns the cluster as seen through one filer.
func (c *cluster) only(n *filerNode) *cluster {
	one := *c
	one.filers = []*filerNode{n}
	one.connect()
	return &one
}

func (c *cluster) pick() *filerNode {
	return c.filers[int(c.next.Add(1))%len(c.filers)]
}

func (c *cluster) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	return c.pick().conn.Invoke(ctx, method, args, reply, opts...)
}

func (c *cluster) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	return c.pick().conn.NewStream(ctx, desc, method, opts...)
}

// RoundTrip sends an S3 request on; the signed Host header stays.
func (c *cluster) RoundTrip(req *http.Request) (*http.Response, error) {
	out := req.Clone(req.Context())
	out.Host, out.URL.Host = req.URL.Host, c.pick().s3
	return http.DefaultTransport.RoundTrip(out)
}

func (c *cluster) start(name string, args ...string) *process {
	log, err := os.OpenFile(filepath.Join(c.dir, name+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	require.NoError(c.t, err)
	if !strings.HasPrefix(args[0], "-config_dir=") {
		args = append([]string{"-config_dir=" + filepath.Join(c.dir, "config")}, args...)
	}
	cmd := exec.Command(c.weed, args...)
	cmd.Dir, cmd.Stdout, cmd.Stderr = c.dir, log, log
	require.NoError(c.t, cmd.Start())
	p := &process{cmd: cmd, done: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		log.Close()
		close(p.done)
	}()
	c.t.Cleanup(func() {
		p.stop(os.Interrupt)
		if c.t.Failed() {
			c.t.Logf("%s log tail:\n%s", name, c.logTail(name))
		}
	})
	return p
}

func (p *process) stop(signal os.Signal) {
	_ = p.cmd.Process.Signal(signal)
	select {
	case <-p.done:
	case <-time.After(30 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.done
	}
}

func (c *cluster) startFiler(n *filerNode) {
	n.process = c.start(n.name, n.args...)
	one := c.only(n)
	require.Eventually(c.t, func() bool {
		_, err := one.s3.ListBuckets(context.Background(), &s3.ListBucketsInput{})
		return err == nil
	}, time.Minute, 100*time.Millisecond, "%s: %s", n.name, c.logTail(n.name))
}

func (c *cluster) restartFilers(signal os.Signal) {
	for _, n := range c.filers {
		n.stop(signal)
		c.startFiler(n)
	}
}

func (c *cluster) logTail(name string) string {
	data, _ := os.ReadFile(filepath.Join(c.dir, name+".log"))
	return string(data[max(0, len(data)-6000):])
}

func (c *cluster) tryPut(path string, data []byte) error {
	_, err := c.send(http.MethodPut, path, data)
	return err
}

func (c *cluster) send(method, path string, data []byte, headers ...string) (http.Header, error) {
	req, err := http.NewRequest(method, "http://"+c.pick().address+path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("%s %s: %s %s", method, path, resp.Status, body)
	}
	return resp.Header, nil
}

func (c *cluster) read(t *testing.T, path string) string {
	t.Helper()
	resp, err := http.Get("http://" + c.pick().address + path)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, "%s: %s", path, data)
	return string(data)
}
