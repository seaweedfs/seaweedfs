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
	"strconv"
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
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

const (
	accessKey = "leveldb3_access_key"
	secretKey = "leveldb3_secret_key"
)

type process struct {
	cmd  *exec.Cmd
	done chan struct{}
}

// cluster is a master, a volume server and a filer on a leveldb store.
type cluster struct {
	t         *testing.T
	weed      string
	dir       string
	filerArgs []string
	filer     *process
	filerURL  string
	filerGrpc string
	client    filer_pb.SeaweedFilerClient
	s3        *s3.Client
}

func startCluster(t *testing.T, store string) *cluster {
	weed, err := framework.FindOrBuildWeedBinary()
	require.NoError(t, err)
	c := &cluster{t: t, weed: weed, dir: t.TempDir()}
	config := filepath.Join(c.dir, "config")
	for _, d := range []string{"config", "master", "volume", "store"} {
		require.NoError(t, os.MkdirAll(filepath.Join(c.dir, d), 0o755))
	}
	require.NoError(t, os.WriteFile(filepath.Join(config, "filer.toml"),
		[]byte(fmt.Sprintf("[%s]\nenabled = true\ndir = %q\n", store, filepath.Join(c.dir, "store"))), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(config, "security.toml"), nil, 0o644))
	s3Config, err := testutil.WriteIAMConfig(config, accessKey, secretKey)
	require.NoError(t, err)

	ports := testutil.MustFreeMiniPorts(t, []string{"master", "volume", "filer", "s3"})
	port := func(i int) string { return strconv.Itoa(ports[i]) }
	master := "127.0.0.1:" + port(0)
	c.filerURL = "http://127.0.0.1:" + port(2)
	c.filerGrpc = "127.0.0.1:" + strconv.Itoa(ports[2]+testutil.GrpcPortOffset)

	c.start("master", "master", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", "-port="+port(0), "-mdir="+filepath.Join(c.dir, "master"),
		"-peers=none", "-volumeSizeLimitMB=32", "-telemetry=false")
	require.True(t, testutil.WaitForPort(ports[0], time.Minute), "master: %s", c.logTail("master"))
	c.start("volume", "volume", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", "-port="+port(1), "-dir="+filepath.Join(c.dir, "volume"),
		"-max=20", "-master="+master)
	c.filerArgs = []string{"filer", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", "-port=" + port(2), "-master=" + master,
		"-s3", "-s3.port=" + port(3), "-s3.config=" + s3Config, "-s3.port.iceberg=0", "-s3.port.lance=0"}

	conn, err := grpc.NewClient(c.filerGrpc, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	c.client = filer_pb.NewSeaweedFilerClient(conn)
	c.s3 = s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String("http://127.0.0.1:" + port(3)),
		UsePathStyle: true,
		Retryer:      aws.NopRetryer{},
		Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
	})
	c.startFiler()
	require.Eventually(t, func() bool { return c.tryPut("/ready", []byte("x")) == nil }, time.Minute, 200*time.Millisecond,
		"volume: %s", c.logTail("volume"))
	return c
}

func (c *cluster) start(name string, args ...string) *process {
	log, err := os.OpenFile(filepath.Join(c.dir, name+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	require.NoError(c.t, err)
	cmd := exec.Command(c.weed, append([]string{"-config_dir=" + filepath.Join(c.dir, "config")}, args...)...)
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

func (c *cluster) startFiler() {
	c.filer = c.start("filer", c.filerArgs...)
	require.Eventually(c.t, func() bool {
		_, err := c.s3.ListBuckets(context.Background(), &s3.ListBucketsInput{})
		return err == nil
	}, time.Minute, 100*time.Millisecond, "filer: %s", c.logTail("filer"))
}

func (c *cluster) restartFiler(signal os.Signal) {
	c.filer.stop(signal)
	c.startFiler()
}

func (c *cluster) logTail(name string) string {
	data, _ := os.ReadFile(filepath.Join(c.dir, name+".log"))
	return string(data[max(0, len(data)-6000):])
}

func (c *cluster) tryPut(path string, data []byte) error {
	req, err := http.NewRequest(http.MethodPut, c.filerURL+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("put %s: %s", path, resp.Status)
	}
	return nil
}

func (c *cluster) read(t *testing.T, path string) string {
	t.Helper()
	resp, err := http.Get(c.filerURL + path)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, "%s: %s", path, data)
	return string(data)
}
