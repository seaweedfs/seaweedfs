package filer_group

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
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
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

const (
	accessKey = "filer_group_access_key"
	secretKey = "filer_group_secret_key"
)

type process struct {
	cmd  *exec.Cmd
	done chan struct{}
}

// server is a filer with its S3 gateway, on its own leveldb store.
type server struct {
	*process
	name, group, address string
	args                 []string
	files                filer_pb.SeaweedFilerClient
	s3                   *s3.Client
}

// cluster is a master and a volume server that several filer groups share.
type cluster struct {
	t            *testing.T
	weed         string
	dir          string
	env          []string // of the master
	ports        map[string]int
	master       string
	masterServer *process
	masterArgs   []string
	servers      []*server
}

// startCluster starts one filer for each group named, so a group that is named
// three times has three.
func startCluster(t *testing.T, masterEnv []string, groups ...string) *cluster {
	weed, err := framework.FindOrBuildWeedBinary()
	require.NoError(t, err)
	c := &cluster{t: t, weed: weed, dir: t.TempDir(), env: masterEnv, ports: map[string]int{}}

	names := []string{"master", "volume", "admin", "admin1"}
	for i := range groups {
		names = append(names, fmt.Sprint("filer", i), fmt.Sprint("s3", i))
	}
	for i, port := range testutil.MustFreeMiniPorts(t, names) {
		c.ports[names[i]] = port
	}
	for _, dir := range []string{"config", "master", "volume"} {
		require.NoError(t, os.MkdirAll(filepath.Join(c.dir, dir), 0o755))
	}
	require.NoError(t, os.WriteFile(filepath.Join(c.dir, "config", "security.toml"), nil, 0o644))

	c.master = c.address("master")
	c.masterArgs = []string{"master", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", c.port("master"), "-mdir=" + filepath.Join(c.dir, "master"),
		"-peers=none", "-volumeSizeLimitMB=32", "-telemetry=false"}
	c.startMaster()
	c.start("volume", "config", nil, "volume", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", c.port("volume"), "-dir="+filepath.Join(c.dir, "volume"),
		"-max=200", "-master="+c.master)

	for i, group := range groups {
		s := &server{name: fmt.Sprint("filer", i), group: group}
		s.address = c.address(s.name)
		config, store := s.name+".config", filepath.Join(c.dir, s.name+".store")
		require.NoError(t, os.MkdirAll(filepath.Join(c.dir, config), 0o755))
		require.NoError(t, os.MkdirAll(store, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(c.dir, config, "security.toml"), nil, 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(c.dir, config, "filer.toml"), fmt.Appendf(nil, "[leveldb3]\nenabled = true\ndir = %q\n", store), 0o644))
		// each group has its own users
		s3Config, err := testutil.WriteIAMConfig(filepath.Join(c.dir, config), accessKey, secretKey+group)
		require.NoError(t, err)
		s.args = []string{"filer", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", c.port(s.name), "-master=" + c.master, "-filerGroup=" + group,
			"-s3", fmt.Sprint("-s3.port=", c.ports[fmt.Sprint("s3", i)]), "-s3.config=" + s3Config, "-s3.port.iceberg=0", "-s3.port.lance=0"}
		conn, err := grpc.NewClient(fmt.Sprint("127.0.0.1:", c.ports[s.name]+testutil.GrpcPortOffset), grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		s.files = filer_pb.NewSeaweedFilerClient(conn)
		s.s3 = s3.New(s3.Options{
			Region: "us-east-1", BaseEndpoint: aws.String("http://" + c.address(fmt.Sprint("s3", i))), UsePathStyle: true,
			Credentials: credentials.NewStaticCredentialsProvider(accessKey, secretKey+group, ""),
		})
		c.servers = append(c.servers, s)
		c.startServer(s)
	}
	for _, s := range c.servers {
		c.waitReady(s)
	}
	return c
}

func (c *cluster) address(name string) string { return fmt.Sprint("127.0.0.1:", c.ports[name]) }
func (c *cluster) port(name string) string    { return "-port=" + strconv.Itoa(c.ports[name]) }

func (c *cluster) startMaster() {
	c.masterServer = c.start("master", "config", c.env, c.masterArgs...)
	c.t.Cleanup(func() { // the filers stop first, as they wait for a master
		for _, s := range c.servers {
			if s.process != nil {
				s.process.stop()
			}
		}
	})
	for _, port := range []int{c.ports["master"], c.ports["master"] + testutil.GrpcPortOffset} {
		require.True(c.t, testutil.WaitForPort(port, time.Minute), c.logTail("master"))
	}
}

func (c *cluster) startServer(s *server) {
	s.process = c.start(s.name, s.name+".config", nil, s.args...)
}

// waitReady waits until the S3 gateway answers and the master lists the filer.
func (c *cluster) waitReady(s *server) {
	require.Eventually(c.t, func() bool {
		_, err := s.s3.ListBuckets(context.Background(), &s3.ListBucketsInput{})
		return err == nil && c.registered(s)
	}, time.Minute, 100*time.Millisecond, "%s: %s", s.name, c.logTail(s.name))
}

func (c *cluster) registered(s *server) bool {
	for _, node := range c.listNodes(&master_pb.ListClusterNodesRequest{ClientType: "filer", FilerGroup: s.group}) {
		if strings.HasPrefix(node.Address, s.address) {
			return true
		}
	}
	return false
}

func (c *cluster) askMaster(ask func(master_pb.SeaweedClient) error) {
	conn, err := grpc.NewClient(fmt.Sprint("127.0.0.1:", c.ports["master"]+testutil.GrpcPortOffset), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(c.t, err)
	defer conn.Close()
	require.NoError(c.t, ask(master_pb.NewSeaweedClient(conn)))
}

func (c *cluster) listNodes(req *master_pb.ListClusterNodesRequest) (nodes []*master_pb.ListClusterNodesResponse_ClusterNode) {
	c.askMaster(func(client master_pb.SeaweedClient) error {
		resp, err := client.ListClusterNodes(context.Background(), req)
		nodes = resp.GetClusterNodes()
		return err
	})
	return
}

// of returns the servers of one filer group.
func (c *cluster) of(group string) (servers []*server) {
	for _, s := range c.servers {
		if s.group == group {
			servers = append(servers, s)
		}
	}
	return
}

func (c *cluster) start(name, config string, env []string, args ...string) *process {
	log, err := os.OpenFile(filepath.Join(c.dir, name+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	require.NoError(c.t, err)
	cmd := testutil.ServerCommand(c.weed, append([]string{"-config_dir=" + filepath.Join(c.dir, config)}, args...)...)
	cmd.Dir, cmd.Stdout, cmd.Stderr, cmd.Env = c.dir, log, log, append(os.Environ(), env...)
	require.NoError(c.t, cmd.Start())
	p := &process{cmd: cmd, done: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		log.Close()
		close(p.done)
	}()
	c.t.Cleanup(func() {
		p.stop()
		if c.t.Failed() {
			c.t.Logf("%s log tail:\n%s", name, c.logTail(name))
		}
	})
	return p
}

func (p *process) stop() {
	_ = p.cmd.Process.Signal(os.Interrupt)
	select {
	case <-p.done:
	case <-time.After(30 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.done
	}
}

func (c *cluster) logTail(name string) string {
	content, _ := os.ReadFile(filepath.Join(c.dir, name+".log"))
	return string(content[max(0, len(content)-4000):])
}

// shell runs a script in weed shell and returns what it prints, and the error
// it ends with.
func (c *cluster) shell(group, script string) string {
	output, err := c.runShell(script, "-filerGroup="+group)
	if err != nil {
		return output + "\n" + err.Error()
	}
	return output
}

// shellAt runs a script that has to succeed on one filer.
func (c *cluster) shellAt(s *server, script string) string {
	c.t.Helper()
	output, err := c.runShell(script, "-filerGroup="+s.group, "-filer="+s.address)
	require.NoError(c.t, err, "%s on %s: %s", script, s.name, output)
	return output
}

func (c *cluster) runShell(script string, args ...string) (string, error) {
	cmd := exec.Command(c.weed, append([]string{"-config_dir=" + filepath.Join(c.dir, "config"), "shell", "-master=" + c.master}, args...)...)
	cmd.Stdin = strings.NewReader(script + "\nexit\n")
	output, err := cmd.CombinedOutput()
	return string(output), err
}

// startAdmin starts one admin server and one worker for the whole cluster.
func (c *cluster) startAdmin() {
	c.startAdminServer("admin")
	c.startWorker("worker", "admin")
	require.Eventually(c.t, func() bool {
		workers := c.workersOf("admin")
		return strings.Contains(workers, "s3_lifecycle") && strings.Contains(workers, "admin_script")
	}, time.Minute, 100*time.Millisecond, "admin: %s\nworker: %s", c.logTail("admin"), c.logTail("worker"))
}

func (c *cluster) startAdminServer(name string) *process {
	require.NoError(c.t, os.MkdirAll(filepath.Join(c.dir, name), 0o755))
	return c.start(name, "config", nil, "admin", c.port(name), "-port.legacy=0", "-master="+c.master, "-dataDir="+filepath.Join(c.dir, name))
}

func (c *cluster) startWorker(name, admin string) {
	require.NoError(c.t, os.MkdirAll(filepath.Join(c.dir, name), 0o755))
	c.start(name, "config", nil, "worker", "-admin="+c.address(admin), "-jobType=all", "-workingDir="+filepath.Join(c.dir, name))
}

// workersOf returns what an admin server says about its workers, empty if it
// does not answer.
func (c *cluster) workersOf(admin string) string {
	return c.ask(admin, "/api/plugin/workers")
}

func (c *cluster) ask(admin, path string) string {
	resp, err := http.Get("http://" + c.address(admin) + path)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return string(body)
}

// admin sends a request to the admin server, to the pages of a filer group if
// one is given, and decodes the answer into out if that is not nil.
func (c *cluster) admin(group, method, path string, in, out any) {
	c.t.Helper()
	body, err := json.Marshal(in)
	require.NoError(c.t, err)
	prefix := ""
	if group != "" {
		prefix = "/filer-group/" + group
	}
	req, err := http.NewRequest(method, "http://"+c.address("admin")+prefix+path, bytes.NewReader(body))
	require.NoError(c.t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(c.t, err)
	defer resp.Body.Close()
	content, err := io.ReadAll(resp.Body)
	require.NoError(c.t, err)
	require.Equal(c.t, 2, resp.StatusCode/100, "%s %s%s: %d %s", method, prefix, path, resp.StatusCode, content)
	switch out := out.(type) {
	case nil:
	case *string:
		*out = string(content)
	default:
		require.NoError(c.t, json.Unmarshal(content, out), "%s", content)
	}
}

type jobRun struct {
	Detected int    `json:"detected_count"`
	Success  int    `json:"success_count"`
	Errors   int    `json:"error_count"`
	Problem  string `json:"detection_error"`
}

func (c *cluster) runJobs(jobType string) (run jobRun) {
	c.t.Helper()
	c.admin("", http.MethodPost, "/api/plugin/job-types/"+jobType+"/run", map[string]any{"timeout_seconds": 300}, &run)
	return
}
