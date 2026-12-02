package postgres_flat

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/seaweedfs/seaweedfs/test/testutil"
	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/util/pgxutil"
	"github.com/stretchr/testify/require"
)

const (
	accessKey = "pgflat_access_key"
	secretKey = "pgflat_secret_key"
)

// cluster is a "weed mini" whose filer keeps its metadata in a postgres_flat
// store, in a schema of its own.
type cluster struct {
	t          *testing.T
	baseDir    string
	weedBinary string
	filerAddr  string
	s3Endpoint string
	configDir  string
	s3Config   string
	db         *sql.DB
}

func startCluster(t *testing.T) *cluster {
	pg := store_test.NewPostgresTestDatabase(t)
	weedBinary, err := framework.FindOrBuildWeedBinary()
	require.NoError(t, err)

	c := &cluster{t: t, baseDir: t.TempDir(), weedBinary: weedBinary}
	configDir := filepath.Join(c.baseDir, "config")
	dataDir := filepath.Join(c.baseDir, "data")
	for _, d := range []string{configDir, dataDir} {
		require.NoError(t, os.MkdirAll(d, 0o755))
	}
	require.NoError(t, os.WriteFile(filepath.Join(configDir, "filer.toml"), []byte(filerToml(pg)), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(configDir, "security.toml"), nil, 0o644))
	s3Config, err := testutil.WriteIAMConfig(configDir, accessKey, secretKey)
	require.NoError(t, err)
	c.configDir, c.s3Config = configDir, s3Config

	dsn, _ := pgxutil.BuildDSN(pg)
	c.db, err = sql.Open("pgx", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { c.db.Close() })

	ports := testutil.MustFreeMiniPorts(t, []string{"master", "volume", "filer", "s3", "admin"})
	c.filerAddr = fmt.Sprintf("127.0.0.1:%d", ports[2])
	c.s3Endpoint = fmt.Sprintf("http://127.0.0.1:%d", ports[3])
	args := append([]string{
		"-config_dir=" + configDir,
		"mini",
		"-dir=" + dataDir,
		"-ip=127.0.0.1",
		"-ip.bind=127.0.0.1",
		"-master.port=" + strconv.Itoa(ports[0]),
		"-master.peers=none",
		"-master.volumeSizeLimitMB=32",
		"-master.telemetry=false",
		"-volume.port=" + strconv.Itoa(ports[1]),
		"-volume.max=8",
		"-filer.port=" + strconv.Itoa(ports[2]),
		"-s3.port=" + strconv.Itoa(ports[3]),
		"-s3.config=" + s3Config,
		"-s3.port.iceberg=0",
		"-s3.port.lance=0",
		"-webdav=false",
		"-admin.ui=false",
	}, testutil.MiniAdminArgs(ports[4])...)
	c.waitForS3("mini", c.start(t, "mini", args...), c.s3Client())
	return c
}

// startS3Gateway runs another S3 gateway on the cluster's filer.
func (c *cluster) startS3Gateway(name string, extraArgs ...string) *s3.Client {
	port := testutil.MustFreeMiniPort(c.t, name)
	args := append([]string{"-config_dir=" + c.configDir, "s3", "-filer=" + c.filerAddr, "-ip.bind=127.0.0.1",
		"-port=" + strconv.Itoa(port), "-config=" + c.s3Config, "-port.iceberg=0", "-port.lance=0"}, extraArgs...)
	client := c.s3ClientAt(fmt.Sprintf("http://127.0.0.1:%d", port))
	c.waitForS3(name, c.start(c.t, name, args...), client)
	return client
}

func (c *cluster) waitForS3(name string, done <-chan struct{}, client *s3.Client) {
	deadline := time.Now().Add(testutil.SeaweedMiniStartupTimeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := client.ListBuckets(ctx, &s3.ListBucketsInput{})
		cancel()
		if err == nil {
			return
		}
		if exited(done) || time.Now().After(deadline) {
			c.t.Fatalf("%s not ready: %v\n%s", name, err, c.logTail(name))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func filerToml(pg pgxutil.DSNOptions) string {
	return fmt.Sprintf(`[postgres_flat]
enabled = true
hostname = %q
port = %d
username = %q
password = %q
database = %q
schema = %q
sslmode = "disable"
`, pg.Hostname, pg.Port, pg.User, pg.Password, pg.Database, pg.Schema)
}

// start runs a weed command until the test ends, logging to <baseDir>/<name>.log.
// The returned channel is closed once the command exits.
func (c *cluster) start(t *testing.T, name string, args ...string) <-chan struct{} {
	log, err := os.Create(filepath.Join(c.baseDir, name+".log"))
	require.NoError(t, err)
	cmd := exec.Command(c.weedBinary, args...)
	cmd.Dir = c.baseDir
	cmd.Stdout = log
	cmd.Stderr = log
	require.NoError(t, cmd.Start())
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		stop(cmd, done)
		log.Close()
		if t.Failed() {
			t.Logf("%s log tail:\n%s", name, c.logTail(name))
		}
	})
	return done
}

func stop(cmd *exec.Cmd, done <-chan struct{}) {
	if exited(done) {
		return
	}
	_ = cmd.Process.Signal(os.Interrupt)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		<-done
	}
}

func exited(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

func (c *cluster) logTail(name string) string {
	data, _ := os.ReadFile(filepath.Join(c.baseDir, name+".log"))
	if len(data) > 8192 {
		data = data[len(data)-8192:]
	}
	return string(data)
}

func (c *cluster) s3Client() *s3.Client {
	return c.s3ClientAt(c.s3Endpoint)
}

func (c *cluster) s3ClientAt(endpoint string) *s3.Client {
	cfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion("us-east-1"),
		config.WithRetryMaxAttempts(1),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(accessKey, secretKey, "")),
	)
	require.NoError(c.t, err)
	return s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
}

// paths returns the path column of a table, in order, under a prefix.
func (c *cluster) paths(t *testing.T, table, prefix string) []string {
	t.Helper()
	rows, err := c.db.Query(fmt.Sprintf(`SELECT path FROM "%s" WHERE starts_with(path, $1) ORDER BY path`, table), prefix)
	require.NoError(t, err)
	defer rows.Close()
	var paths []string
	for rows.Next() {
		var p string
		require.NoError(t, rows.Scan(&p))
		paths = append(paths, p)
	}
	require.NoError(t, rows.Err())
	return paths
}

func (c *cluster) tableExists(t *testing.T, table string) bool {
	t.Helper()
	var exists bool
	require.NoError(t, c.db.QueryRow(`SELECT to_regclass(quote_ident($1)) IS NOT NULL`, table).Scan(&exists))
	return exists
}

func (c *cluster) count(t *testing.T, query string, args ...interface{}) int {
	t.Helper()
	var n int
	require.NoError(t, c.db.QueryRow(query, args...).Scan(&n))
	return n
}

// eventually retries check until it passes or the timeout ends; the filer
// creates and drops bucket tables from its metadata events.
func eventually(t *testing.T, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// filerList pages through a directory listing of the filer's HTTP API.
func (c *cluster) filerList(t *testing.T, dir string, pageSize int) []string {
	t.Helper()
	var names []string
	last := ""
	for {
		req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("http://%s%s/?limit=%d&lastFileName=%s", c.filerAddr, dir, pageSize, url.QueryEscape(last)), nil)
		require.NoError(t, err)
		req.Header.Set("Accept", "application/json")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		var page struct {
			Entries               []struct{ FullPath string }
			LastFileName          string
			ShouldDisplayLoadMore bool
		}
		err = json.NewDecoder(resp.Body).Decode(&page)
		resp.Body.Close()
		require.NoError(t, err)
		for _, e := range page.Entries {
			names = append(names, e.FullPath[strings.LastIndex(e.FullPath, "/")+1:])
		}
		if !page.ShouldDisplayLoadMore {
			return names
		}
		last = page.LastFileName
	}
}
