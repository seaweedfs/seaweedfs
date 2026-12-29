package erasure_coding

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	overlapVolumeServers = 4
	overlapWorkers       = 2
	// More volumes than the two workers encode at once, so that some still wait
	// when the scheduled run starts.
	overlapVolumes  = 15
	overlapFiles    = 300
	overlapFileSize = 3 << 20
	overlapInterval = 20 * time.Second
)

// TestRunBeforeScheduledRunKeepsEcVolumes presses Run for erasure coding about a
// second before the scheduled run is due, on a cluster of a master, volume
// servers, an admin and workers that are all separate processes. Nothing holds
// or delays a job. Every volume must be encoded, by one job only, and every
// file must still be readable after the jobs end.
func TestRunBeforeScheduledRunKeepsEcVolumes(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	c := startOverlapCluster(t)
	base := make([]byte, overlapFileSize)
	rand.New(rand.NewSource(1)).Read(base)

	const collection = "ec"
	c.setMinSizeMB(1 << 20) // nothing qualifies while the volumes fill
	fids := c.fill(collection, base)
	time.Sleep(7 * time.Second) // the master learns the sizes from heartbeats

	require.Eventually(t, func() bool {
		left := c.untilScheduledRun()
		return left >= 700*time.Millisecond && left <= 1200*time.Millisecond
	}, 5*overlapInterval, 100*time.Millisecond, "no scheduled run is due")
	c.setMinSizeMB(1)
	detected := c.pressRunAndWait()
	require.Greater(t, detected, 4*overlapWorkers, "too few volumes to have any waiting (is the disk of %s over 90%% full?)", c.dir)
	waiting := c.waitingAtScheduledRun()
	require.Positive(t, waiting, "no scheduled run started while jobs of the manual run waited, so nothing was tested")

	jobs := c.jobsOf(fids)
	require.Len(t, jobs, overlapVolumes, "volumes that a job encoded")
	twice := 0
	for vid, list := range jobs {
		assert.Contains(t, strings.Join(list, "\n"), ": job_state_succeeded: ", "volume %s is not encoded", vid)
		if len(list) > 1 {
			twice++
		}
	}
	lost := c.unreadable(fids, base)
	t.Logf("%d volumes detected, %d waited when the scheduled run started, %d encoded by two jobs, %d lost", detected, waiting, twice, len(lost))
	assert.Zero(t, twice, "volumes encoded by two jobs")
	for vid, files := range lost {
		t.Errorf("volume %s is lost: %d files unreadable on every server, files left on disk: %v\n  %s",
			vid, files, c.filesOnDisk(collection, vid), strings.Join(jobs[vid], "\n  "))
	}
}

type overlapCluster struct {
	t       *testing.T
	dir     string
	master  string
	admin   string
	volumes []string
	config  map[string]any
}

func startOverlapCluster(t *testing.T) *overlapCluster {
	weed := os.Getenv("WEED_BINARY")
	if weed == "" {
		weed = findWeedBinary()
	}
	require.NotEmpty(t, weed, "weed binary not found")
	ports, err := testutil.AllocateMiniPorts(2 + overlapVolumeServers)
	require.NoError(t, err)

	c := &overlapCluster{t: t, dir: t.TempDir()}
	start := func(name string, args ...string) {
		dir := filepath.Join(c.dir, name)
		require.NoError(t, os.MkdirAll(dir, 0o755))
		log, err := os.Create(filepath.Join(c.dir, name+".log"))
		require.NoError(t, err)
		cmd := exec.Command(weed, append([]string{"-logtostderr=true"}, args...)...)
		cmd.Dir, cmd.Stdout, cmd.Stderr = dir, log, log
		cmd.Env = append(os.Environ(), "HOME="+dir)
		require.NoError(t, cmd.Start())
		t.Cleanup(func() {
			cmd.Process.Kill()
			cmd.Wait()
			log.Close()
		})
	}
	addr := func(i int) string { return fmt.Sprintf("127.0.0.1:%d", ports[i]) }

	c.master = "http://" + addr(0)
	start("master", "master", fmt.Sprintf("-port=%d", ports[0]), "-ip=127.0.0.1", "-ip.bind=127.0.0.1", "-mdir=.", "-volumeSizeLimitMB=64", "-peers=none")
	require.NoError(t, waitForServer(addr(0), 30*time.Second))
	for i := 0; i < overlapVolumeServers; i++ {
		start(fmt.Sprintf("volume%d", i), "volume", fmt.Sprintf("-port=%d", ports[2+i]), "-ip=127.0.0.1", "-ip.bind=127.0.0.1",
			"-dir=.", "-max=100", "-master="+addr(0), fmt.Sprintf("-rack=rack%d", i))
		c.volumes = append(c.volumes, "http://"+addr(2+i))
	}
	for i := range c.volumes {
		require.NoError(t, waitForServer(addr(2+i), 30*time.Second))
	}

	c.admin = "http://" + addr(1)
	start("admin", "admin", fmt.Sprintf("-port=%d", ports[1]), "-master="+addr(0), "-dataDir=.", "-ip=127.0.0.1")
	require.NoError(t, waitForServer(addr(1), 30*time.Second))
	for i := 0; i < overlapWorkers; i++ {
		start(fmt.Sprintf("worker%d", i), "worker", "-admin="+addr(1), "-jobType=erasure_coding", "-workingDir=.")
	}
	require.Eventually(t, func() bool {
		var workers []any
		return c.get(c.admin+"/api/plugin/workers", &workers) == nil && len(workers) == overlapWorkers
	}, 30*time.Second, 200*time.Millisecond, "workers did not connect")
	require.NoError(t, c.get(c.admin+"/api/plugin/job-types/erasure_coding/config", &c.config))
	return c
}

func (c *overlapCluster) call(method, url string, body, out any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(method, url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s %s: %s: %s", method, url, resp.Status, answer)
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(answer, out)
}

func (c *overlapCluster) get(url string, out any) error { return c.call(http.MethodGet, url, nil, out) }

// setMinSizeMB saves the job type's settings: a short interval, and volumes
// that qualify as soon as they have the given size.
func (c *overlapCluster) setMinSizeMB(size int) {
	section := func(camel, snake string) map[string]any {
		m, _ := c.config[camel].(map[string]any)
		if m == nil {
			m, _ = c.config[snake].(map[string]any)
		}
		if m == nil {
			m = map[string]any{}
		}
		delete(c.config, snake)
		c.config[camel] = m
		return m
	}
	runtime := section("adminRuntime", "admin_runtime")
	delete(runtime, "detection_interval_minutes")
	delete(runtime, "detection_interval_seconds")
	runtime["enabled"], runtime["detectionIntervalMinutes"], runtime["detectionIntervalSeconds"] = true, 1, int(overlapInterval.Seconds())
	worker := section("workerConfigValues", "worker_config_values")
	worker["quiet_for_seconds"] = map[string]any{"int64Value": "0"}
	worker["fullness_ratio"] = map[string]any{"doubleValue": 0}
	worker["min_size_mb"] = map[string]any{"int64Value": fmt.Sprint(size)}
	delete(c.config, "updatedAt")
	delete(c.config, "updated_at")
	require.NoError(c.t, c.call(http.MethodPut, c.admin+"/api/plugin/job-types/erasure_coding/config", c.config, nil))
}

// fill writes the files and returns their ids. File i holds base
// with i in its first 8 bytes.
func (c *overlapCluster) fill(collection string, base []byte) []string {
	require.NoError(c.t, c.get(fmt.Sprintf("%s/vol/grow?collection=%s&count=%d&replication=000", c.master, collection, overlapVolumes), nil))
	fids, errs := make([]string, overlapFiles), make([]error, overlapFiles)
	inParallel(4, overlapFiles, func(i int) {
		var assigned struct{ Fid, Url string }
		if errs[i] = c.get(c.master+"/dir/assign?collection="+collection, &assigned); errs[i] != nil {
			return
		}
		data := bytes.Clone(base)
		binary.BigEndian.PutUint64(data, uint64(i))
		resp, err := http.Post("http://"+assigned.Url+"/"+assigned.Fid, "application/octet-stream", bytes.NewReader(data))
		if errs[i] = err; err != nil {
			return
		}
		resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			errs[i] = fmt.Errorf("upload %s: %s", assigned.Fid, resp.Status)
		}
		fids[i] = assigned.Fid
	})
	for _, err := range errs {
		require.NoError(c.t, err)
	}
	return fids
}

func (c *overlapCluster) untilScheduledRun() time.Duration {
	var states []struct {
		JobType         string     `json:"job_type"`
		NextDetectionAt *time.Time `json:"next_detection_at"`
	}
	require.NoError(c.t, c.get(c.admin+"/api/plugin/scheduler-states", &states))
	for _, s := range states {
		if s.JobType == "erasure_coding" && s.NextDetectionAt != nil {
			return time.Until(*s.NextDetectionAt)
		}
	}
	return 0
}

// pressRunAndWait does what the Run button does, waits until no job is active
// any more, and returns how many volumes the run found.
func (c *overlapCluster) pressRunAndWait() int {
	var result struct {
		Detected int `json:"detected_count"`
	}
	require.NoError(c.t, c.call(http.MethodPost, c.admin+"/api/plugin/job-types/erasure_coding/run", map[string]any{"timeout_seconds": 300}, &result))
	quiet := 0
	require.Eventually(c.t, func() bool {
		quiet++
		for _, job := range c.jobs() {
			if !regexp.MustCompile("succe|fail|cancel").MatchString(job.State) {
				quiet = 0
			}
		}
		return quiet >= 5
	}, 2*time.Minute, time.Second, "jobs are still active")
	return result.Detected
}

// waitingAtScheduledRun returns how many jobs were queued and not yet given to a
// worker when a scheduled run started, the highest number if several did. The
// admin records the start of a scheduled run also if it then skips the run.
func (c *overlapCluster) waitingAtScheduledRun() int {
	var activities []struct {
		JobID      string    `json:"job_id"`
		Source     string    `json:"source"`
		Stage      string    `json:"stage"`
		OccurredAt time.Time `json:"occurred_at"`
	}
	require.NoError(c.t, c.get(c.admin+"/api/plugin/activities?job_type=erasure_coding&limit=4000", &activities))
	queued, started, runs := map[string]time.Time{}, map[string]time.Time{}, []time.Time{}
	for _, a := range activities {
		switch {
		case a.Source == "admin_scheduler" && a.Stage == "detecting":
			runs = append(runs, a.OccurredAt)
		case a.Stage == "queued":
			queued[a.JobID] = a.OccurredAt
		case a.Stage == "assigned":
			started[a.JobID] = a.OccurredAt
		}
	}
	most := 0
	for _, run := range runs {
		waiting := 0
		for job, at := range queued {
			if at.Before(run) && started[job].After(run) {
				waiting++
			}
		}
		most = max(most, waiting)
	}
	return most
}

type overlapJob struct {
	JobID    string `json:"job_id"`
	State    string `json:"state"`
	WorkerID string `json:"worker_id"`
	VolumeID uint32 `json:"volume_id"`
	Message  string `json:"message"`
}

func (c *overlapCluster) jobs() (jobs []overlapJob) {
	require.NoError(c.t, c.get(c.admin+"/api/plugin/jobs?job_type=erasure_coding&limit=1000", &jobs))
	return jobs
}

// jobsOf returns, per volume that holds one of the files, the jobs a worker ran.
func (c *overlapCluster) jobsOf(fids []string) map[string][]string {
	volumes, ran := map[string]bool{}, map[string][]string{}
	for _, fid := range fids {
		volumes[strings.Split(fid, ",")[0]] = true
	}
	for _, job := range c.jobs() {
		if vid := fmt.Sprint(job.VolumeID); job.WorkerID != "" && volumes[vid] {
			ran[vid] = append(ran[vid], fmt.Sprintf("job %s: %s: %s", job.JobID, job.State, job.Message))
		}
	}
	return ran
}

// unreadable returns, per volume, how many files no volume server can return.
func (c *overlapCluster) unreadable(fids []string, base []byte) map[string]int {
	client := &http.Client{Timeout: 10 * time.Second}
	read := func(i int) bool {
		for _, server := range c.volumes {
			resp, err := client.Get(server + "/" + fids[i])
			if err != nil {
				continue
			}
			data, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err == nil && resp.StatusCode == http.StatusOK && len(data) == len(base) &&
				binary.BigEndian.Uint64(data) == uint64(i) && bytes.Equal(data[8:], base[8:]) {
				return true
			}
		}
		return false
	}
	var mu sync.Mutex
	lost := map[string]int{}
	inParallel(8, len(fids), func(i int) {
		for attempt := 0; attempt < 10; attempt++ {
			if read(i) {
				return
			}
			time.Sleep(time.Second)
		}
		mu.Lock()
		defer mu.Unlock()
		lost[strings.Split(fids[i], ",")[0]]++
	})
	return lost
}

// filesOnDisk lists the .dat and shard files that any volume server still has.
func (c *overlapCluster) filesOnDisk(collection, vid string) []string {
	found := []string{}
	for i := range c.volumes {
		matches, _ := filepath.Glob(filepath.Join(c.dir, fmt.Sprintf("volume%d", i), collection+"_"+vid+".*"))
		for _, m := range matches {
			if ext := filepath.Ext(m); ext == ".dat" || regexp.MustCompile(`^\.ec\d\d$`).MatchString(ext) {
				found = append(found, fmt.Sprintf("volume%d/%s", i, filepath.Base(m)))
			}
		}
	}
	return found
}

func inParallel(workers, n int, do func(i int)) {
	next := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				do(i)
			}
		}()
	}
	for i := 0; i < n; i++ {
		next <- i
	}
	close(next)
	wg.Wait()
}
