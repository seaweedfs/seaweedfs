//go:build unix

package erasure_coding_test

import (
	"os"
	"os/exec"
	"sync"
	"syscall"
	"testing"

	erasure_coding "github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Disks with one index directory append to one journal, each through a handle
// of its own. None may write over, or cut off, what another one recorded.
func TestEcjSharedByDisksKeepsAllRecords(t *testing.T) {
	// The file size limit below applies to the whole process, the log that go
	// test keeps included, so it is set in a process of its own.
	const childEnv = "SEAWEEDFS_TEST_ECJ_SHARED_CHILD"
	if os.Getenv(childEnv) == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestEcjSharedByDisksKeepsAllRecords$", "-test.v")
		cmd.Env = append(os.Environ(), childEnv+"=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		require.Contains(t, string(out), "--- PASS: TestEcjSharedByDisksKeepsAllRecords")
		return
	}

	const n = 100
	dir := t.TempDir()
	var ecx []byte
	for id := types.NeedleId(1); id <= 2*n+2; id++ {
		ecx = append(ecx, makeNeedleMapEntry(id, types.ToOffset(int64(id)*8), types.Size(100))...)
	}
	onA, base := mountEcVolume(t, dir, ecx, nil)
	defer onA.Close()
	onB, err := erasure_coding.NewEcVolume("hdd", t.TempDir(), dir, "", 7)
	require.NoError(t, err)
	defer onB.Close()

	var wg sync.WaitGroup
	for i, ev := range []*erasure_coding.EcVolume{onA, onB} {
		wg.Go(func() {
			for id := i*n + 1; id <= (i+1)*n; id++ {
				assert.NoError(t, ev.DeleteNeedleFromEcx(types.NeedleId(id)))
			}
		})
	}
	wg.Wait()
	require.Len(t, readEcjRecords(t, base+".ecj"), 2*n)

	// onB's record is one that onA has not seen
	require.NoError(t, onB.DeleteNeedleFromEcx(2*n+1))

	// the disk has no room for one more
	var limit syscall.Rlimit
	require.NoError(t, syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit))
	full := limit
	full.Cur = (2*n + 1) * types.NeedleIdSize
	require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &full))
	deleteErr := onA.DeleteNeedleFromEcx(2*n + 2)
	require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit))
	require.Error(t, deleteErr)
	assert.Len(t, readEcjRecords(t, base+".ecj"), 2*n+1)
}
