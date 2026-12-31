package dash

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// schedulerElection picks one of the admin servers that manage the same filer
// groups to schedule the jobs. The others stand by, without workers.
type schedulerElection struct {
	masterClient *wdclient.MasterClient
	lockName     string
	clientName   string
	lock         *adminPresenceLock
	other        atomic.Value // string, the admin server that has the lock
}

func newSchedulerElection(masterClient *wdclient.MasterClient, filerGroup string) *schedulerElection {
	lockName := cluster.AdminSchedulerLockName
	if filerGroup != "" {
		lockName += "/" + filerGroup
	}
	host, _ := os.Hostname()
	// Two containers on one host can have the same host name and pid.
	clientName := fmt.Sprintf("admin server %s (pid %d, id %08x)", host, os.Getpid(), rand.Uint32())
	return &schedulerElection{
		masterClient: masterClient,
		lockName:     lockName,
		clientName:   clientName,
		lock:         newAdminLock(masterClient, lockName, clientName),
	}
}

// Status tells whether this server schedules the jobs, and if not which other
// one does, if that is known.
func (e *schedulerElection) Status() (active bool, other string) {
	if e == nil || e.lock.locker.HasLease() {
		return true, ""
	}
	other, _ = e.other.Load().(string)
	return false, other
}

// Run takes part in the election until ctx ends. It keeps calling onStandby while
// another server has the lock: a worker may have been connecting the last time.
func (e *schedulerElection) Run(ctx context.Context, onStandby func()) {
	e.lock.Start()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	known := ""
	for {
		if other, err := e.findOther(ctx); err == nil {
			if other != known {
				known = other
				e.other.Store(other)
				if other != "" {
					glog.V(0).Infof("%s schedules the jobs, this admin server stands by", other)
				}
			}
			if other != "" {
				onStandby()
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (e *schedulerElection) findOther(ctx context.Context) (other string, err error) {
	if e.lock.locker.HasLease() {
		return "", nil
	}
	err = e.masterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		rpcCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		resp, err := client.GetAdminLockStatus(rpcCtx, &master_pb.GetAdminLockStatusRequest{LockName: e.lockName})
		if err == nil && resp.IsLocked && resp.ClientName != e.clientName {
			other = resp.ClientName
		}
		return err
	})
	return
}

func (e *schedulerElection) Stop() {
	if e != nil {
		e.lock.Stop()
	}
}
