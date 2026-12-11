package master

import (
	"log"
	"os"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

func lifecycleFailStop(logger *log.Logger) lifecycle.PersistenceFailureHandler {
	var once sync.Once
	return func(failure *lifecycle.RecordPersistenceError) {
		once.Do(func() {
			// Arm termination before touching the logger: its writer or output
			// mutex may be blocked. ERROR delivery is best effort in that case.
			time.AfterFunc(time.Second, func() { os.Exit(authority.ExitDurabilityUnknown) })
			logger.Printf("ERROR reason=lifecycle_persist_failed lifecycle persistence failure store=%q record=%q error=%q; exiting so the supervisor restarts from durable state", failure.Store, failure.Record, failure.Err)
			// A graceful close can wait on the writer that discovered the error.
			// The supervisor restarts; Open establishes the recovery barriers.
			os.Exit(authority.ExitDurabilityUnknown)
		})
	}
}
