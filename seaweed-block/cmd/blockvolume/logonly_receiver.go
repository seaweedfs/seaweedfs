package main

// Proof of concept, not for merge: a log-only receiver for the replica
// role, and the operator's trim through a P written to a request file.

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/logonly"
)

// logOnlyDir is the log-only store's directory beside the volume's files.
func logOnlyDir(f flags) string {
	return filepath.Join(f.durableRoot, f.volumeID+".logonly")
}

// openLogOnlyReceiver opens (or creates at --log-only-anchor) the volume's
// log-only store and starts its trim watcher: writing a P to
// <dir>/trim-to trims through it, and <dir>/trim-result answers.
func openLogOnlyReceiver(f flags, geometry storage.LogicalStorage) (*logonly.Store, error) {
	if f.durableRoot == "" {
		return nil, fmt.Errorf("--receiver=log-only needs --durable-root")
	}
	dir := logOnlyDir(f)
	s, err := logonly.Open(dir, logonly.Options{Anchor: f.logOnlyAnchor, NumBlocks: geometry.NumBlocks(), BlockSize: geometry.BlockSize(), Prealloc: f.logOnlyPrealloc})
	if err != nil {
		return nil, fmt.Errorf("log-only receiver %s: %w", dir, err)
	}
	R, S, H := s.Boundaries()
	log.Printf("log-only receiver %s: anchor %d R=%d S=%d H=%d", dir, s.Anchor(), R, S, H)
	go watchTrimRequests(dir, s)
	return s, nil
}

func watchTrimRequests(dir string, s *logonly.Store) {
	req := filepath.Join(dir, "trim-to")
	for range time.Tick(time.Second) {
		b, err := os.ReadFile(req)
		if err != nil {
			continue
		}
		_ = os.Remove(req)
		p, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
		var answer string
		if err == nil {
			err = s.TrimThrough(p)
		}
		R, S, H := s.Boundaries()
		if err != nil {
			answer = fmt.Sprintf("refused %q: %v; anchor %d R=%d S=%d H=%d bytes %d\n", strings.TrimSpace(string(b)), err, s.Anchor(), R, S, H, s.DiskBytes())
		} else {
			answer = fmt.Sprintf("ok %d; R=%d S=%d H=%d bytes %d\n", p, R, S, H, s.DiskBytes())
		}
		log.Printf("log-only receiver trim: %s", strings.TrimSpace(answer))
		_ = os.WriteFile(filepath.Join(dir, "trim-result"), []byte(answer), 0o644)
	}
}
