package main

import (
	"strings"
	"testing"
)

func phase150RequiredBlockvolumeArgs() []string {
	return []string{
		"--master=127.0.0.1:9333",
		"--server-id=m02",
		"--volume-id=v1",
		"--replica-id=r1",
		"--data-addr=127.0.0.1:19101",
		"--ctrl-addr=127.0.0.1:19102",
	}
}

func TestPhase150_BlockvolumeDurableWALMultiBlockFlagDefaultFalse(t *testing.T) {
	f, err := parseFlags(phase150RequiredBlockvolumeArgs())
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	if f.durableWALMultiBlockRecords {
		t.Fatal("durableWALMultiBlockRecords default=true, want false")
	}
}

func TestPhase150_BlockvolumeDurableWALMultiBlockFlagRequiresWalstore(t *testing.T) {
	args := append(phase150RequiredBlockvolumeArgs(),
		"--durable-root=/tmp/sw-block",
		"--durable-wal-multiblock-records",
	)
	if _, err := parseFlags(args); err == nil || !strings.Contains(err.Error(), "requires --durable-impl=walstore") {
		t.Fatalf("parseFlags: err=%v; want the walstore requirement error", err)
	}
}

func TestPhase150_BlockvolumeDurableWALMultiBlockFlagParsesOptIn(t *testing.T) {
	args := append(phase150RequiredBlockvolumeArgs(),
		"--durable-root=/tmp/sw-block",
		"--durable-impl=walstore",
		"--durable-wal-multiblock-records",
	)
	f, err := parseFlags(args)
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	if !f.durableWALMultiBlockRecords {
		t.Fatal("durableWALMultiBlockRecords=false, want true")
	}
}

func TestPhase152_BlockvolumeDurableWALRecoveryTestDisableFlusherFlag(t *testing.T) {
	args := append(phase150RequiredBlockvolumeArgs(),
		"--durable-root=/tmp/sw-block",
		"--durable-impl=walstore",
		"--durable-wal-recovery-test-disable-flusher",
	)
	f, err := parseFlags(args)
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	if !f.durableWALRecoveryTestDisableFlusher {
		t.Fatal("durableWALRecoveryTestDisableFlusher=false, want true")
	}
}

func TestPhase152_BlockvolumeDurableWALRecoveryTestDisableFlusherRequiresWalstore(t *testing.T) {
	args := append(phase150RequiredBlockvolumeArgs(),
		"--durable-root=/tmp/sw-block",
		"--durable-wal-recovery-test-disable-flusher",
	)
	if _, err := parseFlags(args); err == nil || !strings.Contains(err.Error(), "requires --durable-impl=walstore") {
		t.Fatalf("parseFlags: err=%v; want the walstore requirement error", err)
	}
}

func TestPhase167_BlockvolumeRejectsUnknownDurableImpl(t *testing.T) {
	args := append(phase150RequiredBlockvolumeArgs(), "--durable-impl=parallel-looking")
	if _, err := parseFlags(args); err == nil {
		t.Fatal("parseFlags succeeded; want unknown durable impl rejected")
	}
}
