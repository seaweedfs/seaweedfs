package durable

import (
	"bytes"
	"context"
	"errors"
	"log"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type cutWorkFiler struct {
	*chunkstore.MemFiler
	active, prepared atomic.Bool
	mode             string
}

func (f *cutWorkFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if f.active.Load() {
		p := path.Join(dir, name)
		if strings.Contains(p, "/root/") || strings.Contains(p, "/seg/") {
			time.Sleep(20 * time.Millisecond)
			if f.mode == "manifest" {
				return nil, errors.New("manifest read interrupted")
			}
		}
		if f.prepared.Load() && strings.Contains(p, "/pool/") {
			time.Sleep(20 * time.Millisecond)
			return nil, errors.New("commit lookup interrupted")
		}
	}
	return f.MemFiler.LookupEntry(ctx, dir, name)
}
func (f *cutWorkFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, excl bool) error {
	if f.active.Load() && strings.Contains(path.Join(dir, e.Name), "/seg/") {
		time.Sleep(20 * time.Millisecond)
		f.prepared.Store(true)
		if f.mode == "segments" {
			return errors.New("segment write interrupted")
		}
	}
	return f.MemFiler.CreateEntry(ctx, dir, e, excl)
}
func TestFailedLayoutCutLogsRepeatedPreparationTime(t *testing.T) {
	for _, mode := range []string{"manifest", "segments", "commit"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			f := &cutWorkFiler{MemFiler: chunkstore.NewMemFiler(), mode: mode}
			b := &kzLayoutBlobs{b: map[string][]byte{}}
			cat, err := chunkstore.NewBCatalog(f, b, "/cut-work")
			if err != nil {
				t.Fatal(err)
			}
			id, err := layout.NewVolumeID()
			if err != nil {
				t.Fatal(err)
			}
			ref := chunkstore.VolumeRef{Name: "v1", ID: id}
			if _, err := cat.CreateVolume(ctx, ref, layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096}); err != nil {
				t.Fatal(err)
			}
			p := kzProvider(t, t.TempDir(), &kzLayout{cat: cat, ref: ref, blobs: b})
			if _, err := p.EnsureStorage("v1"); err != nil {
				t.Fatal(err)
			}
			if _, err := p.RecoverVolume(ctx, "v1"); err != nil {
				t.Fatal(err)
			}
			if _, err := p.Backend("v1").Write(ctx, 0, bytes.Repeat([]byte{0x11}, 4096)); err != nil {
				t.Fatal(err)
			}
			if _, err := p.CaptureVolume(ctx, "v1"); err != nil {
				t.Fatal(err)
			}
			if _, err := p.Backend("v1").Write(ctx, 0, bytes.Repeat([]byte{0x42}, 4096)); err != nil {
				t.Fatal(err)
			}
			old := log.Writer()
			var out bytes.Buffer
			log.SetOutput(&out)
			defer log.SetOutput(old)
			f.active.Store(true)
			if _, err := p.CaptureVolume(ctx, "v1"); err == nil || !strings.Contains(err.Error(), "interrupted") {
				t.Fatalf("cut error=%v", err)
			}
			line := out.String()
			for _, field := range []string{"manifest_read_ms", "segment_writes_ms", "commit_check_ms"} {
				match := regexp.MustCompile(field + `=([0-9.]+)`).FindStringSubmatch(line)
				if len(match) != 2 {
					t.Fatalf("missing %s: %s", field, line)
				}
				ms, err := strconv.ParseFloat(match[1], 64)
				if field == "segment_writes_ms" && mode == "manifest" {
					if err != nil || ms != 0 {
						t.Fatalf("unstarted span %s=%v: %s", field, ms, line)
					}
					continue
				}
				if err != nil || ms < 20 {
					t.Fatalf("%s=%v error=%v: %s", field, ms, err, line)
				}
			}
			if !strings.Contains(line, "compared=1") || !strings.Contains(line, "uploaded=1") {
				t.Fatalf("failed check lost work: %s", line)
			}
		})
	}
}
