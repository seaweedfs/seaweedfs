// Command logrecv is a throwaway proof of concept, never merged: it
// measures how many log-only receivers one process can host.
//
//	logrecv serve -n N -mode per-file|shared -dir D -addrs A [-sample S]
//	  hosts N receivers (today's replica listener over a log-only store each,
//	  or N views over one shared stream), writes their addresses to A, and
//	  samples its own resources every 5 s to S (CSV) until killed.
//	logrecv drive -addrs A -rate R -dur T -out O
//	  per address, the production executor (a live ship session, Ship and
//	  Barrier) writes one 4 KiB block and flushes it R times a second for T;
//	  O gets the barrier latencies (JSON). The driver is a separate process so
//	  its own cost is not counted against the receivers.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/logonly"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
	"github.com/seaweedfs/seaweed-block/core/transport"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: logrecv serve|drive ...")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = serve(os.Args[2:])
	case "drive":
		err = drive(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "logrecv:", err)
		os.Exit(1)
	}
}

func serve(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	n := fs.Int("n", 1, "receivers")
	mode := fs.String("mode", "per-file", "per-file (one log-only store each) or shared (one stream)")
	dir := fs.String("dir", "", "data directory")
	addrs := fs.String("addrs", "", "file to write the listener addresses to")
	sample := fs.String("sample", "", "CSV file for resource samples")
	_ = fs.Parse(args)
	if *dir == "" || *addrs == "" {
		return fmt.Errorf("-dir and -addrs are required")
	}
	var shared *logonly.SharedLog
	if *mode == "shared" {
		var err error
		if shared, err = logonly.OpenShared(*dir); err != nil {
			return err
		}
	} else if *mode != "per-file" {
		return fmt.Errorf("-mode %q", *mode)
	}
	var out []string
	var bytes []func() int64
	for i := 0; i < *n; i++ {
		var store storage.LogicalStorage
		if shared != nil {
			store = shared.Volume(uint32(i), 0, 2<<20, 4096)
		} else {
			s, err := logonly.Open(filepath.Join(*dir, fmt.Sprintf("r%04d", i)), logonly.Options{NumBlocks: 2 << 20, BlockSize: 4096})
			if err != nil {
				return err
			}
			store, bytes = s, append(bytes, s.DiskBytes)
		}
		l, err := transport.NewReplicaListener("127.0.0.1:0", store)
		if err != nil {
			return err
		}
		l.Serve()
		out = append(out, l.Addr())
	}
	if err := os.WriteFile(*addrs, []byte(strings.Join(out, "\n")+"\n"), 0o644); err != nil {
		return err
	}
	if shared != nil {
		bytes = append(bytes, shared.Bytes)
	}
	var w *bufio.Writer
	if *sample != "" {
		f, err := os.Create(*sample)
		if err != nil {
			return err
		}
		defer f.Close()
		w = bufio.NewWriter(f)
		fmt.Fprintln(w, "unix,receivers,mode,rss_kib,heap_inuse_kib,goroutines,fds,disk_bytes")
	}
	fmt.Printf("serving %d receivers (%s); addresses in %s\n", *n, *mode, *addrs)
	for range time.Tick(5 * time.Second) {
		if w == nil {
			continue
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		var disk int64
		for _, b := range bytes {
			disk += b()
		}
		fmt.Fprintf(w, "%d,%d,%s,%d,%d,%d,%d,%d\n", time.Now().Unix(), *n, *mode, rssKiB(), ms.HeapInuse/1024, runtime.NumGoroutine(), fdCount(), disk)
		_ = w.Flush()
	}
	return nil
}

// rssKiB is VmRSS from /proc/self/status (0 where there is none).
func rssKiB() int64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			var v int64
			fmt.Sscan(strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(line, "VmRSS:"), "kB")), &v)
			return v
		}
	}
	return 0
}

// fdCount is the open descriptors (-1 where /proc is absent).
func fdCount() int {
	e, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return -1
	}
	return len(e)
}

type result struct {
	Receivers  int       `json:"receivers"`
	Rate       int       `json:"rate_per_receiver"`
	Flushes    int       `json:"flushes"`
	Errors     int       `json:"errors"`
	P50ms      float64   `json:"p50_ms"`
	P99ms      float64   `json:"p99_ms"`
	P999ms     float64   `json:"p999_ms"`
	MaxP99ms   float64   `json:"worst_receiver_p99_ms"`
	PerRecvP99 []float64 `json:"per_receiver_p99_ms"`
}

func drive(args []string) error {
	fs := flag.NewFlagSet("drive", flag.ExitOnError)
	addrsPath := fs.String("addrs", "", "file with the listener addresses")
	rate := fs.Int("rate", 10, "flushes per second per receiver")
	dur := fs.Duration("dur", time.Minute, "duration")
	outPath := fs.String("out", "", "JSON result file")
	_ = fs.Parse(args)
	raw, err := os.ReadFile(*addrsPath)
	if err != nil {
		return err
	}
	addrs := strings.Fields(string(raw))
	lat := make([][]time.Duration, len(addrs))
	errs := make([]int, len(addrs))
	var wg sync.WaitGroup
	for i, addr := range addrs {
		wg.Add(1)
		go func(i int, addr string) {
			defer wg.Done()
			primary := memorywal.NewStore(2<<20, 4096)
			e := transport.NewBlockExecutor(primary, addr)
			defer e.Stop()
			lineage := transport.RecoveryLineage{SessionID: uint64(i + 1), Epoch: 1, EndpointVersion: 1, TargetLSN: 1 << 40}
			if err := e.RegisterLiveShipSession(lineage); err != nil {
				errs[i]++
				return
			}
			data := make([]byte, 4096)
			tick := time.NewTicker(time.Second / time.Duration(*rate))
			defer tick.Stop()
			end := time.Now().Add(*dur)
			for k := 0; time.Now().Before(end); k++ {
				<-tick.C
				data[0] = byte(k)
				lba := uint32(k % (2 << 20))
				lsn, err := primary.Write(lba, data)
				if err != nil {
					errs[i]++
					continue
				}
				t0 := time.Now()
				if err := e.Ship(fmt.Sprint(i), lineage, lba, lsn, data); err != nil {
					errs[i]++
					continue
				}
				ack, err := e.Barrier(fmt.Sprint(i), lineage, lsn)
				if err != nil || ack.AchievedLSN < lsn {
					errs[i]++
					continue
				}
				lat[i] = append(lat[i], time.Since(t0))
			}
		}(i, addr)
	}
	wg.Wait()
	res := result{Receivers: len(addrs), Rate: *rate}
	var all []time.Duration
	for i := range addrs {
		res.Errors += errs[i]
		all = append(all, lat[i]...)
		p := pct(lat[i], 0.99)
		res.PerRecvP99 = append(res.PerRecvP99, p)
		if p > res.MaxP99ms {
			res.MaxP99ms = p
		}
	}
	res.Flushes = len(all)
	res.P50ms, res.P99ms, res.P999ms = pct(all, 0.50), pct(all, 0.99), pct(all, 0.999)
	b, _ := json.MarshalIndent(res, "", "  ")
	fmt.Println(string(b))
	if *outPath != "" {
		return os.WriteFile(*outPath, b, 0o644)
	}
	return nil
}

// pct is the q-th latency in milliseconds (0 with no samples).
func pct(d []time.Duration, q float64) float64 {
	if len(d) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return float64(s[int(q*float64(len(s)-1))].Microseconds()) / 1000
}
