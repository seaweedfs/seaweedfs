package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

type inspectionShell struct {
	master, filer, chunkPath, serverID string
	statusAddrs                        statusAddrList
	timeout, maxClockSkew              time.Duration
}

// statusAddrList is the repeatable -status-addr flag: the loopback status
// addresses of this host's holders, one per volume.
type statusAddrList []string

func (l *statusAddrList) String() string { return strings.Join(*l, ",") }
func (l *statusAddrList) Set(v string) error {
	*l = append(*l, v)
	return nil
}

func runShell(args []string, input io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("sw-block shell", flag.ContinueOnError)
	fs.SetOutput(stderr)
	s := inspectionShell{}
	var command string
	fs.StringVar(&s.master, "master", "", "blockmaster address")
	fs.StringVar(&s.filer, "filer", "", "filer address, for direct store inspections")
	fs.StringVar(&s.chunkPath, "chunkPath", defaultChunkPathCLI, "block metadata directory")
	fs.Var(&s.statusAddrs, "status-addr", "a loopback holder status address on this host; repeat it, one per volume")
	local, _ := os.Hostname()
	fs.StringVar(&s.serverID, "server-id", local, "this host's blockvolume server-id")
	fs.DurationVar(&s.timeout, "timeout", 10*time.Second, "bound for each command")
	fs.DurationVar(&s.maxClockSkew, "max-clock-skew", 20*time.Second, "master's configured workspace skew bound")
	fs.StringVar(&command, "c", "", "one command instead of reading stdin")
	jsonMode := inspectionJSONRequested(selectedStringOption(fs, args, "c", ""))
	if fs.Parse(args) != nil || fs.NArg() != 0 || s.master == "" || s.timeout <= 0 || s.maxClockSkew <= 0 {
		if jsonMode {
			writeCLIJSONError(stdout, stderr, cliJSONGuard("bad_request", "invalid shell arguments or missing master", answer.Shell, 2))
		}
		fmt.Fprintln(stderr, "usage: sw-block shell -master ADDR [-filer ADDR] [-status-addr ADDR ... -server-id ID] [-c 'cluster.status -o json']")
		return 2
	}
	if command != "" {
		return s.execute(command, stdout, stderr)
	}
	interactive := false
	if f, ok := input.(*os.File); ok {
		if info, err := f.Stat(); err == nil {
			interactive = info.Mode()&os.ModeCharDevice != 0
		}
	}
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 4096), 64<<10)
	code := 0
	for {
		if interactive {
			fmt.Fprint(stdout, "sw-block> ")
		}
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "quit" || line == "exit" {
			break
		}
		if line == "" {
			continue
		}
		if c := s.execute(line, stdout, stderr); c != 0 {
			code = c
		}
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	return code
}

// Shell words support quoting, but never variable expansion or command execution.
func inspectionWords(line string) ([]string, error) {
	var words []string
	var word strings.Builder
	var quote rune
	escaped, active := false, false
	for _, r := range line {
		if escaped {
			word.WriteRune(r)
			escaped = false
			active = true
			continue
		}
		if r == '\\' && quote != '\'' {
			escaped = true
			active = true
			continue
		}
		if quote != 0 {
			if r == quote {
				quote = 0
			} else {
				word.WriteRune(r)
			}
			active = true
			continue
		}
		if r == '\'' || r == '"' {
			quote = r
			active = true
			continue
		}
		if r == ' ' || r == '\t' {
			if active {
				words = append(words, word.String())
				word.Reset()
				active = false
			}
			continue
		}
		word.WriteRune(r)
		active = true
	}
	if quote != 0 || escaped {
		return words, errors.New("unfinished quote or escape")
	}
	if active {
		words = append(words, word.String())
	}
	return words, nil
}

func (s inspectionShell) execute(line string, stdout, stderr io.Writer) (exitCode int) {
	format := "text"
	delegated, outputStarted := false, false
	var failure *cliJSONError
	defer func() {
		if exitCode != 0 && format == "json" && !delegated && !outputStarted {
			if failure == nil {
				failure = cliJSONGuard("bad_request", "invalid inspection command or arguments", answer.Shell, exitCode)
			}
			writeCLIJSONError(stdout, stderr, failure)
		}
	}()
	words, err := inspectionWords(line)
	if err != nil {
		fs := flag.NewFlagSet("inspection", flag.ContinueOnError)
		fs.String("o", "text", "")
		if stringJSONRequested(fs, words) {
			format = "json"
		}
		fmt.Fprintln(stderr, err)
		return 2
	}
	if len(words) == 0 {
		return 0
	}
	name, args := words[0], words[1:]
	if name == "log.collect" {
		return s.collectLogs(args, stdout, stderr)
	}
	if name == "help" {
		fmt.Fprintln(stdout, "cluster.status, cluster.check [volume], volume.list, volume.status <volume>, volume.explain <volume>, snapshot.list <volume>, store.show <volume>, store.usage <volume>, volume.verify <volume>, log.collect -out DIR; each supports -o json; quit")
		return 0
	}
	var positional []string
	for i := 0; i < len(args); i++ {
		if args[i] == "-o" {
			i++
			if i == len(args) {
				return 2
			}
			format = args[i]
		} else {
			positional = append(positional, args[i])
		}
	}
	if format != "text" && format != "json" {
		fmt.Fprintln(stderr, "output must be text or json")
		return 2
	}
	if name == "cluster.check" {
		if len(positional) > 1 {
			fmt.Fprintln(stderr, "cluster.check accepts at most one volume")
			return 2
		}
		volume := ""
		if len(positional) == 1 {
			volume = positional[0]
		}
		delegated = true
		return s.check(volume, format, stdout, stderr)
	}
	if name == "snapshot.list" || name == "store.show" || name == "store.usage" || name == "volume.verify" {
		if len(positional) != 1 || s.filer == "" {
			fmt.Fprintf(stderr, "%s requires a volume and shell -filer\n", name)
			return 2
		}
		run := map[string]func([]string, io.Writer, io.Writer) int{"snapshot.list": chunkSnapshots, "store.show": chunkShow, "store.usage": chunkUsage, "volume.verify": chunkVerify}[name]
		delegated = true
		return run([]string{"--master", s.master, "--chunk-filer", s.filer, "--chunk-path", s.chunkPath, "--timeout", s.timeout.String(), "--volume", positional[0]}, stdout, stderr)
	}
	if name != "cluster.status" && name != "volume.list" && name != "volume.status" && name != "volume.explain" {
		fmt.Fprintf(stderr, "unknown inspection command %q; use help\n", name)
		return 2
	}
	want := 0
	if name == "volume.status" || name == "volume.explain" {
		want = 1
	}
	if len(positional) != want {
		fmt.Fprintf(stderr, "%s needs %d volume arguments\n", name, want)
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	cluster, err := readMasterClusterEvidence(ctx, s.master)
	if err != nil {
		policy, detail := operatorAnswer(err, answer.Shell)
		failure = newCLIJSONError(policy, detail.Error(), policy.Exit)
		fmt.Fprintf(stderr, "%s: %v\n", name, detail)
		return policy.Exit
	}
	var value any = cluster
	text := ops.RenderClusterEvidenceText(cluster)
	if name == "volume.list" {
		value = cluster.Volumes
	}
	if want == 1 {
		found := false
		for _, v := range cluster.Volumes {
			if v.VolumeID == positional[0] {
				value = v
				text = ops.RenderVolumeEvidenceText(v)
				found = true
				break
			}
		}
		if !found {
			failure = cliJSONGuard("volume_not_found", fmt.Sprintf("volume %q not found", positional[0]), answer.Shell, 1)
			fmt.Fprintf(stderr, "volume %q not found\n", positional[0])
			return 1
		}
	}
	if format == "json" {
		outputStarted = true
		if err := json.NewEncoder(stdout).Encode(value); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
	} else {
		fmt.Fprint(stdout, text)
	}
	return 0
}
