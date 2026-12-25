package shell

import (
	"slices"
	"testing"
)

func TestCommandArgsApply(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want bool
	}{
		{"ec.balance", nil, false},
		{"ec.balance", []string{"-apply"}, true},
		{"ec.balance", []string{"-volumeIds=1,2", "-apply"}, true},
		{"ec.balance", []string{"-volumeIds=not-a-volume-id", "-apply"}, false},
		{"ec.balance", []string{"-bogus", "-apply"}, false},
		{"volume.balance", nil, false},
		{"volume.balance", []string{"-force"}, true},
		{"volume.balance", []string{"-volumeBy=FULL", "-apply"}, true},
		{"volume.balance", []string{"-volumeBy=SOME", "-apply"}, false},
		{"volume.balance", []string{"-maxParallelization=0", "-apply"}, false},
		{"volume.balance", []string{"-apply", "-force=false"}, false},
		{"ec.encode", nil, true},
		{"ec.encode", []string{"-collection=a", "-quietFor=1h"}, true},
		{"ec.encode", []string{"-quietFor=soon"}, false},
		{"volume.vacuum", nil, true},
		{"volume.vacuum", []string{"-garbageThreshold=0.2"}, true},
		{"volume.vacuum", []string{"-apply"}, false},
		{"volume.list", []string{"-apply"}, false},
		{"no.such.command", []string{"-apply"}, false},
	}
	for _, c := range cases {
		if got := CommandArgsApply(c.name, c.args); got != c.want {
			t.Errorf("CommandArgsApply(%q, %q) = %v, want %v", c.name, c.args, got, c.want)
		}
	}
}

func TestSplitCommandsKeepsAQuotedSemicolon(t *testing.T) {
	cases := []struct {
		line string
		want []string
	}{
		{"", []string{""}},
		{"lock; unlock;", []string{"lock", " unlock", ""}},
		{`fs.rm "/a;b"; fs.ls`, []string{`fs.rm "/a;b"`, " fs.ls"}},
		{`fs.rm '/a;b'`, []string{`fs.rm '/a;b'`}},
		{`fs.rm /a\;b`, []string{`fs.rm /a\;b`}},
		{`fs.rm "a\";b"`, []string{`fs.rm "a\";b"`}},
		{`fs.rm 'a\';fs.ls`, []string{`fs.rm 'a\'`, "fs.ls"}},
		{`fs.ls /it\'s; fs.pwd`, []string{`fs.ls /it\'s`, " fs.pwd"}},
		{`fs.ls /it's; fs.pwd`, []string{"fs.ls /it's", " fs.pwd"}},
	}
	for _, c := range cases {
		if got := SplitCommands(c.line); !slices.Equal(got, c.want) {
			t.Errorf("SplitCommands(%q) = %q, want %q", c.line, got, c.want)
		}
	}
}

// The scheduled scripts mean what the same line means in the shell.
func TestSplitScriptCommand(t *testing.T) {
	cases := []struct {
		chunk string
		name  string
		args  []string
	}{
		{"  ", "", nil},
		{" volume.balance -force ", "volume.balance", []string{"-force"}},
		{`fs.rm "/a b" '/c;d'`, "fs.rm", []string{"/a b", "/c;d"}},
		{`fs.rm "/a\"; /b"`, "fs.rm", []string{`/a"; /b`}},
		{`fs.rm /a\;b`, "fs.rm", []string{"/a;b"}},
		{`fs.rm /dir/"a;b"/c`, "fs.rm", []string{"/dir/a;b/c"}},
		{`volume.list -collection "" -volumeId 3`, "volume.list", []string{"-collection", "", "-volumeId", "3"}},
	}
	for _, c := range cases {
		name, args, ok := SplitScriptCommand(c.chunk)
		if name != c.name || !slices.Equal(args, c.args) || ok != (c.name != "") {
			t.Errorf("SplitScriptCommand(%q) = %q, %q, %v, want %q, %q", c.chunk, name, args, ok, c.name, c.args)
		}
	}
}
