package util

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
)

// `weed server` starts the volume server (SetDefault writers) and the master
// (GetStringMap readers) back to back. Reads and writes must share the proxy
// lock — a race-enabled build flags the interleaving the issue reported.
func TestViperProxySerializesMapReadsAgainstWrites(t *testing.T) {
	p := NewViperProxy(viper.New())
	p.SetDefault("storage.backend.a.enabled", true)

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				p.SetDefault(fmt.Sprintf("storage.backend.d%d.enabled", j), i)
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 200; j++ {
			if got := p.GetStringMap("storage.backend"); len(got) == 0 {
				t.Error("GetStringMap returned no keys")
				return
			}
		}
	}()
	wg.Wait()

	got := p.GetStringMap("storage.backend")
	assert.Contains(t, got, "a")
}

// A list of tables set from code, rather than read from a file, must come back as a copy too.
func TestGetStringMapCopiesListsOfTables(t *testing.T) {
	p := NewViperProxy(viper.New())
	p.Set("kms.keys", []map[string]interface{}{{"key_id": "a"}})

	keys, ok := p.GetStringMap("kms")["keys"].([]map[string]interface{})
	if !assert.True(t, ok) {
		return
	}
	keys[0]["key_id"] = "b"

	again := p.GetStringMap("kms")["keys"].([]map[string]interface{})
	assert.Equal(t, "a", again[0]["key_id"])
}

// A proxy over its own viper serves the wrapped instance, for configuration
// loaded from a source other than the shared one.
func TestNewViperProxyWrapsGivenViper(t *testing.T) {
	v := viper.New()
	v.Set("x.y", "z")
	p := NewViperProxy(v)
	assert.Equal(t, "z", p.GetString("x.y"))
	assert.Equal(t, map[string]interface{}{"y": "z"}, p.GetStringMap("x"))
}

func TestReadConfigurationDropsKeysTheFileNoLongerSets(t *testing.T) {
	dir := t.TempDir()
	saved := ConfigurationFileDirectory
	ConfigurationFileDirectory = DirectoryValueType(dir)
	t.Cleanup(func() { ConfigurationFileDirectory = saved })
	t.Setenv("WEED_READCONF_ENV", "from-env")
	write := func(content string) {
		if err := os.WriteFile(filepath.Join(dir, "readconf_test.toml"), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	v, used, _ := ReadConfiguration("readconf_test", "")
	assert.Empty(t, used, "missing file")
	assert.Equal(t, "from-env", v.GetString("readconf.env"))

	write("[readconf]\nkey = \"v1\"\n")
	v, used, _ = ReadConfiguration("readconf_test", "")
	assert.Equal(t, filepath.Join(dir, "readconf_test.toml"), used)
	assert.Equal(t, "v1", v.GetString("readconf.key"))

	write("[readconf]\n")
	v, used, _ = ReadConfiguration("readconf_test", "")
	assert.NotEmpty(t, used)
	assert.Empty(t, v.GetString("readconf.key"))
	assert.Equal(t, "from-env", v.GetString("readconf.env"))

	write("[readconf\n")
	v, used, _ = ReadConfiguration("readconf_test", "")
	assert.Empty(t, used, "unparsable file")
	assert.Equal(t, "from-env", v.GetString("readconf.env"))
}

func TestReadConfigurationReadsTheGivenFile(t *testing.T) {
	searched, given := t.TempDir(), filepath.Join(t.TempDir(), "readconf_test.toml")
	saved := ConfigurationFileDirectory
	ConfigurationFileDirectory = DirectoryValueType(searched)
	t.Cleanup(func() { ConfigurationFileDirectory = saved })
	if err := os.WriteFile(filepath.Join(searched, "readconf_test.toml"), []byte("[readconf]\nkey = \"searched\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	_, used, _ := ReadConfiguration("readconf_test", given)
	assert.Empty(t, used, "missing given file must not fall back to a search")

	if err := os.WriteFile(given, []byte("[readconf]\nkey = \"given\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	v, used, _ := ReadConfiguration("readconf_test", given)
	assert.Equal(t, given, used)
	assert.Equal(t, "given", v.GetString("readconf.key"))
}

func TestLoadSecurityConfigurationOrErrorRefusesAnUnreadableFile(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", t.TempDir())
	saved := ConfigurationFileDirectory
	ConfigurationFileDirectory = DirectoryValueType(dir)
	t.Cleanup(func() { ConfigurationFileDirectory = saved })

	if err := LoadSecurityConfigurationOrError(); err != nil {
		t.Fatalf("missing security.toml: %v", err)
	}
	const secret = "parser-must-not-echo-this"
	if err := os.WriteFile(filepath.Join(dir, "security.toml"), []byte("[grpc.client\nkey = \""+secret+"\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	err := LoadSecurityConfigurationOrError()
	if err == nil {
		t.Fatal("malformed security.toml was accepted")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatal("the error quotes the configuration")
	}

	// A readable file is merged by the same, single read.
	if err := os.WriteFile(filepath.Join(dir, "security.toml"), []byte("[load_security_test]\nmarker = \"merged\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := LoadSecurityConfigurationOrError(); err != nil {
		t.Fatalf("readable security.toml: %v", err)
	}
	if got := GetViper().GetString("load_security_test.marker"); got != "merged" {
		t.Fatalf("settings of the checked file were not merged: %q", got)
	}
}

func TestLoadConfigurationOrErrorRefusesAMalformedFile(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", t.TempDir())
	saved := ConfigurationFileDirectory
	ConfigurationFileDirectory = DirectoryValueType(dir)
	t.Cleanup(func() { ConfigurationFileDirectory = saved })

	loaded, err := LoadConfigurationOrError("load_or_error_test")
	if loaded || err != nil {
		t.Fatalf("missing file: loaded=%v err=%v", loaded, err)
	}

	const secret = "parser-must-not-echo-this"
	file := filepath.Join(dir, "load_or_error_test.toml")
	if err := os.WriteFile(file, []byte("[postgres2]\nenabled = true\npassword = \""+secret), 0600); err != nil {
		t.Fatal(err)
	}
	loaded, err = LoadConfigurationOrError("load_or_error_test")
	if loaded || err == nil {
		t.Fatalf("torn file: loaded=%v err=%v", loaded, err)
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatal("the error quotes the configuration")
	}
	if !strings.Contains(err.Error(), file) {
		t.Fatalf("the error does not name the file: %v", err)
	}

	if err := os.WriteFile(file, []byte("[load_or_error_test]\nmarker = \"merged\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	loaded, err = LoadConfigurationOrError("load_or_error_test")
	if !loaded || err != nil {
		t.Fatalf("readable file: loaded=%v err=%v", loaded, err)
	}
	if got := GetViper().GetString("load_or_error_test.marker"); got != "merged" {
		t.Fatalf("settings of the checked file were not merged: %q", got)
	}
}

func TestLoadConfigurationOrErrorRefusesACandidateViperWouldSkip(t *testing.T) {
	dir, home := t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	saved := ConfigurationFileDirectory
	ConfigurationFileDirectory = DirectoryValueType(dir)
	t.Cleanup(func() { ConfigurationFileDirectory = saved })

	candidate := filepath.Join(dir, "skip_test.toml")
	if err := os.Mkdir(candidate, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfigurationOrError("skip_test"); err == nil {
		t.Fatal("a directory in place of the file was treated as absent")
	}
	if err := os.Remove(candidate); err != nil {
		t.Fatal(err)
	}

	if err := os.MkdirAll(filepath.Join(home, ".seaweedfs"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, ".seaweedfs", "skip_test.toml"), []byte("[skip_test]\nmarker = \"lower\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(candidate, candidate); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := LoadConfigurationOrError("skip_test"); err == nil {
		t.Fatal("a higher-priority file that cannot be checked gave way to a lower-priority one")
	}
	if err := os.Remove(candidate); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfigurationOrError("skip_test")
	if !loaded || err != nil {
		t.Fatalf("lower-priority file with nothing ahead of it: loaded=%v err=%v", loaded, err)
	}
}

func TestLoadSecurityConfigurationOrErrorRefusesADirectoryItCannotSearch(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can search any directory")
	}
	dir := t.TempDir()
	t.Setenv("HOME", t.TempDir())
	saved := ConfigurationFileDirectory
	ConfigurationFileDirectory = DirectoryValueType(dir)
	t.Cleanup(func() { ConfigurationFileDirectory = saved })
	if err := os.WriteFile(filepath.Join(dir, "security.toml"), []byte("[grpc]\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0700) })
	if err := LoadSecurityConfigurationOrError(); err == nil {
		t.Fatal("a security.toml in a directory the process cannot search was treated as absent")
	}
}

func TestLoadSecurityConfigurationOrErrorRefusesACandidateItCannotCheck(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", t.TempDir())
	saved := ConfigurationFileDirectory
	ConfigurationFileDirectory = DirectoryValueType(dir)
	t.Cleanup(func() { ConfigurationFileDirectory = saved })
	// A symlink loop: stat fails with ELOOP, which is not absence.
	loop := filepath.Join(dir, "security.toml")
	if err := os.Symlink(loop, loop); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := LoadSecurityConfigurationOrError(); err == nil {
		t.Fatal("a security.toml that cannot be checked was treated as absent")
	}
	// A plain file where a configuration directory is expected is absence.
	if err := os.Remove(loop); err != nil {
		t.Fatal(err)
	}
	notDir := filepath.Join(dir, "not-a-directory")
	if err := os.WriteFile(notDir, nil, 0600); err != nil {
		t.Fatal(err)
	}
	ConfigurationFileDirectory = DirectoryValueType(notDir)
	if err := LoadSecurityConfigurationOrError(); err != nil {
		t.Fatalf("configuration directory that is a file: %v", err)
	}
}

// A list given in a WEED_ environment variable is split at commas as well as
// spaces; a list from a file keeps its elements.
func TestGetStringSliceSplitsEnvironmentListsAtCommas(t *testing.T) {
	v := viper.New()
	setEnvOverrides(v)
	v.SetConfigType("toml")
	assert.NoError(t, v.ReadConfig(strings.NewReader("[redis2]\nsuperLargeDirectories = [\"/a\", \"/b,c\"]\n")))
	p := NewViperProxy(v)
	for value, want := range map[string][]string{
		"host1:6379,host2:6379":   {"host1:6379", "host2:6379"},
		"host1:6379, host2:6379,": {"host1:6379", "host2:6379"},
		"host1:6379 host2:6379":   {"host1:6379", "host2:6379"},
		"host1:6379":              {"host1:6379"},
		"":                        nil,
	} {
		t.Setenv("WEED_REDIS_CLUSTER2_ADDRESSES", value)
		assert.Equal(t, want, p.GetStringSlice("redis_cluster2.addresses"), "%q", value)
	}
	assert.Equal(t, []string{"/a", "/b,c"}, p.GetStringSlice("redis2.superLargeDirectories"))

	// data stored in another layout must not be read in the one of a super large directory
	t.Setenv("WEED_CASSANDRA_SUPERLARGEDIRECTORIES", "/a,/b")
	assert.Equal(t, []string{"/a,/b"}, p.GetStringSlice("cassandra.superLargeDirectories"))
}
