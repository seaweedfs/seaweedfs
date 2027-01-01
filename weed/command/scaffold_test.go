package command

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/viper"

	"github.com/seaweedfs/seaweedfs/weed/command/scaffold"
)

func TestReadingTomlConfiguration(t *testing.T) {

	viper.SetConfigType("toml")

	// any approach to require this configuration into your program.
	var tomlExample = []byte(`
[database]
server = "192.168.1.1"
ports = [ 8001, 8001, 8002 ]
connection_max = 5000
enabled = true

[servers]

  # You can indent as you please. Tabs or spaces. TOML don't care.
  [servers.alpha]
  ip = "10.0.0.1"
  dc = "eqdc10"

  [servers.beta]
  ip = "10.0.0.2"
  dc = "eqdc10"

`)

	viper.ReadConfig(bytes.NewBuffer(tomlExample))

	fmt.Printf("database is %v\n", viper.Get("database"))
	fmt.Printf("servers is %v\n", viper.GetStringMap("servers"))

	alpha := viper.Sub("servers.alpha")

	fmt.Printf("alpha ip is %v\n", alpha.GetString("ip"))
}

func TestScaffoldReportsAFailedWrite(t *testing.T) {
	oldPath, oldConfig, oldStatus := *outputPath, *config, commandExitStatus
	t.Cleanup(func() { *outputPath, *config, commandExitStatus = oldPath, oldConfig, oldStatus })
	*config = "master"

	dir := t.TempDir()
	for path, want := range map[string]int{dir: 0, filepath.Join(dir, "missing"): 1} {
		*outputPath, commandExitStatus = path, 0
		if !runScaffold(cmdScaffold, nil) {
			t.Errorf("%s: prints the usage", path)
		}
		if got := CommandExitStatus(); got != want {
			t.Errorf("%s: exit status %d, want %d", path, got, want)
		}
	}
	if content, err := os.ReadFile(filepath.Join(dir, "master.toml")); err != nil || string(content) != scaffold.Master {
		t.Errorf("wrote %d bytes: %v", len(content), err)
	}
}
