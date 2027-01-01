package command

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/seaweedfs/seaweedfs/weed/util"

	"github.com/seaweedfs/seaweedfs/weed/command/scaffold"
)

func init() {
	cmdScaffold.Run = runScaffold // break init cycle
}

var cmdScaffold = &Command{
	UsageLine: "scaffold -config=[filer|notification|replication|security|master|volume|shell|credential|admin]",
	Short:     "generate basic configuration files",
	Long: `Generate configuration files with all possible configurations for you to customize.

	The options can also be overwritten by environment variables.
	For example, the filer.toml mysql password can be overwritten by environment variable
		export WEED_MYSQL_PASSWORD=some_password
	Environment variable rules:
		* Prefix the variable name with "WEED_".
		* Uppercase the rest of the variable name.
		* Replace '.' with '_'.

  `,
}

var (
	outputPath = cmdScaffold.Flag.String("output", "", "if not empty, save the configuration file to this directory")
	config     = cmdScaffold.Flag.String("config", "filer", "[filer|notification|replication|security|master|volume|shell|credential|admin] the configuration file to generate")
)

func runScaffold(cmd *Command, args []string) bool {

	content := ""
	switch *config {
	case "filer":
		content = scaffold.Filer
	case "notification":
		content = scaffold.Notification
	case "replication":
		content = scaffold.Replication
	case "security":
		content = scaffold.Security
	case "master":
		content = scaffold.Master
	case "volume":
		content = scaffold.Volume
	case "shell":
		content = scaffold.Shell
	case "credential":
		content = scaffold.Credential
	case "admin":
		content = scaffold.Admin
	}
	if content == "" {
		println("need a valid -config option")
		return false
	}

	if *outputPath != "" {
		file := filepath.Join(util.ResolvePath(*outputPath), *config+".toml")
		if err := util.WriteFile(file, []byte(content), 0644); err != nil {
			fmt.Fprintf(os.Stderr, "write %s: %v\n", file, err)
			SetCommandExitStatus(1)
		}
	} else {
		fmt.Println(content)
	}
	return true
}
