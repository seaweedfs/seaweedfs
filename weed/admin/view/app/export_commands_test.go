package app

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
	"unicode"

	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
)

// The export commands set the secret as it is stored, and do nothing else.
func TestExportCommandsQuoteTheSecret(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed")
	}
	script, err := os.ReadFile("../../static/js/admin.js")
	if err != nil {
		t.Fatal(err)
	}
	var page bytes.Buffer
	if err := ServiceAccounts(dash.ServiceAccountsData{}).Render(t.Context(), &page); err != nil {
		t.Fatal(err)
	}
	const plain = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY="
	secrets := []string{
		plain,
		"two words", "line\necho more", "line\n", "a;echo more", "$(echo more)`echo more`$HOME", "<b>&amp;\"'",
		`'; echo more; '`, `\'; echo more; \'`, `back\slash\`, "!! # ~ *", "", "schlüssel",
		"tab\there", "cr\r\n", "\x15echo more\r", "\x1b[201~\x03echo more\n", "\u009b1", "\x7f7",
	}
	input, err := json.Marshal(map[string]any{"script": string(script), "page": page.String(), "secrets": secrets})
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(node, "testdata/export_commands.js")
	cmd.Stdin = bytes.NewReader(input)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("run the scripts: %v", err)
	}
	var commands [][]string
	if err := json.Unmarshal(out, &commands); err != nil {
		t.Fatal(err)
	}
	if len(commands) != len(secrets) {
		t.Fatalf("commands for %d of %d secrets", len(commands), len(secrets))
	}
	if want := "export AWS_ACCESS_KEY_ID=KEY1\nexport AWS_SECRET_ACCESS_KEY=" + plain; commands[0][0] != want {
		t.Errorf("a plain secret is shown as %q, want %q", commands[0][0], want)
	}
	isControl := func(r rune) bool { return r != '\n' && unicode.IsControl(r) }
	for i, secret := range secrets {
		for _, command := range commands[i] {
			if strings.ContainsFunc(command, isControl) {
				t.Errorf("secret %q: the commands hold a control character: %q", secret, command)
			}
			for _, name := range []string{"sh", "dash", "bash", "zsh"} {
				if (name == "sh" || name == "dash") && strings.ContainsFunc(secret, isControl) {
					continue // not every sh knows $'...'
				}
				shell, err := exec.LookPath(name)
				if err != nil {
					continue
				}
				got, err := exec.Command(shell, "-c", command+"\nprintf '%s,%s' \"$AWS_ACCESS_KEY_ID\" \"$AWS_SECRET_ACCESS_KEY\"").CombinedOutput()
				if err != nil || string(got) != "KEY1,"+secret {
					t.Errorf("%s: secret %q: %q printed %q, %v", name, secret, command, got, err)
				}
			}
		}
	}
}
