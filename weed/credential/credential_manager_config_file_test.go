package credential

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadS3ConfigFileKeepsTheContentOutOfParseErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s3.json")
	content := `{"identities": [{"name": "a", "credentials": [{"accessKey": "AK", "secretKey": 102030405060708090}]}]}`
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	err := (&CredentialManager{}).LoadS3ConfigFile(path)
	if err == nil {
		t.Fatal("expected a parse error")
	}
	if strings.Contains(err.Error(), "102030405060708090") {
		t.Fatalf("parse error quotes the secret key: %v", err)
	}
	if want := "invalid configuration at line 1, column 80: invalid value for string field secretKey"; !strings.HasSuffix(err.Error(), want) {
		t.Fatalf("got %v, want it to end with %s", err, want)
	}
}
