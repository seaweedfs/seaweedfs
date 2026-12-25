package tests

import (
	"path"
	"strings"
	"testing"
)

// userStoreSecret returns the Secret mounted where the user store flag points.
func userStoreSecret(t *testing.T, documents []map[string]interface{}, name, flag string) string {
	t.Helper()
	workload := findDocument(documents, "Deployment", name)
	if workload == nil {
		t.Fatalf("no Deployment %s", name)
	}
	file := ""
	for _, part := range firstContainer(workload)["command"].([]interface{}) {
		for _, word := range strings.Fields(part.(string)) {
			if value, found := strings.CutPrefix(word, flag+"="); found {
				file = value
			}
		}
	}
	if file == "" {
		t.Fatalf("no %s", flag)
	}
	volume := ""
	for _, mount := range firstContainer(workload)["volumeMounts"].([]interface{}) {
		if m := mount.(map[string]interface{}); m["mountPath"] == path.Dir(file) {
			volume = m["name"].(string)
		}
	}
	spec := workload["spec"].(map[string]interface{})["template"].(map[string]interface{})["spec"].(map[string]interface{})
	for _, v := range spec["volumes"].([]interface{}) {
		if v := v.(map[string]interface{}); v["name"] == volume {
			return v["secret"].(map[string]interface{})["secretName"].(string)
		}
	}
	t.Fatalf("nothing mounted at %s", path.Dir(file))
	return ""
}

// SFTP has no anonymous login, so without the user store nobody can log in.
func TestSftpUserStoreIsMounted(t *testing.T) {
	for _, c := range []struct {
		name, workload, flag, secret string
		settings                     []string
	}{
		{"standalone", "vector-test-seaweedfs-sftp", "-userStoreFile", "vector-test-seaweedfs-sftp-secret",
			[]string{"sftp.enabled=true"}},
		{"standalone existing secret", "vector-test-seaweedfs-sftp", "-userStoreFile", "my-users",
			[]string{"sftp.enabled=true", "sftp.existingConfigSecret=my-users"}},
		{"all-in-one", "vector-test-seaweedfs-all-in-one", "-sftp.userStoreFile", "vector-test-seaweedfs-sftp-secret",
			[]string{"allInOne.enabled=true", "allInOne.sftp.enabled=true"}},
		{"all-in-one existing secret", "vector-test-seaweedfs-all-in-one", "-sftp.userStoreFile", "my-users",
			[]string{"allInOne.enabled=true", "allInOne.sftp.enabled=true", "allInOne.sftp.existingConfigSecret=my-users"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, documents := render(t, c.settings...)
			if got := userStoreSecret(t, documents, c.workload, c.flag); got != c.secret {
				t.Fatalf("user store comes from %s, want %s", got, c.secret)
			}
		})
	}
}
