package credential

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

type stubCredentialStore struct {
	CredentialStore
	name CredentialStoreTypeName
}

func (s *stubCredentialStore) GetName() CredentialStoreTypeName {
	return s.name
}

func (s *stubCredentialStore) Initialize(util.Configuration, string) error {
	return nil
}

func (s *stubCredentialStore) Shutdown() {}

func writeCredentialTOML(t *testing.T, content string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "credential.toml"), []byte(content), 0600); err != nil {
		t.Fatalf("write credential.toml: %v", err)
	}
	util.ConfigurationFileDirectory = util.DirectoryValueType(dir)
}

func TestNewCredentialManagerWithDefaults(t *testing.T) {
	origStores := Stores
	origConfigDir := util.ConfigurationFileDirectory
	Stores = []CredentialStore{
		&stubCredentialStore{name: StoreTypeFilerEtc},
		&stubCredentialStore{name: StoreTypeMemory},
	}
	t.Cleanup(func() {
		// Reset merged credential store flags without writing to viper overrides.
		writeCredentialTOML(t, "[credential.filer_etc]\nenabled = false\n\n[credential.memory]\nenabled = false\n")
		util.LoadConfiguration("credential", false)
		Stores = origStores
		util.ConfigurationFileDirectory = origConfigDir
	})

	t.Run("returns error when multiple stores are enabled", func(t *testing.T) {
		writeCredentialTOML(t, `
[credential.filer_etc]
enabled = true

[credential.memory]
enabled = true
`)
		cm, err := NewCredentialManagerWithDefaults("")
		if err == nil {
			cm.Shutdown()
			t.Fatalf("expected error when multiple credential stores are enabled, got store %q", cm.GetStore().GetName())
		}
		if !strings.Contains(err.Error(), "multiple credential stores enabled") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("returns error when credential.toml cannot be parsed", func(t *testing.T) {
		writeCredentialTOML(t, "[credential.memory]\nenabled = tru\n")
		cm, err := NewCredentialManagerWithDefaults("")
		if err == nil {
			cm.Shutdown()
			t.Fatalf("expected error for a malformed credential.toml, got store %q", cm.GetStore().GetName())
		}
	})

	t.Run("uses configured single store", func(t *testing.T) {
		writeCredentialTOML(t, `
[credential.filer_etc]
enabled = false

[credential.memory]
enabled = true
`)
		cm, err := NewCredentialManagerWithDefaults("")
		if err != nil {
			t.Fatalf("NewCredentialManagerWithDefaults failed: %v", err)
		}
		defer cm.Shutdown()
		if got := cm.GetStore().GetName(); got != StoreTypeMemory {
			t.Fatalf("got store %q, want %q", got, StoreTypeMemory)
		}
	})

	t.Run("defaults to filer_etc when no store is enabled", func(t *testing.T) {
		writeCredentialTOML(t, `
[credential.filer_etc]
enabled = false

[credential.memory]
enabled = false
`)
		cm, err := NewCredentialManagerWithDefaults("")
		if err != nil {
			t.Fatalf("NewCredentialManagerWithDefaults failed: %v", err)
		}
		defer cm.Shutdown()
		if got := cm.GetStore().GetName(); got != StoreTypeFilerEtc {
			t.Fatalf("got store %q, want %q", got, StoreTypeFilerEtc)
		}
	})
}
