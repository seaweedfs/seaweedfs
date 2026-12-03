package kms

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestJSONConfigKeepsTheCaseOfProviderNames(t *testing.T) {
	RegisterProvider("json-case-test", func(util.Configuration) (KMSProvider, error) {
		return newCountingKMSProvider(), nil
	})
	defer func() {
		GetKMSManager().RemoveKMSProvider("Main")
		GetKMSManager().RemoveKMSProvider("Logs")
		SetGlobalKMSProvider(nil)
	}()

	provider := map[string]interface{}{"type": "json-case-test", "cache_enabled": false}
	if err := LoadKMSFromConfig(map[string]interface{}{
		"default_provider": "Main",
		"providers":        map[string]interface{}{"Main": provider, "Logs": provider},
		"buckets":          map[string]interface{}{"logs": map[string]interface{}{"provider": "Logs"}},
	}); err != nil {
		t.Fatal(err)
	}
	if got := GetKMSManager().GetBucketKMSProvider("logs"); got != "Logs" {
		t.Fatalf("bucket logs uses %q, want Logs", got)
	}
	if GetGlobalKMS() == nil {
		t.Fatal("the default provider isn't global")
	}
}

func TestKMSSectionsOfTheWrongTypeFailToParse(t *testing.T) {
	for name, config := range map[string]map[string]interface{}{
		"providers":        {"providers": "vault"},
		"buckets":          {"buckets": []interface{}{"logs"}},
		"default_provider": {"default_provider": true},
	} {
		_, err := parseKMSSettings(config, strings.ToLower)
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s of the wrong type: got %v, want an error naming it", name, err)
		}
	}
}
