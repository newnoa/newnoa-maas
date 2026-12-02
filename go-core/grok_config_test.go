package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGrokConfigurationRoundTrip(t *testing.T) {
	c := &core{home: t.TempDir()}
	path := filepath.Join(c.home, ".grok", "config.toml")
	original := []byte("# user's configuration\n[models]\ndefault = 'external'\nallowed_models = ['external']\n[model.external]\nbase_url = 'https://example.invalid/v1'\n")
	if err := atomicFile(path, original); err != nil {
		t.Fatal(err)
	}
	key := "nn_grok_test_fixture_only_key"
	p, err := c.previewWithAPIKey("grok-build", "model-deployment", key, "model-test")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(p.Content, key) || !strings.Contains(p.Content, "https://example.invalid/v1") {
		t.Fatal("preview must keep the other model and store only a loopback key reference")
	}
	if err := c.apply(p.Digest, p.Content); err != nil {
		t.Fatal(err)
	}
	site, entries, err := c.remoteManagedSelection("grok-build")
	if err != nil || site.Model != "model-deployment" || site.Alias != "model-test" || len(entries) != 1 {
		t.Fatalf("managed binding: model %q, alias %q, entries %d, error %v", site.Model, site.Alias, len(entries), err)
	}
	if err := c.recoverGrokConfiguration(); err != nil {
		t.Fatalf("restart did not preserve applied Grok Build configuration: %v", err)
	}
	if err := c.restoreAgent("grok-build"); err != nil {
		t.Fatal(err)
	}
	if raw, err := os.ReadFile(path); err != nil || string(raw) != string(original) {
		t.Fatalf("original configuration was not restored: %v", err)
	}
}

func TestGrokPreviewPreservesUnsupportedOrConflictingConfiguration(t *testing.T) {
	t.Setenv("GROK_HOME", "")
	t.Setenv("GROK_CONFIG", "")
	t.Setenv("GROK_CONFIG_PATH", "")
	const key = "nn_grok_test_fixture_only_key"
	for _, tc := range []struct {
		name    string
		content string
		want    string
	}{
		{"malformed TOML", "[models\n", "existing Grok Build TOML is invalid"},
		{"models is not a table", "models = 'user-owned'\n", "Grok Build configuration table is invalid"},
		{"model is not a table", "model = 'user-owned'\n", "Grok Build configuration table is invalid"},
		{"features is not a table", "features = 'user-owned'\n", "Grok Build configuration table is invalid"},
		{"unmanaged model uses the reserved slot", "[model.newnoa-managed]\nmodel = 'external'\n", "existing Grok Build model conflicts with the managed model"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &core{home: t.TempDir()}
			path := filepath.Join(c.home, ".grok", "config.toml")
			if err := atomicFile(path, []byte(tc.content)); err != nil {
				t.Fatal(err)
			}
			if _, err := c.previewWithAPIKey(grokAgent, "model-deployment", key, "fixture"); err == nil || err.Error() != tc.want {
				t.Fatalf("unexpected preview result: %v", err)
			}
			if raw, err := os.ReadFile(path); err != nil || string(raw) != tc.content {
				t.Fatalf("preview changed the original configuration: %v", err)
			}
		})
	}
}

func TestGrokManagedConfigurationRespectsCustomLocationsAndRecoversInterruptedWrite(t *testing.T) {
	t.Setenv("GROK_HOME", "")
	t.Setenv("GROK_CONFIG", "")
	t.Setenv("GROK_CONFIG_PATH", "")
	c := &core{home: t.TempDir()}
	config, recovery, err := c.agentPaths(grokAgent)
	if err != nil {
		t.Fatal(err)
	}
	const key = "nn_grok_test_fixture_only_key"
	const original = "[models]\ndefault = 'user-model'\n"
	if err := atomicFile(config, []byte(original)); err != nil {
		t.Fatal(err)
	}
	t.Run("custom config is user-owned", func(t *testing.T) {
		override := filepath.Join(t.TempDir(), "custom-grok.toml")
		if err := os.WriteFile(override, []byte(original), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("GROK_CONFIG_PATH", override)
		if _, err := c.previewWithAPIKey(grokAgent, "model-deployment", key, "fixture-model"); err == nil {
			t.Fatal("managed preview accepted a custom Grok configuration")
		}
		if got, err := os.ReadFile(override); err != nil || string(got) != original {
			t.Fatal("custom Grok configuration changed", err)
		}
	})
	if _, err := c.previewWithAPIKey(grokAgent, "invalid/deployment", key, "fixture-model"); err == nil {
		t.Fatal("invalid Grok deployment identifier accepted")
	}
	p, err := c.previewWithAPIKey(grokAgent, "model-deployment", key, "fixture-model")
	if err != nil {
		t.Fatal(err)
	}
	staged, err := json.Marshal(journal{Original: []byte(original), Existed: true, Stage: "prepared", Installed: hash([]byte(p.Content))})
	if err != nil {
		t.Fatal(err)
	}
	if err := atomicFile(recovery, staged); err != nil {
		t.Fatal(err)
	}
	if err := atomicFile(config, []byte(p.Content)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.previewWithAPIKey(grokAgent, "next-deployment", key, "other-model"); err == nil {
		t.Fatal("preview replaced an unconfirmed managed write")
	}
	if err := c.recoverGrokConfiguration(); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(config); err != nil || string(got) != original {
		t.Fatal("recovery lost the original Grok configuration", err)
	}
	if _, err := os.Stat(recovery); !os.IsNotExist(err) {
		t.Fatalf("recovery journal retained after the original was restored: %v", err)
	}
}
