package main

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"

	"github.com/pelletier/go-toml/v2"
)

const grokAgent = "grok-build"
const grokModelSlot = "newnoa-managed"

var grokModelID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,100}$`)
var grokModelAlias = regexp.MustCompile(`^[a-zA-Z0-9_.:/-]{1,100}$`)

type grokModelConfig struct {
	Model   string `toml:"model" json:"model"`
	BaseURL string `toml:"base_url" json:"base_url"`
	Backend string `toml:"api_backend" json:"api_backend"`
	Key     string `toml:"api_key,omitempty" json:"api_key,omitempty"`
	EnvKey  string `toml:"env_key,omitempty" json:"env_key,omitempty"`
}

func (c *core) checkGrokLocation() error {
	if value := os.Getenv("GROK_HOME"); value != "" && filepath.Clean(value) != filepath.Join(c.home, ".grok") ||
		os.Getenv("GROK_CONFIG") != "" || os.Getenv("GROK_CONFIG_PATH") != "" {
		return errors.New("custom Grok Build configuration requires manual configuration")
	}
	path, _, _ := c.agentPaths(grokAgent)
	return c.safeConfigFile(path)
}

func grokTable(config map[string]any, name string) (map[string]any, error) {
	if value, exists := config[name]; exists {
		table, ok := value.(map[string]any)
		if !ok {
			return nil, errors.New("Grok Build configuration table is invalid")
		}
		return table, nil
	}
	table := map[string]any{}
	config[name] = table
	return table, nil
}

func (c *core) previewGrok(model, alias, key string) (preview, error) {
	if !grokModelID.MatchString(model) || !grokModelAlias.MatchString(alias) || !referenceAgentKey(key) {
		return preview{}, errors.New("Grok Build requires a valid model and a local NewNoa key reference")
	}
	if err := c.checkGrokLocation(); err != nil {
		return preview{}, err
	}
	path, _, _ := c.agentPaths(grokAgent)
	raw, err := os.ReadFile(path)
	existed := err == nil
	if err != nil && !os.IsNotExist(err) {
		return preview{}, err
	}
	previous, err := c.managedConnectionJournal(grokAgent, raw, existed)
	if err != nil {
		return preview{}, err
	}
	config := map[string]any{}
	if err := toml.Unmarshal(raw, &config); err != nil {
		return preview{}, errors.New("existing Grok Build TOML is invalid")
	}
	models, err := grokTable(config, "models")
	if err != nil {
		return preview{}, err
	}
	overrides, err := grokTable(config, "model")
	if err != nil {
		return preview{}, err
	}
	if _, exists := overrides[grokModelSlot]; exists && previous == nil {
		return preview{}, errors.New("existing Grok Build model conflicts with the managed model")
	}
	if list, ok := models["allowed_models"].([]any); ok && len(list) > 0 && !slices.Contains(list, any(grokModelSlot)) {
		models["allowed_models"] = append(list, grokModelSlot)
	}
	models["default"] = grokModelSlot
	features, err := grokTable(config, "features")
	if err != nil {
		return preview{}, err
	}
	// The configured key is for explicit conversation turns. Grok can otherwise
	// also spend it on automatic title refreshes and turn summaries.
	features["title_refresh"] = false
	features["turn_summary"] = false
	overrides[grokModelSlot] = grokModelConfig{Model: alias, BaseURL: c.proxyBaseURL() + "/v1", Backend: "chat_completions", Key: key}
	data, err := toml.Marshal(config)
	if err != nil {
		return preview{}, err
	}
	p := preview{Agent: grokAgent, Model: model, Alias: alias, Path: path, Existed: existed,
		SourceDigest: hash(raw), Digest: randomToken(), Content: string(data), apiKey: key}
	c.pending = &p
	return p, nil
}

func referenceAgentKey(key string) bool {
	return validAPIKey(key) && len(key) == 143 && key[:5] == "nref_" && key[13] == '_' && key[78] == '_'
}

func (c *core) remoteGrokSelection(raw []byte, j *journal, site remoteSiteLaunch) (remoteSiteLaunch, []agentConnection, error) {
	var config struct {
		Models struct {
			Default string `toml:"default"`
		} `toml:"models"`
		Overrides map[string]grokModelConfig `toml:"model"`
	}
	if err := c.checkGrokLocation(); err != nil || toml.Unmarshal(raw, &config) != nil {
		return site, nil, errors.New(remoteSiteConfigurationChanged)
	}
	model := config.Overrides[grokModelSlot]
	if config.Models.Default != grokModelSlot || model.Model != site.Alias || model.BaseURL != site.BaseURL+"/v1" ||
		model.Backend != "chat_completions" || !referenceAgentKey(model.Key) || managedAgentKeyHash(model.Key) != j.APIKeyHash {
		return site, nil, errors.New(remoteSiteConfigurationChanged)
	}
	site.Secret = model.Key
	return site, journalConnections(*j), nil
}

func (c *core) recoverGrokConfiguration() error {
	j, err := c.readProviderJournal(grokAgent)
	if err != nil || j == nil {
		return err
	}
	if j.Stage == "applied" {
		_, _, err = c.remoteManagedSelection(grokAgent)
		return err
	}
	return c.restoreAgent(grokAgent)
}
