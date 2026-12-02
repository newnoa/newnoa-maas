package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"
)

const grokRemoteVersion = "grok 1.0.92 (b06756fd6256)"

func allowedGrokRemoteVersion(output string) bool {
	return strings.TrimSuffix(output, " [stable]") == grokRemoteVersion
}

func remoteGrokPlatform() bool {
	return runtime.GOOS == "linux" || runtime.GOOS == "darwin" || runtime.GOOS == "windows"
}

func startRemoteGrok(ctx context.Context, cwd, nativeID string, emit func(remoteProviderEvent), binary string, probe bool) (remoteProvider, error) {
	site, ok := ctx.Value(remoteSiteLaunchKey{}).(remoteSiteLaunch)
	if !ok || !grokModelAlias.MatchString(site.Alias) {
		return nil, errors.New(remoteSiteConfigurationRequired)
	}
	base, err := url.Parse(site.BaseURL)
	if err != nil || base.Scheme != "http" || base.User != nil || base.Path != "" || base.RawQuery != "" ||
		base.Fragment != "" || base.Port() == "" || !net.ParseIP(base.Hostname()).IsLoopback() {
		return nil, errors.New("Grok Build requires a loopback NewNoa proxy")
	}
	state, _ := ctx.Value(remoteProviderStateDirKey{}).(string)
	slot, _ := ctx.Value(remoteProviderSessionSlotKey{}).(string)
	if probe {
		state, slot = cwd, "authorization"
	}
	if !filepath.IsAbs(state) || slot == "" || slot == "." || slot == ".." || filepath.Base(slot) != slot {
		return nil, errors.New("Grok Build native state directory is unavailable")
	}
	home := filepath.Join(state, "remote-executors", slot, "grok", ".grok")
	if (&core{home: state}).safeConfigFile(filepath.Join(home, "config.toml")) != nil || os.MkdirAll(home, 0700) != nil {
		return nil, errors.New("Cannot prepare isolated Grok Build configuration")
	}
	config, err := toml.Marshal(map[string]any{
		"model": map[string]grokModelConfig{
			grokModelSlot: {Model: site.Alias, BaseURL: site.BaseURL + "/v1", Backend: "chat_completions", EnvKey: "NEWNOA_GROK_CREDENTIAL"},
		},
		"models": map[string]any{"default": grokModelSlot, "allowed_models": []string{grokModelSlot}},
		"features": map[string]any{"managed_config": false, "remote_fetch": true, "title_refresh": false, "turn_summary": false,
			"codebase_indexing": false, "web_fetch": false, "telemetry": false, "feedback": false},
		"session":                  map[string]any{"load_envrc": false},
		"shell_environment_policy": map[string]any{"exclude": []string{"NEWNOA_GROK_CREDENTIAL", "XAI_API_KEY"}},
		"ui":                       map[string]any{"permission_mode": "ask", "remember_tool_approvals": false},
		"compat": map[string]any{
			"claude": map[string]bool{"mcps": false, "skills": false},
			"cursor": map[string]bool{"mcps": false, "skills": false},
		},
	})
	if err != nil {
		return nil, err
	}
	if err := atomicFile(filepath.Join(home, "config.toml"), config); err != nil {
		return nil, errors.New("Cannot write isolated Grok Build configuration")
	}
	// Publish only the selected model to Grok and reject auxiliary inference.
	// Only the per-model endpoint gets the local credential.
	catalog, err := startRemoteGrokCatalog()
	if err != nil {
		return nil, err
	}
	origin := "http://" + catalog.listenerAddress + "/v1"
	env := []string{
		"GROK_HOME=" + home,
		"GROK_CLI_CHAT_PROXY_BASE_URL=" + origin, "GROK_XAI_API_BASE_URL=" + origin,
		"GROK_DISABLE_AUTOUPDATER=1", "GROK_MEMORY=0", "GROK_TELEMETRY_ENABLED=0", "GROK_FEEDBACK_ENABLED=0",
		"GROK_MODELS_BASE_URL=" + origin,
		"XAI_API_KEY=newnoa-grok-local-catalog", "NEWNOA_GROK_CREDENTIAL=" + site.Secret,
		"HTTP_PROXY=", "HTTPS_PROXY=", "ALL_PROXY=", "http_proxy=", "https_proxy=", "all_proxy=",
	}
	args := []string{"agent", "--no-leader", "--model", grokModelSlot, "stdio"}
	provider, err := startRemoteProviderCommand(context.WithValue(ctx, remoteGatewayContextKey{}, catalog.Close), "grok", cwd, nativeID, emit, binary, args, env, probe)
	if err != nil {
		return nil, errors.Join(err, catalog.Close())
	}
	return provider, nil
}

type remoteGrokCatalog struct {
	*http.Server
	listenerAddress string
}

func startRemoteGrokCatalog() (*remoteGrokCatalog, error) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, errors.New("Cannot start the Grok Build loopback model catalog")
	}
	handler := http.NewServeMux()
	handler.HandleFunc("GET /v1/models", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"object": "list",
			"data":   []map[string]string{{"id": grokModelSlot, "object": "model", "owned_by": "NewNoa"}},
		})
	})
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second}
	go func() { _ = server.Serve(listener) }()
	return &remoteGrokCatalog{Server: server, listenerAddress: listener.Addr().String()}, nil
}

func grokExecutable(home string) (string, error) {
	path, err := exec.LookPath("grok")
	if err == nil && filepath.IsAbs(path) && (runtime.GOOS != "windows" || strings.EqualFold(filepath.Ext(path), ".exe")) {
		return path, nil
	}
	if !filepath.IsAbs(home) {
		return "", errors.New("Grok Build executable is unavailable")
	}
	name := "grok"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	path = filepath.Join(home, ".grok", "bin", name)
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return "", errors.New("Grok Build executable is unavailable")
	}
	return path, nil
}
