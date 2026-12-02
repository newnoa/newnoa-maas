package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pelletier/go-toml/v2"
)

func TestRemoteGrokExecutableResolvesOnlyInstalledFiles(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	if _, err := grokExecutable("."); err == nil {
		t.Fatal("accepted a relative home")
	}
	name := "grok"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	fallback := filepath.Join(dir, ".grok", "bin", name)
	if err := os.MkdirAll(fallback, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := grokExecutable(dir); err == nil {
		t.Fatal("accepted a directory as the native executable")
	}
	if err := os.Remove(fallback); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fallback, []byte("fixture"), 0700); err != nil {
		t.Fatal(err)
	}
	if got, err := grokExecutable(dir); err != nil || got != fallback {
		t.Fatalf("fallback path %q, error %v", got, err)
	}
}

func TestRemoteGrokCatalogOnlyServesManagedModelMetadata(t *testing.T) {
	catalog, err := startRemoteGrokCatalog()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = catalog.Close() })
	client := &http.Client{Timeout: time.Second}
	origin := "http://" + catalog.listenerAddress
	models, err := client.Get(origin + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	defer models.Body.Close()
	var body struct {
		Object string
		Data   []struct{ ID string }
	}
	if err := json.NewDecoder(models.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if models.StatusCode != http.StatusOK || body.Object != "list" || len(body.Data) != 1 || body.Data[0].ID != grokModelSlot {
		t.Fatalf("unexpected local catalog: %d %+v", models.StatusCode, body)
	}
	inference, err := client.Post(origin+"/v1/chat/completions", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	defer inference.Body.Close()
	if inference.StatusCode != http.StatusNotFound {
		t.Fatalf("catalog accepted inference: %d", inference.StatusCode)
	}
}

func TestRemoteGrokLaunchRequiresManagedLoopbackAndIsolatedState(t *testing.T) {
	cwd := t.TempDir()
	for _, tc := range []struct {
		name string
		site remoteSiteLaunch
		slot string
		want string
	}{
		{"missing managed model", remoteSiteLaunch{}, "fixture", remoteSiteConfigurationRequired},
		{"external target", remoteSiteLaunch{Alias: "fixture", BaseURL: "http://example.invalid:18222"}, "fixture", "Grok Build requires a loopback NewNoa proxy"},
		{"unisolated state", remoteSiteLaunch{Alias: "fixture", BaseURL: "http://127.0.0.1:18222"}, "../fixture", "Grok Build native state directory is unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.WithValue(context.Background(), remoteSiteLaunchKey{}, tc.site)
			ctx = context.WithValue(ctx, remoteProviderStateDirKey{}, cwd)
			ctx = context.WithValue(ctx, remoteProviderSessionSlotKey{}, tc.slot)
			provider, err := startRemoteGrok(ctx, cwd, "", func(remoteProviderEvent) {}, "unused", false)
			if provider != nil || err == nil || err.Error() != tc.want {
				t.Fatalf("unexpected launch result: %v, %v", provider, err)
			}
		})
	}
}

func TestRemoteGrokLeavesBlockedConfigurationLocationUntouched(t *testing.T) {
	state := t.TempDir()
	slot := "blocked-profile"
	home := filepath.Join(state, "remote-executors", slot, "grok", ".grok")
	if err := os.MkdirAll(filepath.Dir(home), 0700); err != nil {
		t.Fatal(err)
	}
	const existing = "fixture-owned-file"
	if err := os.WriteFile(home, []byte(existing), 0600); err != nil {
		t.Fatal(err)
	}
	site := remoteSiteLaunch{Alias: "fixture-model", BaseURL: "http://127.0.0.1:12345"}
	ctx := context.WithValue(context.Background(), remoteSiteLaunchKey{}, site)
	ctx = context.WithValue(ctx, remoteProviderStateDirKey{}, state)
	ctx = context.WithValue(ctx, remoteProviderSessionSlotKey{}, slot)
	provider, err := startRemoteGrok(ctx, state, "", func(remoteProviderEvent) {}, filepath.Join(state, "missing-grok"), false)
	if provider != nil || err == nil || err.Error() != "Cannot prepare isolated Grok Build configuration" {
		t.Fatalf("unexpected launch result: %v, %v", provider, err)
	}
	contents, err := os.ReadFile(home)
	if err != nil || string(contents) != existing {
		t.Fatalf("blocked configuration replaced existing content: %v", err)
	}
}

func TestRemoteGrokNative(t *testing.T) {
	if !remoteGrokPlatform() {
		t.Skip("Grok Build ACP is unavailable on this OS")
	}
	if os.Getenv("NEWNOA_TEST_GROK") != "1" {
		t.Skip("set NEWNOA_TEST_GROK=1 to exercise the installed Grok Build")
	}
	version := (&core{home: t.TempDir()}).agentVersion(grokAgent)
	if version.State != "detected" || !allowedGrokRemoteVersion(version.ProductVersion) {
		t.Fatalf("desktop version query did not detect Grok Build: %s", version.State)
	}
	const alias = "fixture-grok-model"
	const switchedAlias = "fixture-grok-switched"
	const probeKey = "nref_grok_fixture_probe_0123456789"
	const sessionKey = "rla_grok_fixture_session_0123456789"
	var attempts atomic.Int64
	var switchedRequests atomic.Int64
	var hold atomic.Bool
	var insufficientPoints atomic.Bool
	disconnected := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Authorization")
		managed := key == "Bearer "+probeKey || key == "Bearer "+sessionKey
		if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
			if managed {
				t.Errorf("managed key reached unexpected endpoint %s", r.URL.Path)
			}
			http.NotFound(w, r)
			return
		}
		var in struct{ Model string }
		if !managed || json.NewDecoder(r.Body).Decode(&in) != nil || (in.Model != alias && in.Model != switchedAlias) {
			t.Error("inference was not bound to the configured model and local key")
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		if in.Model == switchedAlias {
			switchedRequests.Add(1)
		}
		attempts.Add(1)
		if insufficientPoints.Load() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusPaymentRequired)
			_, _ = io.WriteString(w, `{"error":{"message":"At least 1 available point is required to use this model"}}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if hold.Load() {
			_, _ = io.WriteString(w, "data: {\"id\":\"fixture\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"},\"finish_reason\":null}]}\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			disconnected <- struct{}{}
			return
		}
		_, _ = io.WriteString(w, "data: {\"id\":\"fixture\",\"object\":\"chat.completion.chunk\",\"model\":\""+alias+"\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"NEWNOA_REMOTE_OK\"},\"finish_reason\":null}]}\n\ndata: {\"id\":\"fixture\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	home, cwd := t.TempDir(), t.TempDir()
	site := remoteSiteLaunch{Home: home, Secret: probeKey, BaseURL: server.URL, Alias: alias}
	info, err := probeRemoteProvider(context.WithValue(ctx, remoteSiteLaunchKey{}, site), grokAgent, t.TempDir())
	if err != nil || !info.Capabilities["resume"] {
		t.Fatalf("authorization probe failed: %v", err)
	}
	if attempts.Load() != 0 {
		t.Fatal("Grok Build authorization sent an inference request")
	}
	site.Secret = sessionKey
	ctx = context.WithValue(ctx, remoteSiteLaunchKey{}, site)
	ctx = context.WithValue(ctx, remoteProviderStateDirKey{}, home)
	ctx = context.WithValue(ctx, remoteProviderSessionSlotKey{}, "grok-test")
	var nativeID string
	for i := 0; i < 2; i++ {
		if i == 1 {
			site.Alias = switchedAlias
		}
		events := make(chan remoteProviderEvent, 32)
		p, err := startRemoteProvider(context.WithValue(ctx, remoteSiteLaunchKey{}, site), grokAgent, cwd, nativeID, func(event remoteProviderEvent) { events <- event })
		if err != nil {
			t.Fatal(err)
		}
		actual := p.(*remoteNativeProvider).nativeID
		if actual == "" || nativeID != "" && actual != nativeID {
			p.Close()
			t.Fatal("Grok Build did not resume the same native session")
		}
		nativeID = actual
		if err := p.StartTurn(ctx, remoteProviderInput{Text: "Reply with one line."}); err != nil {
			p.Close()
			t.Fatal(err)
		}
		gotReply := false
		for {
			select {
			case e := <-events:
				gotReply = gotReply || e.Type == "output" && strings.Contains(e.Text, "NEWNOA_REMOTE_OK")
			case <-ctx.Done():
				p.Close()
				t.Fatal("Grok Build did not report a reply")
			}
			if gotReply {
				break
			}
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
	hold.Store(true)
	stopping, err := startRemoteProvider(ctx, grokAgent, cwd, nativeID, func(remoteProviderEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	defer stopping.Close()
	if err := stopping.StartTurn(ctx, remoteProviderInput{Text: "Start a streaming reply."}); err != nil {
		t.Fatal(err)
	}
	if err := stopping.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-disconnected:
	case <-ctx.Done():
		t.Fatal("cancelled Grok Build turn retained its network request")
	}
	if err := stopping.Close(); err != nil {
		t.Fatal(err)
	}
	insufficientPoints.Store(true)
	rejected, err := startRemoteProvider(ctx, grokAgent, cwd, nativeID, func(remoteProviderEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	defer rejected.Close()
	want := "Model request rejected (HTTP 402). Check your available points and API key points limit, then retry."
	if err := rejected.StartTurn(ctx, remoteProviderInput{Text: "Reply with one line."}); err == nil || err.Error() != want {
		t.Fatalf("Grok Build did not surface the payment rejection: %v", err)
	}
	if attempts.Load() != 4 || switchedRequests.Load() != 1 {
		t.Fatalf("loopback inference requests: %d", attempts.Load())
	}
}

func TestRemoteGrokManagedACPFixture(t *testing.T) {
	for _, mode := range []string{"authorized", "wrong-model"} {
		t.Run(mode, func(t *testing.T) {
			binary := remoteProtocolExecutable(t, "grok", mode)
			state, cwd := t.TempDir(), t.TempDir()
			var revocations atomic.Int32
			site := remoteSiteLaunch{
				Alias: "fixture-model", BaseURL: "http://127.0.0.1:12345", Secret: "offline-grok-key",
				Revoke: func(context.Context) error { revocations.Add(1); return nil },
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ctx = context.WithValue(ctx, remoteSiteLaunchKey{}, site)
			ctx = context.WithValue(ctx, remoteProviderStateDirKey{}, state)
			ctx = context.WithValue(ctx, remoteProviderSessionSlotKey{}, "fixture-slot")
			events := make(chan remoteProviderEvent, 8)
			provider, err := startRemoteGrok(ctx, cwd, "original", func(e remoteProviderEvent) { events <- e }, binary, false)
			if provider != nil {
				defer provider.Close()
			}
			if mode == "wrong-model" {
				if err == nil || !strings.Contains(err.Error(), "authorized NewNoa model") || provider != nil {
					t.Fatalf("unapproved ACP model remained attached: %v, %v", provider, err)
				}
				if revocations.Load() != 1 {
					t.Fatal("managed credential was not revoked after launch rejection")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			config, err := os.ReadFile(filepath.Join(state, "remote-executors", "fixture-slot", "grok", ".grok", "config.toml"))
			if err != nil {
				t.Fatal(err)
			}
			var launch struct {
				Models map[string]grokModelConfig `toml:"model"`
			}
			if err := toml.Unmarshal(config, &launch); err != nil {
				t.Fatal(err)
			}
			model := launch.Models["newnoa-managed"]
			if model.Model != "fixture-model" || model.BaseURL != "http://127.0.0.1:12345/v1" ||
				model.Backend != "chat_completions" || model.EnvKey != "NEWNOA_GROK_CREDENTIAL" ||
				strings.Contains(string(config), "offline-grok-key") {
				t.Fatal("isolated configuration omitted the selected model or persisted its credential")
			}
			select {
			case event := <-events:
				if event.Type != "session" || event.NativeID != "original" || event.Model != "fixture-model" {
					t.Fatalf("managed ACP binding was not confirmed: %+v", event)
				}
			case <-ctx.Done():
				t.Fatal("native session binding was not reported")
			}
			err = provider.StartTurn(ctx, remoteProviderInput{Text: "offline fixture", OperationID: "fixture-turn"})
			if err == nil || !strings.Contains(err.Error(), "HTTP 402") {
				t.Fatalf("structured points rejection was not reported: %v", err)
			}
			for {
				select {
				case event := <-events:
					if event.Type == "dispatch" && event.Delivery == "providerAccepted" {
						t.Fatal("rejected turn was acknowledged")
					}
					if event.Type == "error" {
						if event.State != "failed" || !strings.Contains(event.Error, "HTTP 402") {
							t.Fatalf("incorrect rejected turn result: %+v", event)
						}
						return
					}
				case <-ctx.Done():
					t.Fatal("native turn rejection was not published")
				}
			}
		})
	}
}

func TestRemoteGrokAuthorizationConfirmsACPWithoutDispatchingTurn(t *testing.T) {
	remoteProtocolExecutable(t, "grok", "authorization")
	cwd := t.TempDir()
	log := filepath.Join(cwd, "protocol.jsonl")
	var revocations atomic.Int32
	site := remoteSiteLaunch{
		Alias: "fixture-model", BaseURL: "http://127.0.0.1:12345", Secret: "nref_fixture_authorization",
		Revoke: func(context.Context) error { revocations.Add(1); return nil },
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = context.WithValue(ctx, remoteSiteLaunchKey{}, site)
	ctx = context.WithValue(ctx, remoteExecutorEnvironmentKey{}, []string{"NEWNOA_REMOTE_PROTOCOL_LOG=" + log})
	info, err := probeRemoteProvider(ctx, grokAgent, cwd)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Capabilities["actualModel"] || !info.Capabilities["resume"] || revocations.Load() != 1 {
		t.Fatalf("authorization did not confirm and release the managed session: %+v (revocations %d)", info, revocations.Load())
	}
	f, err := os.Open(log)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	reader := json.NewDecoder(f)
	for _, want := range []string{"initialize", "session/new"} {
		var request struct{ Method string }
		if err := reader.Decode(&request); err != nil || request.Method != want {
			t.Fatalf("authorization request %q, want %q: %v", request.Method, want, err)
		}
	}
	var extra json.RawMessage
	if err := reader.Decode(&extra); err != io.EOF {
		t.Fatalf("authorization dispatched an additional native request: %s, %v", extra, err)
	}
}
