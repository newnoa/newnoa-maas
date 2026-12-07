package main

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pelletier/go-toml/v2"
)

func TestConnectorPhoneRepublishesNetworkWithinLease(t *testing.T) {
	testConnectorPhoneNetworkLease(t, 0)
}

func TestConnectorPhoneStopsLeaseWhenPeerRegistrationFails(t *testing.T) {
	t.Run("initial registration", func(t *testing.T) {
		testConnectorPhoneNetworkLease(t, 1)
	})
	t.Run("network change", func(t *testing.T) {
		testConnectorPhoneNetworkLease(t, 2)
	})
}

func testConnectorPhoneNetworkLease(t *testing.T, rejectRegistration int) {
	t.Helper()
	t.Setenv("NEWNOA_STUN_SERVER", "")
	lanFile := filepath.Join(t.TempDir(), "phone-network")
	setNetwork := func(network string) {
		t.Helper()
		next := lanFile + ".next"
		if err := os.WriteFile(next, []byte(network), 0600); err != nil {
			t.Fatal(err)
		}
		if err := publishAtomicFile(next, lanFile); err != nil {
			t.Fatal(err)
		}
	}
	setNetwork("cellular")
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	processExited := make(chan struct{})
	processStopped := make(chan struct{})
	exitErr := errors.New("fixture tunnel stopped")
	original := embeddedFRP
	t.Cleanup(func() { embeddedFRP = original })
	const node = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	const proxy = "newnoa_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee_4"
	embeddedFRP = func(_ context.Context, path string) (connectorFRPProcess, error) {
		raw, err := os.ReadFile(path)
		if err != nil {
			return connectorFRPProcess{}, err
		}
		var config struct {
			WebServer map[string]any `toml:"webServer"`
			Proxies   []struct{ Name string }
		}
		if err := toml.Unmarshal(raw, &config); err != nil {
			return connectorFRPProcess{}, err
		}
		var names []string
		for _, p := range config.Proxies {
			names = append(names, p.Name)
		}
		want := []string{proxy, proxy + "_peer", proxy + "_relay"}
		if config.WebServer != nil || !slices.Equal(names, want) {
			t.Errorf("embedded FRP received dashboard fields or lost serving routes: %+v", config)
		}
		return connectorFRPProcess{
			done: processExited, err: func() error { return exitErr },
			ready: func(_ context.Context, names ...string) bool {
				if !slices.Equal(names, want) {
					t.Errorf("FRP readiness omitted a serving route: %v", names)
				}
				return true
			},
			stop: func() { close(processStopped) },
		}, nil
	}

	type registration struct {
		Epoch    int64
		URL      string
		Cellular bool
		Overlay  bool
	}
	registrations := make(chan registration, 8)
	var ready atomic.Bool
	var peerCalls atomic.Int32
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/connector/" + node + "/ready":
			ready.Store(true)
		case "/api/v1/connector/" + node + "/peer":
			if !ready.Load() {
				t.Error("peer advertised before ready callback")
			}
			if int(peerCalls.Add(1)) == rejectRegistration {
				http.Error(w, "fixture registration rejected", http.StatusServiceUnavailable)
				return
			}
			var request registration
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			select {
			case registrations <- request:
			case <-ctx.Done():
			}
		case "/api/v1/connector/" + node + "/tailscale/enrollment":
			http.Error(w, "Tailscale is not enabled in this fixture", http.StatusServiceUnavailable)
			return
		default:
			t.Errorf("unexpected control request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = io.WriteString(w, "{}")
	}))
	defer api.Close()
	n := &connector{ctx: ctx, nodeID: node, credential: "node_fixture", purpose: "serving",
		address: "127.0.0.1:18223", peerURL: "https://127.0.0.1:18224",
		peerAddress: "[::]:18224", peerLANFile: lanFile, control: api.URL, client: api.Client()}
	lease := nodeLease{Purpose: "serving", Epoch: 4, Credential: "frp_fixture"}
	lease.FRP.ServerAddr, lease.FRP.ServerName, lease.FRP.ServerPort = "127.0.0.1", "fixture.local", 12345
	lease.FRP.ProxyName, lease.FRP.RemotePort = proxy, 22000
	lease.FRP.TrustedCA = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: api.Certificate().Raw}))
	attempt := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		attempt <- n.attempt(lease)
	}()
	defer func() { cancel(); <-done }()
	wantRegistration := func(want registration) {
		t.Helper()
		select {
		case got := <-registrations:
			if got != want {
				t.Fatalf("peer registration = %+v, want %+v", got, want)
			}
		case err := <-attempt:
			t.Fatalf("tunnel exited before peer registration: %v", err)
		case <-ctx.Done():
			t.Fatal("peer network change was not registered")
		}
	}
	if rejectRegistration != 1 {
		wantRegistration(registration{Epoch: 4, URL: "https://127.0.0.1:18224", Cellular: true})
		setNetwork("192.168.20.35")
	}
	if rejectRegistration == 0 {
		wantRegistration(registration{Epoch: 4, URL: "https://192.168.20.35:18224"})
		setNetwork("cellular")
		wantRegistration(registration{Epoch: 4, URL: "https://127.0.0.1:18224", Cellular: true})
		close(processExited)
		if err := <-attempt; !errors.Is(err, exitErr) {
			t.Fatalf("tunnel exit was not reported: %v", err)
		}
	} else {
		select {
		case err := <-attempt:
			if err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("registration failure did not end the lease: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("failed registration did not end the lease")
		}
		if got := int(peerCalls.Load()); got != rejectRegistration {
			t.Fatalf("peer registration calls = %d, want %d", got, rejectRegistration)
		}
	}
	select {
	case <-processStopped:
	default:
		t.Fatal("tunnel process cleanup did not run")
	}
}

func TestConnectorSpeedRequiresApprovedStageAndUsableLocalMeasurement(t *testing.T) {
	const goodTimings = `{"timings":{"prompt_n":4064,"cache_n":0,"predicted_n":32,"prompt_per_second":120,"predicted_per_second":25}}`
	cases := []struct {
		name       string
		request    string
		completion string
		wantStatus int
		wantCalls  int32
	}{
		{"different stage", `{"model":"fixture","contextTokens":8192}`, "", http.StatusConflict, 0},
		{"missing stage", `{"model":"fixture"}`, "", http.StatusConflict, 0},
		{"cached prompt", `{"model":"fixture","contextTokens":4096}`, `{"timings":{"prompt_n":4064,"cache_n":32,"predicted_n":32,"prompt_per_second":120,"predicted_per_second":25}}`, http.StatusUnprocessableEntity, 2},
		{"complete cold prompt", `{"model":"fixture","contextTokens":4096}`, goodTimings, http.StatusOK, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var backendCalls, controlCalls atomic.Int32
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				backendCalls.Add(1)
				if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer benchmark-fixture" {
					t.Error("incorrect local benchmark method or credential")
				}
				switch r.URL.Path {
				case "/prefix/tokenize":
					if err := json.NewEncoder(w).Encode(map[string][]int{"tokens": make([]int, 4064)}); err != nil {
						t.Error(err)
					}
				case "/prefix/completion":
					_, _ = io.WriteString(w, tc.completion)
				default:
					t.Errorf("unexpected benchmark backend path %q", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer backend.Close()
			control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				controlCalls.Add(1)
				var claim struct {
					InferencePath string
					BodyDigest    string
				}
				expectedDigest := hash([]byte("POST /v1/newnoa/model-speed\n" + tc.request))
				if err := json.NewDecoder(r.Body).Decode(&claim); err != nil ||
					r.URL.Path != "/api/v1/connector/model-checks/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee/consume" ||
					claim.InferencePath != "/v1/newnoa/model-speed" || claim.BodyDigest != expectedDigest {
					t.Error("benchmark stage was not bound to the consumed permit")
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"model": "fixture", "endpoint": backend.URL + "/prefix/v1",
					"apiKey": "benchmark-fixture", "speedContext": 4096, "httpMethod": "POST", "inferencePath": "/v1/newnoa/model-speed"})
			}))
			defer control.Close()
			n := &connector{purpose: "serving", control: control.URL, credential: "node_fixture", client: control.Client()}
			out := httptest.NewRecorder()
			n.ServeHTTP(out, probeRequest(http.MethodPost, "/v1/newnoa/model-speed", []byte(tc.request)))
			if out.Code != tc.wantStatus || controlCalls.Load() != 1 || backendCalls.Load() != tc.wantCalls {
				t.Fatalf("response %d, control=%d backend=%d: %s", out.Code, controlCalls.Load(), backendCalls.Load(), out.Body)
			}
			if out.Code != http.StatusOK {
				if out.Header().Get("X-Newnoa-Probe-Upstream") != "" {
					t.Fatal("failed benchmark marked as executed successfully")
				}
				return
			}
			var measurement localSpeedMeasurement
			want := localSpeedMeasurement{InputTokens: 4064, OutputTokens: 32, PrefillTokensPerSecond: 120, DecodeTokensPerSecond: 25}
			if err := json.NewDecoder(out.Body).Decode(&measurement); err != nil ||
				measurement != want || out.Header().Get("X-Newnoa-Probe-Upstream") != "1" {
				t.Fatalf("benchmark response %+v headers=%v: %v", measurement, out.Header(), err)
			}
		})
	}
}
