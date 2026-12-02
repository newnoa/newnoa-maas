package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestTranscriptionExecution(t *testing.T) {
	for _, output := range []string{`{"text":"hello"}`, `{"text":""}`, `{"text":null}`, `{"error":"bad"}`} {
		t.Run(output, func(t *testing.T) {
			var execution, state string
			calls := 0
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				raw, _ := io.ReadAll(r.Body)
				sum := sha256.Sum256(append([]byte("POST /v1/audio/transcriptions\n"+r.Header.Get("Content-Type")+"\n"), raw...))
				if hex.EncodeToString(sum[:]) != execution {
					t.Error("multipart content type not bound")
				}
				r.Body = io.NopCloser(bytes.NewReader(raw))
				if err := r.ParseMultipartForm(1 << 20); err != nil {
					t.Fatal(err)
				}
				defer r.MultipartForm.RemoveAll()
				file, _, err := r.FormFile("file")
				if err != nil {
					t.Fatal(err)
				}
				defer file.Close()
				audio, _ := io.ReadAll(file)
				if r.FormValue("model") != "upstream-whisper" || string(audio) != "RIFFfixture" {
					t.Error("model or audio changed")
				}
				io.WriteString(w, output)
			}))
			defer upstream.Close()
			api := meterFixtureServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				json.NewDecoder(r.Body).Decode(&body)
				switch {
				case strings.HasSuffix(r.URL.Path, "/authorize"):
					io.WriteString(w, `{"model":"upstream-whisper"}`)
				case strings.HasSuffix(r.URL.Path, "/dispatches"):
					if body["inferencePath"] != "/v1/audio/transcriptions" {
						t.Error("ASR type missing")
					}
					execution, _ = body["executionDigest"].(string)
					json.NewEncoder(w).Encode(map[string]any{"requestId": "asr-test", "permit": "fixture", "endpoint": upstream.URL})
				case strings.HasSuffix(r.URL.Path, "/finalize"):
					state, _ = body["status"].(string)
					if body["inputTokens"] != nil || body["outputTokens"] != nil {
						t.Error("invented token billing")
					}
					io.WriteString(w, `{}`)
				default:
					io.WriteString(w, `{}`)
				}
			}))
			defer api.Close()
			var buf bytes.Buffer
			form := multipart.NewWriter(&buf)
			form.WriteField("model", "deployment")
			form.WriteField("response_format", "json")
			file, _ := form.CreateFormFile("file", "sample.wav")
			file.Write([]byte("RIFFfixture"))
			form.Close()
			req := httptest.NewRequest("POST", "/v1/audio/transcriptions", &buf)
			req.Header.Set("Content-Type", form.FormDataContentType())
			req.Header.Set("X-Api-Key", "nn_fixture")
			req.Header.Set("Authorization", "Bearer ses_client_login")
			res := httptest.NewRecorder()
			newGateway(api.URL, "internal", "fixture", []string{"127.0.0.1"}).ServeHTTP(res, req)
			code, want := 502, "unknown"
			if output == `{"text":"hello"}` || output == `{"text":""}` {
				code, want = 200, "succeeded"
			}
			if res.Code != code || state != want || calls != 1 {
				t.Fatalf("code=%d state=%s calls=%d body=%s", res.Code, state, calls, res.Body)
			}
		})
	}
}

func TestTranscriptionRejectsAmbiguousOrUnsupportedFields(t *testing.T) {
	for _, fields := range [][][2]string{
		{{"model", "one"}, {"model", "two"}},
		{{"response_format", "text"}}, {{"stream", "1"}}, {{"stream", "TRUE"}}, {{"stream", "true"}, {"stream", "false"}},
		{{"temperature", "NaN"}}, {{"temperature", "1.1"}},
		{{"language", ""}}, {{"unknown", "x"}},
	} {
		var buf bytes.Buffer
		form := multipart.NewWriter(&buf)
		form.WriteField("model", "fixture")
		for _, field := range fields {
			form.WriteField(field[0], field[1])
		}
		file, _ := form.CreateFormFile("file", "audio.wav")
		file.Write([]byte("RIFFtest"))
		form.Close()
		if _, err := parseTranscription(buf.Bytes(), form.FormDataContentType()); err == nil {
			t.Fatalf("accepted %v", fields)
		}
	}
	for _, contentType := range []string{"application/json", "multipart/form-data", "multipart/form-data; boundary=wrong"} {
		if _, err := parseTranscription([]byte(`{}`), contentType); err == nil {
			t.Fatal("accepted malformed multipart")
		}
	}
	raw := "--b\r\nContent-Disposition: form-data; name=\"model\"\r\nContent-Disposition: form-data; name=\"other\"\r\n\r\nmodel\r\n--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"audio.wav\"\r\n\r\nRIFFtest\r\n--b--\r\n"
	if _, err := parseTranscription([]byte(raw), "multipart/form-data; boundary=b"); err == nil {
		t.Fatal("duplicate disposition accepted")
	}
}

func TestExplicitSourceAudioConsentIsLocalToGateway(t *testing.T) {
	build := func(header, raw string) []byte {
		return []byte("--b\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nm\r\n--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"sample.wav\"\r\nContent-Type: audio/wav\r\n" + header + "\r\n" + raw + "\r\n--b--\r\n")
	}
	for _, consent := range []bool{false, true} {
		header := ""
		if consent {
			header = "X-Newnoa-Save-ASR-Audio: 1\r\n"
		}
		raw := build(header, "RIFF...original...")
		form, err := parseTranscription(raw, "multipart/form-data; boundary=b")
		if err != nil || (len(form.savedSource) > 0) != consent {
			t.Fatal(consent, err)
		}
		if consent && string(form.savedSource) != "RIFF...original..." {
			t.Fatal("source changed")
		}
		upstream, _, err := form.encode("processed")
		if err != nil || bytes.Contains(bytes.ToLower(upstream), []byte("save-asr-audio")) || !bytes.Contains(upstream, []byte("RIFF...original...")) {
			t.Fatal("supplier envelope", err)
		}
	}
	if _, err := parseTranscription(build("X-Newnoa-Save-ASR-Audio: yes\r\n", "abc"), "multipart/form-data; boundary=b"); err == nil {
		t.Fatal("ambiguous consent")
	}
}

func TestSourceRecordingSentOnlyAfterOwnCloudArchiveAcknowledgement(t *testing.T) {
	const rid = "00000000-0000-0000-0000-000000000001"
	const key = "00000000-0000-0000-0000-000000000002"
	for _, mode := range []string{"cloud", "off"} {
		var order []string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			order = append(order, r.URL.Path)
			switch r.URL.Path {
			case "/api/v1/client/history/policy":
				json.NewEncoder(w).Encode(map[string]any{"id": rid, "mode": mode})
			case "/api/v1/client/history":
				json.NewEncoder(w).Encode(map[string]any{"saved": true})
			case "/api/v1/internal/requests/" + rid + "/asr-audio":
				var entry struct {
					Audio                    []byte
					Consent                  bool
					KeyID, Permit, GatewayID string
				}
				if err := json.NewDecoder(r.Body).Decode(&entry); err != nil || !entry.Consent || entry.KeyID != key || entry.Permit != "permit" || entry.GatewayID != "gateway" || string(entry.Audio) != "source" || r.Header.Get("Authorization") != "Bearer internal" {
					t.Error("incorrect source binding", err)
				}
				json.NewEncoder(w).Encode(map[string]bool{"saved": true})
			default:
				t.Error("unexpected endpoint", r.URL.Path)
				w.WriteHeader(400)
			}
		}))
		g := &gateway{api: server.URL, client: server.Client(), id: "gateway", token: "internal"}
		req := httptest.NewRequest("POST", "/v1/audio/transcriptions", nil)
		req.Header.Set("Content-Type", "multipart/form-data; boundary=b")
		raw := []byte("--b\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nmodel\r\n--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"file.wav\"\r\n\r\nsource\r\n--b--\r\n")
		writer, finish := g.captureCloudHistory(httptest.NewRecorder(), req, "user", key, rid, raw, sourceRecording{[]byte("source"), "permit"})
		writer.Write([]byte(`{"text":"example"}`))
		finish()
		server.Close()
		want := 1
		if mode == "cloud" {
			want = 3
		}
		if len(order) != want {
			t.Fatal(mode, order)
		}
	}
}
