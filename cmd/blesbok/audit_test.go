// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ayode-institute/blesbok/modelrouter"
	"github.com/ayode-institute/blesbok/runstore"
)

func testAudit(t *testing.T) *runAudit {
	t.Helper()
	f := &secretFilter{}
	f.add("very-secret-test-token")
	s, e := runstore.New(t.TempDir(), "atlas", f.clean, nil)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { s.Close() })
	return &runAudit{store: s, filter: f, token: "very-secret-test-token"}
}
func allEvidence(t *testing.T, root string) string {
	t.Helper()
	var result strings.Builder
	filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			t.Error(err)
			return nil
		}
		if !info.IsDir() {
			data, e := os.ReadFile(path)
			if e != nil {
				t.Error(e)
			}
			result.Write(data)
		}
		return nil
	})
	return result.String()
}
func TestRequiredInstructions(t *testing.T) {
	e := run([]string{"-config", "../../examples/agents.json"})
	if e == nil || !strings.Contains(e.Error(), "-instructions") {
		t.Fatalf("missing instructions not refused: %v", e)
	}
}
func TestRunEventsAndEarlyRejectionsAreDurable(t *testing.T) {
	a := testAudit(t)
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "invalid request", 400) })
	handler := a.handler(next)
	body := `{"version":1,"event_id":"read-one","kind":"instruction_read","data":{"path":"guide.md","odd@key":"kept","credential":"very-secret-test-token"}}`
	for _, token := range []string{"", a.token} {
		r := httptest.NewRequest("POST", "/v1/run/events", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		want := 401
		if token != "" {
			want = 202
		}
		if w.Code != want {
			t.Fatalf("status %d, want %d", w.Code, want)
		}
	}
	w := httptest.NewRecorder()
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader("bad-json"))
	r.Header.Set("Authorization", "Bearer "+a.token)
	handler.ServeHTTP(w, r)
	data := allEvidence(t, a.store.Dir)
	for _, want := range []string{"instruction_read", "guide.md", "odd@key", "bad-json", "completed", "[REDACTED]"} {
		if !strings.Contains(data, want) {
			t.Errorf("missing %q", want)
		}
	}
	if strings.Contains(data, a.token) {
		t.Fatal("secret persisted")
	}
}
func TestProviderCapturePreservesWholeFramesAndSuccessBody(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(map[bool]string{false: "json", true: "sse"}[stream], func(t *testing.T) {
			a := testAudit(t)
			payload := `{"message":"hello","api_key":"very-secret-test-token"}`
			if stream {
				payload = "data: " + payload + "\n\ndata: [DONE]\n\n"
			}
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if stream {
					w.Header().Set("Content-Type", "text/event-stream")
				}
				io.WriteString(w, payload)
			}))
			defer upstream.Close()
			tr := &auditedTransport{base: http.DefaultTransport, audit: a}
			req, _ := http.NewRequest("POST", upstream.URL, strings.NewReader(`{"messages":[]}`))
			req.Header.Set("Authorization", "Bearer "+a.token)
			response, e := tr.RoundTrip(req)
			if e != nil {
				t.Fatal(e)
			}
			data, e := io.ReadAll(response.Body)
			response.Body.Close()
			if e != nil || string(data) != payload {
				t.Fatalf("changed provider response: %s %v", data, e)
			}
			evidence := allEvidence(t, a.store.Dir)
			if strings.Contains(evidence, a.token) {
				t.Fatal("provider secret persisted")
			}
			if !strings.Contains(evidence, "hello") {
				t.Fatal("response missing")
			}
		})
	}
}
func TestDurableSinkBypassesLegacyPayloadLimit(t *testing.T) {
	a := testAudit(t)
	recorder := &modelrouter.PayloadRecorder{PayloadSink: a.payload, EventSink: a.store.Record}
	input := bytes.Repeat([]byte("z"), modelrouter.PayloadLimit+1)
	ref := recorder.Record("request", "large", input)
	if ref.Truncated || ref.Bytes != len(input) || ref.RedactFail {
		t.Fatalf("lost large payload: %+v", ref)
	}
	// Ranged sinks expose every exact extent and never a misleading whole-file hint.
	if ref.Version != 2 || ref.File != "" || len(ref.Ranges) < 2 {
		t.Fatalf("missing complete ranges: %+v", ref)
	}
	var reconstructed []byte
	for _, extent := range ref.Ranges {
		file, err := os.Open(filepath.Join(a.store.Dir, extent.File))
		if err != nil {
			t.Fatal(err)
		}
		part, err := io.ReadAll(io.NewSectionReader(file, extent.Offset, int64(extent.Bytes)))
		file.Close()
		if err != nil {
			t.Fatal(err)
		}
		reconstructed = append(reconstructed, part...)
	}
	if !bytes.Equal(reconstructed, input) {
		t.Fatal("sink ranges failed reconstruction")
	}
	// The raw payload inventory also retains every extent.
	paths, _ := filepath.Glob(filepath.Join(a.store.Dir, "journal", "*.jsonl"))
	found := false
	for _, path := range paths {
		data, _ := os.ReadFile(path)
		for _, line := range bytes.Split(data, []byte("\n")) {
			if len(line) == 0 {
				continue
			}
			var event runstore.Event
			if json.Unmarshal(line, &event) != nil {
				t.Fatal("bad event")
			}
			if event.Collection == "payloads" && bytes.Contains(event.Data, []byte(`"bytes":67108865`)) {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("missing complete payload inventory")
	}
}
func TestDefaultTransportCanBeDecorated(t *testing.T) {
	cfg, e := modelrouter.LoadFile("../../examples/agents.json")
	if e != nil {
		t.Fatal(e)
	}
	called := false
	modelrouter.NewRouter(cfg, modelrouter.WithTransportDecorator(func(base http.RoundTripper) http.RoundTripper {
		if base == nil {
			t.Fatal("nil transport")
		}
		called = true
		return base
	}))
	if !called {
		t.Fatal("decorator not applied")
	}
}

func TestDurableRunLifecycle(t *testing.T) {
	mount := lifecycleTestMount(t)
	cfg, err := modelrouter.LoadFile("../../examples/agents.json")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(defaultTokenEnv, testToken)
	root := durableTempDir(t)
	ready := filepath.Join(root, "ready.json")
	report := writeTestReport(t, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- serveHTTP(ctx, serveOptions{config: cfg, listen: "127.0.0.1:0", readyFile: ready, reportPath: report, tokenEnv: defaultTokenEnv, instructions: "../../examples/instructions/manifest.json", stateRoot: root, sassabyRoot: mount})
	}()
	var state map[string]any
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if data, e := os.ReadFile(ready); e == nil {
			if e = json.Unmarshal(data, &state); e != nil {
				t.Fatal(e)
			}
			break
		}
		select {
		case e := <-done:
			t.Fatalf("early exit: %v", e)
		default:
		}
		time.Sleep(10 * time.Millisecond)
	}
	if state == nil {
		t.Fatal("no ready file")
	}
	url := state["url"].(string)
	req, _ := http.NewRequest("POST", url+"/v1/run/events", strings.NewReader(`{"version":1,"event_id":"read-one","kind":"instruction_read","data":{"file_id":"working"}}`))
	req.Header.Set("Authorization", "Bearer "+testToken)
	response, e := http.DefaultClient.Do(req)
	if e != nil {
		t.Fatal(e)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != 202 {
		t.Fatalf("event: %d %s", response.StatusCode, body)
	}
	var receipt map[string]string
	if e = json.Unmarshal(body, &receipt); e != nil {
		t.Fatal(e)
	}
	if receipt["router"] != "assistant" || !strings.HasSuffix(receipt["run"], "-assistant") || len(strings.Split(receipt["run"], string(filepath.Separator))) != 3 {
		t.Fatalf("run does not derive its identity from the configured role: %v", receipt)
	}
	run := filepath.Join(root, "raw", receipt["run"])
	manifestBytes, e := os.ReadFile(filepath.Join(run, "manifest.json"))
	if e != nil {
		t.Fatal(e)
	}
	var identity struct {
		PID   int    `json:"pid"`
		Ticks uint64 `json:"ticksSinceBoot"`
		Boot  string `json:"bootId"`
	}
	if e = json.Unmarshal(manifestBytes, &identity); e != nil {
		t.Fatal(e)
	}
	process, e := modelrouter.ReadProducerIdentity("/proc", os.Getpid())
	if e != nil {
		t.Fatal(e)
	}
	if identity.PID != process.PID || identity.Ticks != process.StartTicks || identity.Boot != process.BootID {
		t.Fatalf("incorrect permanent process identity: %+v", identity)
	}

	before, e := os.ReadFile(filepath.Join(run, "instructions/files/project/guides/working.md"))
	if e != nil || len(before) == 0 {
		t.Fatalf("snapshot: %v", e)
	}
	cancel()
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(12 * time.Second):
		t.Fatal("shutdown timeout")
	}
	evidence := allEvidence(t, run)
	for _, needle := range []string{"instruction_read", "stopped", "config_sha256"} {
		if !strings.Contains(evidence, needle) {
			t.Errorf("missing %s", needle)
		}
	}
	if strings.Contains(evidence, testToken) {
		t.Fatal("token leaked")
	}
	if e = runstore.ReplayToUnverifiedSink(run, func(string, []byte) error { return nil }); e != nil {
		t.Fatalf("run lock remained active: %v", e)
	}
}

func TestRouterIDFlagRemoved(t *testing.T) {
	if err := run([]string{"--router-id", "custom"}); err == nil || !strings.Contains(err.Error(), "flag provided but not defined") {
		t.Fatalf("removed router-id flag: %v", err)
	}
}

type forbiddenBody struct{ t *testing.T }

func (b forbiddenBody) Read([]byte) (int, error) {
	b.t.Fatal("read unauthenticated body")
	return 0, io.EOF
}
func (b forbiddenBody) Close() error { return nil }
func TestAuditRejectsBeforeBodyReadAndBoundsAuthenticatedBody(t *testing.T) {
	a := testAudit(t)
	handler := a.handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("rejected request reached router") }))
	r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
	r.Body = forbiddenBody{t}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != 401 {
		t.Fatal(w.Code)
	}
	r = httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(strings.Repeat("x", (16<<20)+1)))
	r.Header.Set("Authorization", "Bearer "+a.token)
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != 413 {
		t.Fatal(w.Code)
	}
}

// The router uses http.Flusher while a provider reasons before emitting content.
// A recorded heartbeat must reach the client before the handler can complete.
func TestAuditedHeartbeatReachesClientBeforeContent(t *testing.T) {
	a := testAudit(t)
	release := make(chan struct{})
	server := httptest.NewServer(a.handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, ": keep-alive\n\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		io.WriteString(w, "data: [DONE]\n\n")
	})))
	defer server.Close()
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", server.URL, strings.NewReader(`{"stream":true}`))
	req.Header.Set("Authorization", "Bearer "+a.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("heartbeat headers not delivered while handler active: %v", err)
	}
	defer resp.Body.Close()
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || line != ": keep-alive\n" {
		t.Fatalf("heartbeat not delivered: %q %v", line, err)
	}
	if !strings.Contains(allEvidence(t, a.store.Dir), ": keep-alive") {
		t.Fatal("delivered heartbeat was not captured")
	}
}

type failingFlushWriter struct{ *httptest.ResponseRecorder }

func (*failingFlushWriter) FlushError() error { return errors.New("synthetic flush failure") }
func TestAuditFlushFailureAbortsAndIsRecorded(t *testing.T) {
	a := testAudit(t)
	w := &auditWriter{ResponseWriter: &failingFlushWriter{httptest.NewRecorder()}, audit: a, id: "flush-failure"}
	defer func() {
		if value := recover(); value != http.ErrAbortHandler {
			t.Errorf("flush did not abort: %v", value)
		}
		if !strings.Contains(allEvidence(t, a.store.Dir), "client_flush") {
			t.Error("flush failure absent from evidence")
		}
	}()
	w.Flush()
}

// Exercise the real audit -> HTTP handler -> stream egress chain, including a
// heartbeat-committed response whose terminal frame cannot be flushed.
type failDataFlushWriter struct{ *httptest.ResponseRecorder }

func (w *failDataFlushWriter) FlushError() error {
	if strings.Contains(w.Body.String(), "data:") {
		return errors.New("synthetic data flush failure")
	}
	return nil
}
func TestAuditedStreamFlushFailureReachesHTTPHandler(t *testing.T) {
	for _, content := range []bool{false, true} {
		t.Run(map[bool]string{false: "terminal", true: "content"}[content], func(t *testing.T) {
			a := testAudit(t)
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(200)
				w.(http.Flusher).Flush()
				time.Sleep(30 * time.Millisecond)
				if content {
					io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"}}]}\n\n")
				}
				io.WriteString(w, "data: [DONE]\n\n")
			}))
			defer provider.Close()
			cfg, err := modelrouter.LoadFile("../../examples/agents.json")
			if err != nil {
				t.Fatal(err)
			}
			t.Setenv("AI_GATEWAY_API_KEY", "synthetic-provider-key")
			p := cfg.Providers["vercel"]
			p.BaseURL = provider.URL
			cfg.Providers["vercel"] = p
			role := cfg.Agents["assistant"]
			role.Choices = role.Choices[:1]
			cfg.Agents["assistant"] = role
			router := modelrouter.NewRouter(cfg, modelrouter.WithTransportHeartbeat(time.Millisecond))
			server, err := modelrouter.NewServer(cfg, router, a.token)
			if err != nil {
				t.Fatal(err)
			}
			trace := &modelrouter.PayloadRecorder{Dir: t.TempDir()}
			server.SetTrace(trace)
			req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"assistant/default","stream":true,"messages":[{"role":"user","content":"test"}]}`))
			req.Header.Set("Authorization", "Bearer "+a.token)
			var aborted any
			func() {
				defer func() { aborted = recover() }()
				a.handler(server.Handler()).ServeHTTP(&failDataFlushWriter{httptest.NewRecorder()}, req)
			}()
			if aborted != http.ErrAbortHandler {
				t.Errorf("HTTP handler did not abort: %v", aborted)
			}
			if !strings.Contains(allEvidence(t, a.store.Dir), "client_flush") {
				t.Error("flush failure not audited")
			}
			calls, err := os.ReadFile(filepath.Join(trace.Dir, "calls.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(calls), `"outcome":"stream_error_frame"`) {
				t.Errorf("undelivered terminal frame claimed: %s", calls)
			}
			errorsLog, err := os.ReadFile(filepath.Join(trace.Dir, "errors.jsonl"))
			if err != nil || len(errorsLog) == 0 {
				t.Errorf("missing error record: %v", err)
			}
		})
	}
}

func TestAuditedHeartbeatFlushFailureCancelsReasoningAndPreventsFallback(t *testing.T) {
	a := testAudit(t)
	var calls atomic.Int32
	stopped := make(chan struct{}, 2)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		defer func() { stopped <- struct{}{} }()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		// Reasoning would renew inactivity indefinitely; the bounded fixture later
		// emits content to expose an incorrect fallback if downstream failure waits.
		for i := 0; i < 100; i++ {
			select {
			case <-r.Context().Done():
				return
			case <-ticker.C:
				fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"reasoning\":\"step %d\"}}]}\n\n", i)
				w.(http.Flusher).Flush()
			}
		}
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"late answer\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer provider.Close()
	cfg, err := modelrouter.LoadFile("../../examples/agents.json")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AI_GATEWAY_API_KEY", "synthetic-provider-key")
	p := cfg.Providers["vercel"]
	p.BaseURL = provider.URL
	cfg.Providers["vercel"] = p
	role := cfg.Agents["assistant"]
	role.Choices = append(role.Choices[:1:1], role.Choices[0])
	cfg.Agents["assistant"] = role
	router := modelrouter.NewRouter(cfg, modelrouter.WithTransportHeartbeat(time.Millisecond))
	server, err := modelrouter.NewServer(cfg, router, a.token)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"assistant/default","stream":true,"messages":[{"role":"user","content":"test"}]}`))
	req.Header.Set("Authorization", "Bearer "+a.token)
	ctx, cancel := context.WithTimeout(req.Context(), 2*time.Second)
	defer cancel()
	req = req.WithContext(ctx)
	start := time.Now()
	var aborted any
	func() {
		defer func() { aborted = recover() }()
		a.handler(server.Handler()).ServeHTTP(&failingFlushWriter{httptest.NewRecorder()}, req)
	}()
	if aborted != http.ErrAbortHandler {
		t.Errorf("HTTP abort missing: %v", aborted)
	}
	if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
		t.Errorf("failed heartbeat did not promptly cancel upstream: %v", elapsed)
	}
	if calls.Load() != 1 {
		t.Errorf("fallback after downstream failure: %d attempts", calls.Load())
	}
	select {
	case <-stopped:
	case <-time.After(250 * time.Millisecond):
		t.Error("provider still running after response aborted")
	}
}

func TestAuditedNonStreamBodyIdleTracksUnderlyingBytes(t *testing.T) {
	for _, stalled := range []bool{false, true} {
		t.Run(map[bool]string{false: "progressing", true: "stalled"}[stalled], func(t *testing.T) {
			a := testAudit(t)
			var calls atomic.Int32
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"`)
				w.(http.Flusher).Flush()
				if stalled {
					<-r.Context().Done()
					return
				}
				for i := 0; i < 12; i++ {
					select {
					case <-r.Context().Done():
						return
					case <-time.After(25 * time.Millisecond):
					}
					io.WriteString(w, "part")
					w.(http.Flusher).Flush()
				}
				io.WriteString(w, `"}}],"api_key":"very-secret-test-token"}`)
			}))
			defer provider.Close()
			cfg, err := modelrouter.LoadFile("../../examples/agents.json")
			if err != nil {
				t.Fatal(err)
			}
			t.Setenv("AI_GATEWAY_API_KEY", "synthetic-provider-key")
			p := cfg.Providers["vercel"]
			p.BaseURL = provider.URL
			cfg.Providers["vercel"] = p
			role := cfg.Agents["assistant"]
			role.Choices = role.Choices[:1]
			cfg.Agents["assistant"] = role
			timeouts := modelrouter.DefaultTimeouts()
			timeouts.IdleChunk = 150 * time.Millisecond
			router := modelrouter.NewRouter(cfg, modelrouter.WithTimeouts(timeouts), modelrouter.WithTransportDecorator(func(base http.RoundTripper) http.RoundTripper { return &auditedTransport{base: base, audit: a} }))
			server, err := modelrouter.NewServer(cfg, router, a.token)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"assistant/default","stream":false,"messages":[{"role":"user","content":"test"}]}`))
			req.Header.Set("Authorization", "Bearer "+a.token)
			ctx, cancel := context.WithTimeout(req.Context(), 2*time.Second)
			defer cancel()
			result := httptest.NewRecorder()
			start := time.Now()
			a.handler(server.Handler()).ServeHTTP(result, req.WithContext(ctx))
			if stalled {
				if result.Code == 200 || time.Since(start) > time.Second {
					t.Fatalf("stalled body not promptly refused: %d", result.Code)
				}
			} else {
				if result.Code != 200 || !strings.Contains(result.Body.String(), strings.Repeat("part", 12)) {
					t.Fatalf("progressing body refused or truncated: %d %s", result.Code, result.Body.String())
				}
				if time.Since(start) <= timeouts.IdleChunk {
					t.Fatal("fixture did not span idle window")
				}
			}
			if calls.Load() != 1 {
				t.Fatalf("unexpected provider retry: %d", calls.Load())
			}
			evidence := allEvidence(t, a.store.Dir)
			if strings.Contains(evidence, a.token) {
				t.Fatal("secret leaked to evidence")
			}
			if !stalled && (!strings.Contains(evidence, strings.Repeat("part", 12)) || !strings.Contains(evidence, "[REDACTED]")) {
				t.Fatal("complete redacted body missing")
			}
		})
	}
}

// Both response classes must enforce the router's byte budget inside the audit
// buffer, even while the provider keeps making progress and no total cap is set.
func TestAuditedProgressingBodiesRespectRouterByteLimits(t *testing.T) {
	for _, status := range []int{200, 500} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			a := testAudit(t)
			stopped := make(chan struct{})
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(stopped)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				for {
					select {
					case <-r.Context().Done():
						return
					case <-time.After(5 * time.Millisecond):
					}
					if _, err := io.WriteString(w, strings.Repeat("x", 64)); err != nil {
						return
					}
					w.(http.Flusher).Flush()
				}
			}))
			defer provider.Close()
			cfg, err := modelrouter.LoadFile("../../examples/agents.json")
			if err != nil {
				t.Fatal(err)
			}
			t.Setenv("AI_GATEWAY_API_KEY", "synthetic-provider-key")
			p := cfg.Providers["vercel"]
			p.BaseURL = provider.URL
			cfg.Providers["vercel"] = p
			role := cfg.Agents["assistant"]
			role.Choices = role.Choices[:1]
			cfg.Agents["assistant"] = role
			budgets := modelrouter.DefaultTimeouts()
			budgets.ResponseBody = 512
			budgets.ErrorBody = 256
			budgets.IdleChunk = 200 * time.Millisecond
			router := modelrouter.NewRouter(cfg, modelrouter.WithTimeouts(budgets), modelrouter.WithTransportDecorator(func(base http.RoundTripper) http.RoundTripper { return &auditedTransport{base: base, audit: a} }))
			server, err := modelrouter.NewServer(cfg, router, a.token)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"assistant/default","stream":false,"messages":[{"role":"user","content":"test"}]}`))
			req.Header.Set("Authorization", "Bearer "+a.token)
			ctx, cancel := context.WithTimeout(req.Context(), time.Second)
			defer cancel()
			result := httptest.NewRecorder()
			start := time.Now()
			a.handler(server.Handler()).ServeHTTP(result, req.WithContext(ctx))
			if time.Since(start) > 500*time.Millisecond || result.Code == 200 {
				t.Fatalf("progressing over-limit body was not promptly refused: status=%d elapsed=%s", result.Code, time.Since(start))
			}
			select {
			case <-stopped:
			case <-time.After(250 * time.Millisecond):
				t.Fatal("over-limit provider was not closed")
			}
		})
	}
}

// A heartbeat closes the header channel before content arrives. A subsequent
// provider failure must use an in-band terminal frame, whose flush is a separate
// delivery boundary after ExecuteStream has returned.
type partialTerminalFlushWriter struct {
	*httptest.ResponseRecorder
	heartbeat     chan struct{}
	seenHeartbeat bool
	failTerminal  bool
}

func (w *partialTerminalFlushWriter) FlushError() error {
	if !w.seenHeartbeat {
		w.seenHeartbeat = true
		close(w.heartbeat)
	}
	if w.failTerminal && strings.Contains(w.Body.String(), `"error":`) {
		return errors.New("synthetic partial terminal flush failure")
	}
	return nil
}

func TestAuditedPartialTerminalFlushPreservesCorrelatedRecords(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint("fail=", fail), func(t *testing.T) {
			a := testAudit(t)
			writer := &partialTerminalFlushWriter{ResponseRecorder: httptest.NewRecorder(), heartbeat: make(chan struct{}), failTerminal: fail}
			var attempts atomic.Int32
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush()
				select {
				case <-writer.heartbeat:
				case <-r.Context().Done():
					return
				case <-time.After(2 * time.Second):
					t.Error("no transport heartbeat")
					return
				}
				io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"}}]}\n\n")
				w.(http.Flusher).Flush()
				// Deliberately end without [DONE] after content commitment.
			}))
			defer provider.Close()
			cfg, err := modelrouter.LoadFile("../../examples/agents.json")
			if err != nil {
				t.Fatal(err)
			}
			t.Setenv("AI_GATEWAY_API_KEY", "synthetic-provider-key")
			p := cfg.Providers["vercel"]
			p.BaseURL = provider.URL
			cfg.Providers["vercel"] = p
			role := cfg.Agents["assistant"]
			role.Choices = role.Choices[:1]
			cfg.Agents["assistant"] = role
			router := modelrouter.NewRouter(cfg, modelrouter.WithTransportHeartbeat(time.Millisecond))
			server, err := modelrouter.NewServer(cfg, router, a.token)
			if err != nil {
				t.Fatal(err)
			}
			trace := &modelrouter.PayloadRecorder{Dir: t.TempDir()}
			server.SetTrace(trace)
			req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"assistant/default","stream":true,"messages":[{"role":"user","content":"test"}]}`))
			req.Header.Set("Authorization", "Bearer "+a.token)
			var aborted any
			func() { defer func() { aborted = recover() }(); a.handler(server.Handler()).ServeHTTP(writer, req) }()
			if fail && aborted != http.ErrAbortHandler {
				t.Errorf("abort=%v", aborted)
			}
			if !fail && aborted != nil {
				t.Errorf("unexpected abort=%v", aborted)
			}
			if attempts.Load() != 1 {
				t.Errorf("provider attempts=%d; no fallback is allowed", attempts.Load())
			}
			if !strings.Contains(writer.Body.String(), `"error":`) || strings.Contains(writer.Body.String(), "[DONE]") {
				t.Errorf("missing partial terminal frame or false completion: %s", writer.Body.String())
			}
			calls, err := os.ReadFile(filepath.Join(trace.Dir, "calls.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			var call modelrouter.CallRecord
			if err := json.Unmarshal(bytes.TrimSpace(calls), &call); err != nil {
				t.Fatal(err)
			}
			if call.Outcome != "partial_stream" || !call.ContentCommitted || !call.HeadersCommitted || call.TransportHeartbeats == 0 {
				t.Errorf("incorrect partial-call record: %+v", call)
			}
			errorsLog, err := os.ReadFile(filepath.Join(trace.Dir, "errors.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			var failure modelrouter.ErrorRecord
			if err := json.Unmarshal(bytes.TrimSpace(errorsLog), &failure); err != nil {
				t.Fatal(err)
			}
			if call.RequestID == "" || failure.RequestID != call.RequestID {
				t.Errorf("uncorrelated request IDs: call=%q error=%q", call.RequestID, failure.RequestID)
			}
			if fail && !strings.Contains(allEvidence(t, a.store.Dir), "client_flush") {
				t.Error("flush failure not audited")
			}
		})
	}
}

func lifecycleTestMount(t *testing.T) string {
	t.Helper()
	binary := os.Getenv("SASSABY_TEST_BINARY")
	if binary == "" {
		t.Skip("set SASSABY_TEST_BINARY for real lifecycle FUSE integration")
	}
	root := t.TempDir()
	mount := filepath.Join(root, "mount")
	source := filepath.Join(root, "source")
	for _, p := range []string{mount, source} {
		if e := os.Mkdir(p, 0700); e != nil {
			t.Fatal(e)
		}
	}
	cmd := exec.Command(binary, "mount", mount, "--source", source)
	if e := cmd.Start(); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = exec.Command("fusermount3", "-u", mount).Run(); _ = cmd.Process.Kill(); _ = cmd.Wait() })
	for i := 0; i < 100; i++ {
		var st syscall.Statfs_t
		if syscall.Statfs(mount, &st) == nil && st.Type == 0x65735546 {
			return mount
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("owned lifecycle test mount did not become ready")
	return ""
}

// Storage v2: the run no longer needs a Sassaby projection. An absent mount
// must not refuse the launch, the journal remains the authority, and no
// projection-v1 directory may appear beneath the mount.
func TestDurableRunNeedsNoSassabyProjection(t *testing.T) {
	cfg, e := modelrouter.LoadFile("../../examples/agents.json")
	if e != nil {
		t.Fatal(e)
	}
	t.Setenv(defaultTokenEnv, testToken)
	root := durableTempDir(t)
	ready := filepath.Join(root, "ready.json")
	report := writeTestReport(t, cfg)
	mount := filepath.Join(root, "absent-mount")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- serveHTTP(ctx, serveOptions{config: cfg, listen: "127.0.0.1:0", readyFile: ready,
			reportPath: report, tokenEnv: defaultTokenEnv, instructions: "../../examples/instructions/manifest.json",
			stateRoot: root, sassabyRoot: mount})
	}()
	var state map[string]any
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if data, readErr := os.ReadFile(ready); readErr == nil {
			if readErr = json.Unmarshal(data, &state); readErr != nil {
				t.Fatal(readErr)
			}
			break
		}
		select {
		case serveErr := <-done:
			t.Fatalf("run refused without a Sassaby projection: %v", serveErr)
		default:
		}
		time.Sleep(10 * time.Millisecond)
	}
	if state == nil {
		t.Fatal("no ready file")
	}
	cancel()
	select {
	case serveErr := <-done:
		if serveErr != nil {
			t.Fatal(serveErr)
		}
	case <-time.After(12 * time.Second):
		t.Fatal("shutdown timeout")
	}
	if _, e = os.Stat(mount); e == nil {
		t.Fatal("the gateway created the Sassaby mount it never needed")
	}
	lifecycle := false
	err := filepath.Walk(filepath.Join(root, "raw"), func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if info.IsDir() && info.Name() == "projection-v1" {
			t.Fatalf("projection-v1 written to a journal-only run: %s", path)
		}
		if info.IsDir() || !strings.HasSuffix(path, ".jsonl") {
			return nil
		}
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		if bytes.Contains(data, []byte(`"collection":"lifecycle"`)) {
			lifecycle = true
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !lifecycle {
		t.Fatal("no typed lifecycle row in the raw journal")
	}
}
