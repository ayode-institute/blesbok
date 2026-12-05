// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/ayode-institute/blesbok/runstore"
)

const resumeTestToken = "resume-test-token-0123456789"

// resumeFixture writes one recorded inbound request under a trace root and
// returns the root and the run reference.
func resumeFixture(t *testing.T, reqID string, body []byte) (root, run string) {
	t.Helper()
	root = t.TempDir()
	run = "alpha-host/20261202/run-under-test"
	dir := filepath.Join(root, filepath.FromSlash(run))
	if err := os.MkdirAll(filepath.Join(dir, "payload", "psegments"), 0o755); err != nil {
		t.Fatalf("mkdir payload: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "journal"), 0o755); err != nil {
		t.Fatalf("mkdir journal: %v", err)
	}

	sum := sha256.Sum256(body)
	digest := hex.EncodeToString(sum[:])
	segment := "payload/psegments/saaaaaaaaaaaaa.bin"
	if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(segment)), body, 0o644); err != nil {
		t.Fatalf("write segment: %v", err)
	}

	ref := runstore.Payload{
		Version: 2,
		Files:   []string{segment},
		Ranges: []runstore.PayloadRange{
			{File: segment, Offset: 0, Bytes: len(body), SHA256: digest},
		},
		Bytes:  len(body),
		SHA256: digest,
	}
	line, err := json.Marshal(map[string]any{
		"collection": "payloads",
		"data":       map[string]any{"kind": "incoming", "req_id": reqID, "payload": ref},
	})
	if err != nil {
		t.Fatalf("marshal journal line: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "journal", "saaaaaaaaaaaaa.jsonl"), append(line, '\n'), 0o644); err != nil {
		t.Fatalf("write journal: %v", err)
	}
	return root, run
}

func resumeServer(root string) http.Handler {
	server := &Server{token: resumeTestToken, resumeRoot: root}
	return server.Handler()
}

func resumeCall(t *testing.T, handler http.Handler, method, body string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, "/v1/resume", bytes.NewBufferString(body))
	request.Header.Set("Authorization", "Bearer "+resumeTestToken)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

// A recorded request body comes back byte-for-byte, so a caller can replay it
// instead of rebuilding the context.
func TestResumeReturnsRecordedRequestBody(t *testing.T) {
	body := []byte(`{"model":"change-reviewer/claude-haiku-high","messages":[{"role":"system","content":"review"}]}`)
	root, run := resumeFixture(t, "d8f66647772996d8", body)
	handler := resumeServer(root)

	request, err := json.Marshal(map[string]string{"run": run, "req_id": "d8f66647772996d8"})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	recorder := resumeCall(t, handler, http.MethodPost, string(request))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	if got := recorder.Body.Bytes(); !bytes.Equal(got, body) {
		t.Fatalf("body mismatch: got %q want %q", got, body)
	}
	if got := recorder.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("content-type = %q, want application/json", got)
	}
}

// The recorded checksum guards a truncated or partially overwritten segment.
func TestResumeRefusesBodyThatFailsItsDigest(t *testing.T) {
	body := []byte(`{"messages":[]}`)
	root, run := resumeFixture(t, "req-corrupt", body)
	dir := filepath.Join(root, filepath.FromSlash(run))
	if err := os.WriteFile(filepath.Join(dir, "payload", "psegments", "saaaaaaaaaaaaa.bin"), []byte(`{"messages":`), 0o644); err != nil {
		t.Fatalf("corrupt segment: %v", err)
	}
	handler := resumeServer(root)

	request, err := json.Marshal(map[string]string{"run": run, "req_id": "req-corrupt"})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	recorder := resumeCall(t, handler, http.MethodPost, string(request))
	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", recorder.Code)
	}
}

// A reference is not a path: traversal never reaches the filesystem.
func TestResumeRefusesTraversalReference(t *testing.T) {
	root, _ := resumeFixture(t, "req-1", []byte(`{}`))
	handler := resumeServer(root)

	for _, run := range []string{"../etc", "a/../../b", "..", "/etc/passwd", "a/.."} {
		request, err := json.Marshal(map[string]string{"run": run, "req_id": "req-1"})
		if err != nil {
			t.Fatalf("marshal request: %v", err)
		}
		recorder := resumeCall(t, handler, http.MethodPost, string(request))
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("run %q: status = %d, want 400", run, recorder.Code)
		}
	}
}

func TestResumeUnknownRequestIsNotFound(t *testing.T) {
	root, run := resumeFixture(t, "req-1", []byte(`{}`))
	handler := resumeServer(root)

	request, err := json.Marshal(map[string]string{"run": run, "req_id": "no-such-request"})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	if recorder := resumeCall(t, handler, http.MethodPost, string(request)); recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", recorder.Code)
	}
}

func TestResumeRequiresBearerToken(t *testing.T) {
	root, run := resumeFixture(t, "req-1", []byte(`{}`))
	request, err := json.Marshal(map[string]string{"run": run, "req_id": "req-1"})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	recorder := httptest.NewRecorder()
	httpRequest := httptest.NewRequest(http.MethodPost, "/v1/resume", bytes.NewBufferString(string(request)))
	resumeServer(root).ServeHTTP(recorder, httpRequest)
	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", recorder.Code)
	}
}

func TestResumeIsPostOnly(t *testing.T) {
	root, _ := resumeFixture(t, "req-1", []byte(`{}`))
	if recorder := resumeCall(t, resumeServer(root), http.MethodGet, ""); recorder.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", recorder.Code)
	}
}

// A gateway not told where previous runs live cannot resolve one, so it must
// say so rather than answer with an empty body.
func TestResumeWithoutResumeRootIsUnavailable(t *testing.T) {
	server := &Server{token: resumeTestToken}
	request := httptest.NewRequest(http.MethodPost, "/v1/resume", bytes.NewBufferString(`{"run":"r","req_id":"x"}`))
	request.Header.Set("Authorization", "Bearer "+resumeTestToken)
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", recorder.Code)
	}
}

// The in-band terminal frame is the one place a consumer ALREADY parses when a
// stream breaks mid-answer, so the reference to resume belongs there: it names the
// recorded run and call that POST /v1/resume accepts, and costs the consumer one
// HTTP call instead of rediscovering both from the trace store (or re-running).
func TestPartialStreamFrameCarriesTheResumeReference(t *testing.T) {
	root := t.TempDir()
	runDir := filepath.Join(root, "apollo", "20261202", "010856s-2909075-change-reviewer")
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		t.Fatal(err)
	}
	server := &Server{resumeRoot: root, trace: &PayloadRecorder{Dir: runDir}}

	const reqID = "d8f66647772996d8"
	reference := server.resumeReference(reqID)
	want := "apollo/20261202/010856s-2909075-change-reviewer"
	if reference == nil || reference.Run != want || reference.ReqID != reqID {
		t.Fatalf("reference = %+v; want run %q req %q", reference, want, reqID)
	}

	frame, err := partialStreamTerminalFrame("", reference)
	if err != nil {
		t.Fatalf("build frame: %v", err)
	}
	var decoded terminalStreamErrorFrame
	payload := bytes.TrimSpace(bytes.TrimPrefix(frame, []byte("data: ")))
	if err = json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("frame is not JSON: %v (%q)", err, frame)
	}
	if decoded.Resume == nil || decoded.Resume.Run != want || decoded.Resume.ReqID != reqID {
		t.Fatalf("frame resume = %+v; want %q/%q", decoded.Resume, want, reqID)
	}
	// The error envelope existing consumers parse must not change.
	if decoded.Error.Type != FailurePartial || decoded.Error.Code != 422 {
		t.Fatalf("error envelope changed: %+v", decoded.Error)
	}
}

// A gateway that cannot resolve the reference must OMIT it: advertising one that
// 404s would turn "replay this" into a second failure for the consumer.
func TestPartialStreamFrameOmitsAnUnresolvableResumeReference(t *testing.T) {
	for name, server := range map[string]*Server{
		"no resume root": {trace: &PayloadRecorder{Dir: "/tmp/run"}},
		"no recorder":    {resumeRoot: "/tmp"},
		"run outside":    {resumeRoot: "/tmp/root", trace: &PayloadRecorder{Dir: "/tmp/other/run"}},
		"empty request":  {resumeRoot: "/tmp", trace: &PayloadRecorder{Dir: "/tmp/run"}},
	} {
		reqID := "d8f66647772996d8"
		if name == "empty request" {
			reqID = ""
		}
		if reference := server.resumeReference(reqID); reference != nil {
			t.Fatalf("%s: reference = %+v, want nil", name, reference)
		}
	}
	frame, err := partialStreamTerminalFrame("", nil)
	if err != nil {
		t.Fatalf("build frame: %v", err)
	}
	if bytes.Contains(frame, []byte(`"resume"`)) {
		t.Fatalf("frame advertised a resume reference it cannot resolve: %s", frame)
	}
}

// A replay must be pinned to the route the attempt ACTUALLY took. The body pins
// none of it: `model` is the caller-facing profile label, the provider is chosen at
// routing time, and effort is merged into the parameters at send time. So resume
// names all three beside the body.
func TestResumeNamesTheRecordedRoute(t *testing.T) {
	body := []byte(`{"model":"change-reviewer/claude-haiku-high","messages":[]}`)
	root, run := resumeFixture(t, "d8f66647772996d8", body)

	journal := filepath.Join(root, filepath.FromSlash(run), "journal", "saaaaaaaaaaaaa.jsonl")
	line, err := json.Marshal(map[string]any{
		"collection": "modelrouter",
		"data": map[string]any{
			"req_id":   "d8f66647772996d8",
			"provider": "openrouter",
			"model":    "anthropic/claude-haiku-5.5",
			"effort":   "high",
		},
	})
	if err != nil {
		t.Fatalf("marshal attempt record: %v", err)
	}
	file, err := os.OpenFile(journal, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	if _, err = file.Write(append(line, '\n')); err != nil {
		t.Fatalf("append attempt record: %v", err)
	}
	if err = file.Close(); err != nil {
		t.Fatalf("close journal: %v", err)
	}

	request, err := json.Marshal(map[string]string{"run": run, "req_id": "d8f66647772996d8"})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	recorder := resumeCall(t, resumeServer(root), http.MethodPost, string(request))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d; body = %s", recorder.Code, recorder.Body.String())
	}
	for header, want := range map[string]string{
		"X-Modelrouter-Recorded-Provider": "openrouter",
		"X-Modelrouter-Recorded-Model":    "anthropic/claude-haiku-5.5",
		"X-Modelrouter-Recorded-Effort":   "high",
	} {
		if got := recorder.Header().Get(header); got != want {
			t.Fatalf("%s = %q; want %q", header, got, want)
		}
	}
}

// No attempt record means no pin — never a pin inferred from today's roster, which
// would compare the replay against the wrong route and silently pass.
func TestResumeOmitsTheRouteWhenNoAttemptWasRecorded(t *testing.T) {
	root, run := resumeFixture(t, "d8f66647772996d8", []byte(`{"model":"m","messages":[]}`))
	request, err := json.Marshal(map[string]string{"run": run, "req_id": "d8f66647772996d8"})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	recorder := resumeCall(t, resumeServer(root), http.MethodPost, string(request))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d; body = %s", recorder.Code, recorder.Body.String())
	}
	if got := recorder.Header().Get("X-Modelrouter-Recorded-Provider"); got != "" {
		t.Fatalf("provider header = %q; want none", got)
	}
}
