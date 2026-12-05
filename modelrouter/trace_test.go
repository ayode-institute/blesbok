// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fixture secrets. These are synthetic; each must be redacted wherever it
// appears, and the tests assert on the literal value never reaching the output.
const (
	fixtureOpenAIStyle = "sk-live-ABCDEFGHIJKLMNOPQRSTUVWX"
	fixtureBearer      = "Bearer abcdefghijklmnopqrstuvwxyz012345"
	fixtureAWSKey      = "AKIAIOSFODNN7EXAMPLE"
	fixtureGitHub      = "ghp_0123456789abcdefghijklmnopqrstuvwx"
)

func TestRedactPayloadRedactsCredentialShapedJSONValues(t *testing.T) {
	body := []byte(`{"model":"change-reviewer/claude-haiku-xhigh","apiKey":"` + fixtureOpenAIStyle +
		`","messages":[{"role":"user","content":"review this"}],"max_completion_tokens":32000}`)

	redacted, count, err := redactPayload(body)
	if err != nil {
		t.Fatalf("redactPayload returned an error: %v", err)
	}
	if count == 0 {
		t.Fatal("expected at least one redaction, got none")
	}
	if strings.Contains(string(redacted), fixtureOpenAIStyle) {
		t.Fatal("the apiKey value survived redaction")
	}
	if !strings.Contains(string(redacted), "change-reviewer/claude-haiku-xhigh") {
		t.Fatal("redaction damaged non-secret content")
	}
	if !strings.Contains(string(redacted), `"max_completion_tokens":32000`) {
		t.Fatal("redaction damaged a non-secret numeric field")
	}
}

func TestRedactPayloadRedactsSecretsInSSEForm(t *testing.T) {
	// A response stream is not a JSON document; the same rules must still act.
	stream := "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n" +
		"data: {\"echo\":\"" + fixtureBearer + "\"}\n\n" +
		"data: {\"note\":\"" + fixtureAWSKey + "\"}\n\n" +
		"data: [DONE]\n\n"

	redacted, count, err := redactPayload([]byte(stream))
	if err != nil {
		t.Fatalf("redactPayload returned an error: %v", err)
	}
	if count < 2 {
		t.Fatalf("expected the bearer and the AWS key to be redacted, got %d redaction(s)", count)
	}
	for _, secret := range []string{fixtureBearer, fixtureAWSKey} {
		if strings.Contains(string(redacted), secret) {
			t.Fatalf("secret %q survived redaction", secret)
		}
	}
	if !strings.Contains(string(redacted), "data: [DONE]") {
		t.Fatal("redaction damaged the stream terminator")
	}
}

func TestRedactPayloadKeepsNonSecretBytesExact(t *testing.T) {
	// Exactness is the reason capture exists: a body with no secrets must come
	// back byte-identical, not re-encoded.
	body := []byte("{\"z\":1,\"a\":2,\"content\":\"line one\\nline two\"}")
	redacted, count, err := redactPayload(body)
	if err != nil {
		t.Fatalf("redactPayload returned an error: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected no redactions, got %d", count)
	}
	if string(redacted) != string(body) {
		t.Fatalf("non-secret body was altered:\n got %q\nwant %q", redacted, body)
	}
}

func TestRedactPayloadSweepsBareGitHubToken(t *testing.T) {
	redacted, count, err := redactPayload([]byte("token is " + fixtureGitHub + " in prose"))
	if err != nil {
		t.Fatalf("redactPayload returned an error: %v", err)
	}
	if count == 0 || strings.Contains(string(redacted), fixtureGitHub) {
		t.Fatalf("bare GitHub token survived redaction (count=%d)", count)
	}
}

func TestRecordHeadersDropsAuthorizationInBothDirections(t *testing.T) {
	header := http.Header{
		"Authorization":   []string{"Bearer " + fixtureBearer},
		"X-Api-Key":       []string{fixtureOpenAIStyle},
		"Content-Type":    []string{"application/json"},
		"User-Agent":      []string{"opencode/2.0.26"},
		"Cookie":          []string{"session=abc"},
		"X-Request-Id":    []string{"req-123"},
		"Accept-Encoding": []string{"gzip"},
	}

	recorded, dropped := RecordHeaders(header)
	if dropped != 4 {
		t.Fatalf("expected 4 dropped headers (authorization, x-api-key, cookie, accept-encoding), got %d", dropped)
	}
	if _, present := recorded["authorization"]; present {
		t.Fatal("authorization was recorded")
	}
	if _, present := recorded["x-api-key"]; present {
		t.Fatal("x-api-key was recorded")
	}
	if recorded["content-type"] != "application/json" {
		t.Fatalf("content-type was not recorded, got %q", recorded["content-type"])
	}
	if recorded["x-request-id"] != "req-123" {
		t.Fatalf("x-request-id was not propagated, got %q", recorded["x-request-id"])
	}
}

func TestPayloadRecorderWritesPrivateFile(t *testing.T) {
	dir := t.TempDir()
	recorder := &PayloadRecorder{Dir: dir}

	ref := recorder.Record("req-1", "req.json", []byte(`{"apiKey":"`+fixtureOpenAIStyle+`"}`))
	if ref.File == "" {
		t.Fatal("recorder did not produce a file reference")
	}
	if ref.Bytes == 0 || len(ref.SHA256) != 64 {
		t.Fatalf("unexpected reference: %+v", ref)
	}

	path := filepath.Join(dir, ref.File)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("captured file is missing: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("captured file mode is %o, want 600", info.Mode().Perm())
	}
	stored, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("cannot read captured file: %v", err)
	}
	if strings.Contains(string(stored), fixtureOpenAIStyle) {
		t.Fatal("the secret reached disk")
	}
}

func TestPayloadRecorderFailsClosedWhenRedactionErrors(t *testing.T) {
	// The operator's decision is "always record", with exactly one exception:
	// a redactor malfunction writes a marker and never the raw bytes.
	original := redactHook
	redactHook = func([]byte) ([]byte, int, error) {
		return nil, 0, os.ErrInvalid
	}
	defer func() { redactHook = original }()

	dir := t.TempDir()
	recorder := &PayloadRecorder{Dir: dir}
	ref := recorder.Record("req-fail", "req.json", []byte(`{"apiKey":"`+fixtureOpenAIStyle+`"}`))

	if !ref.RedactFail {
		t.Fatal("reference does not mark the redaction failure")
	}
	if !strings.HasSuffix(ref.File, ".marker") {
		t.Fatalf("expected a marker file, got %q", ref.File)
	}
	stored, err := os.ReadFile(filepath.Join(dir, ref.File))
	if err != nil {
		t.Fatalf("marker file is missing: %v", err)
	}
	if strings.Contains(string(stored), fixtureOpenAIStyle) {
		t.Fatal("raw bytes were written despite the redaction failure")
	}
	var marker map[string]any
	if err := json.Unmarshal(stored, &marker); err != nil {
		t.Fatalf("marker is not valid JSON: %v", err)
	}
	if marker["redaction"] != "failed" {
		t.Fatalf("marker lacks the failure marker: %v", marker)
	}
	if marker["sha256"] == nil || marker["bytes"] == nil {
		t.Fatalf("marker lacks identity fields: %v", marker)
	}
}

func TestPayloadRecorderTruncatesOversizeBody(t *testing.T) {
	dir := t.TempDir()
	recorder := &PayloadRecorder{Dir: dir}
	ref := recorder.recordLimited(16, "req-big", "resp.sse", []byte(strings.Repeat("x", 64)))

	if !ref.Truncated {
		t.Fatal("oversize body was not marked truncated")
	}
	if ref.Bytes != 64 {
		t.Fatalf("truncation lost the true size: got %d", ref.Bytes)
	}
	if !strings.HasSuffix(ref.File, ".marker") {
		t.Fatalf("expected a marker for the oversize body, got %q", ref.File)
	}
}

func TestAppendCallRecordWritesOneJSONLine(t *testing.T) {
	dir := t.TempDir()
	recorder := &PayloadRecorder{Dir: dir}
	recorder.AppendCallRecord(CallRecord{RequestID: "req-1", Agent: "change-reviewer", Outcome: "success", ContentDelta: 0})
	recorder.AppendCallRecord(CallRecord{RequestID: "req-2", Agent: "change-reviewer", Outcome: "terminal", FinishReason: "length"})

	data, err := os.ReadFile(filepath.Join(dir, "calls.jsonl"))
	if err != nil {
		t.Fatalf("calls.jsonl missing: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 records, got %d", len(lines))
	}
	var last CallRecord
	if err := json.Unmarshal([]byte(lines[1]), &last); err != nil {
		t.Fatalf("record is not valid JSON: %v", err)
	}
	if last.RequestID != "req-2" || last.FinishReason != "length" || last.Outcome != "terminal" {
		t.Fatalf("record fields did not round-trip: %+v", last)
	}
	if last.Time == "" {
		t.Fatal("record was written without a timestamp")
	}
}

func TestRequestIDAndTimestampPropagateToRoutingEvent(t *testing.T) {
	// The join key and the timestamp are what make one line attributable: the
	// key ties it to its call record and payload files, the timestamp places it
	// on a timeline without inferring either from ordering.
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(sseStream))
	}))
	t.Cleanup(server.Close)

	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
	var events []RoutingEvent
	router := NewRouter(mustParse(t, doc), WithLogger(func(event RoutingEvent) {
		events = append(events, event)
	}))

	sink := &syncBuffer{}
	ctx := WithRequestID(context.Background(), "join-key-1234")
	if _, err := router.ExecuteStream(ctx, "orchestrator", streamBody(), nil, sink, nil); err != nil {
		t.Fatalf("ExecuteStream: %v", err)
	}
	if len(events) == 0 {
		t.Fatal("no routing event was recorded")
	}
	for _, event := range events {
		if event.RequestID != "join-key-1234" {
			t.Fatalf("RequestID = %q; want the caller-supplied join key", event.RequestID)
		}
		if event.Time.IsZero() {
			t.Fatal("event has no timestamp")
		}
	}
}

func TestNewRequestIDIsUniqueAndNonEmpty(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 64; i++ {
		id := NewRequestID()
		if id == "" {
			t.Fatal("NewRequestID returned an empty id")
		}
		if seen[id] {
			t.Fatalf("NewRequestID repeated %q", id)
		}
		seen[id] = true
	}
}
