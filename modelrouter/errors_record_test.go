// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBuildErrorRecordNamesEveryProviderTried(t *testing.T) {
	// A two-provider exhaustion is ONE health row naming both providers, not
	// two unexplained rows.
	exhausted := &ExhaustedError{
		Agent:           "change-reviewer",
		EmptyCompletion: true,
		Attempted: []AttemptError{
			{Provider: "vercel", Category: FailureEmptyCompletion},
			{Provider: "openrouter", Category: FailureEmptyCompletion},
		},
	}
	record := BuildErrorRecord(exhausted, "join-key", http.StatusUnprocessableEntity, 8400*time.Millisecond, &StreamStats{ContentDeltas: 0, Terminal: "done", FinishReason: "length"})

	if record.RequestID != "join-key" {
		t.Fatalf("req_id = %q; want the join key", record.RequestID)
	}
	if record.Status != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d; want 422", record.Status)
	}
	if record.Attempts != 2 || len(record.Providers) != 2 {
		t.Fatalf("attempts=%d providers=%v; want both providers named", record.Attempts, record.Providers)
	}
	if record.Category != FailureEmptyCompletion {
		t.Fatalf("category = %q; want %q", record.Category, FailureEmptyCompletion)
	}
	if record.Terminal != "done" || record.FinishReason != "length" || record.ContentDelta != 0 {
		t.Fatalf("stream facts lost: %+v", record)
	}
	if record.Agent != "change-reviewer" {
		t.Fatalf("agent = %q", record.Agent)
	}
}

func TestAppendErrorRecordWritesOnePrivateJSONLine(t *testing.T) {
	dir := t.TempDir()
	recorder := &PayloadRecorder{Dir: dir}
	recorder.AppendErrorRecord(ErrorRecord{RequestID: "a", Category: FailureEmptyCompletion, Status: 422})
	recorder.AppendErrorRecord(ErrorRecord{RequestID: "b", Category: "partial_stream", Status: 502})

	path := filepath.Join(dir, "errors.jsonl")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("errors.jsonl missing: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %o; want 600", info.Mode().Perm())
	}
	data, _ := os.ReadFile(path)
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d records; want 2", len(lines))
	}
	var last ErrorRecord
	if err := json.Unmarshal([]byte(lines[1]), &last); err != nil {
		t.Fatalf("record is not valid JSON: %v", err)
	}
	if last.RequestID != "b" || last.Category != "partial_stream" {
		t.Fatalf("fields did not round-trip: %+v", last)
	}
	if last.Time == "" {
		t.Fatal("record has no timestamp")
	}
	if last.Providers == nil {
		t.Fatal("providers must serialise as an empty array, not null")
	}
}

// TestSuccessfulFallbackWritesNoErrorRecord is the exclusion the operator
// specified: a provider failure that the router RECOVERED from is provider
// health, not a caller-visible error, and must not appear in errors.jsonl.
func TestSuccessfulFallbackWritesNoErrorRecord(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	emptyFirst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(framingOnlyStream))
	}))
	t.Cleanup(emptyFirst.Close)
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(sseStream))
	}))
	t.Cleanup(healthy.Close)

	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", emptyFirst.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", healthy.URL, 1)
	router := NewRouter(mustParse(t, doc))

	dir := t.TempDir()
	server, err := NewServer(mustParse(t, doc), router, "test-token-0123456789abcdef")
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	server.SetTrace(&PayloadRecorder{Dir: dir})
	if server.trace == nil || server.trace.Dir != dir {
		t.Fatalf("trace recorder not attached: %+v", server.trace)
	}
	gateway := httptest.NewServer(server.Handler())
	t.Cleanup(gateway.Close)

	body, _ := json.Marshal(map[string]any{
		"model":  "orchestrator/deepseek-flash-max",
		"stream": true,
		"messages": []map[string]any{
			{"role": "user", "content": "hi"},
		},
	})
	request, _ := http.NewRequest(http.MethodPost, gateway.URL+"/v1/chat/completions", bytes.NewReader(body))
	request.Header.Set("Authorization", "Bearer test-token-0123456789abcdef")
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want a recovered 200", response.StatusCode)
	}
	if ct := response.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("content-type = %q; the streaming path was not taken", ct)
	}
	// Do returns at the response headers; drain the stream so the handler has
	// finished writing its records before they are asserted.
	if _, err := io.Copy(io.Discard, response.Body); err != nil {
		t.Fatalf("drain: %v", err)
	}

	if _, err := os.Stat(filepath.Join(dir, "errors.jsonl")); !os.IsNotExist(err) {
		t.Fatalf("a recovered fallback wrote an error record (stat err = %v)", err)
	}

	// The success path must still record the call and both payloads.
	callData, err := os.ReadFile(filepath.Join(dir, "calls.jsonl"))
	if err != nil {
		entries, _ := os.ReadDir(dir)
		names := []string{}
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("calls.jsonl missing on the success path: %v; dir has %v", err, names)
	}
	var call CallRecord
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(callData))), &call); err != nil {
		t.Fatalf("call record is not valid JSON: %v", err)
	}
	if call.RequestID == "" || call.Outcome != "success" || call.Status != http.StatusOK {
		t.Fatalf("call record incomplete: %+v", call)
	}
	if call.RequestRef == nil || call.ResponseRef == nil {
		t.Fatalf("call record lacks payload references: %+v", call)
	}
	if call.Terminal == "" {
		t.Fatalf("call record lacks the stream terminal state: %+v", call)
	}
	// Authorization must never reach the record, in either direction.
	if _, present := call.Headers["authorization"]; present {
		t.Fatal("the bearer token was recorded in the call record headers")
	}
	if call.HeadersDrop == 0 {
		t.Fatal("the dropped-header count was not recorded")
	}
	for _, ref := range []*PayloadRef{call.RequestRef, call.ResponseRef} {
		if _, err := os.Stat(filepath.Join(dir, ref.File)); err != nil {
			t.Fatalf("payload %q not written: %v", ref.File, err)
		}
	}
}
