// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestTerminalCategoriesLogTerminalNotFallback is the earlier gate: a malformed
// (or refusal) attempt aborts the call deliberately and never falls back, so its
// routing line must say `terminal`, never `fallback`. The old line recorded a
// fallback that never happened, which inflated every recovery count derived from
// the log.
func TestTerminalCategoriesLogTerminalNotFallback(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	var secondCalls atomic.Int32
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"message":"bad request"}}`))
	}))
	t.Cleanup(bad.Close)
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secondCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"x","choices":[{"message":{"content":"ok"}}]}`))
	}))
	t.Cleanup(second.Close)

	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", bad.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", second.URL, 1)

	var events []RoutingEvent
	router := NewRouter(mustParse(t, doc), WithLogger(func(event RoutingEvent) {
		events = append(events, event)
	}))

	body := map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":"x"}]`)}
	_, err := router.Execute(context.Background(), "orchestrator", body)
	if err == nil {
		t.Fatal("a 400 must abort the call, not succeed")
	}
	if secondCalls.Load() != 0 {
		t.Fatalf("second provider calls = %d; a malformed request must not fall back", secondCalls.Load())
	}
	if len(events) != 1 {
		t.Fatalf("routing events = %d; want exactly 1 (the terminal attempt): %#v", len(events), events)
	}
	got := events[0]
	if got.Outcome != "terminal" {
		t.Fatalf("outcome = %q; want %q - a terminal abort must not be logged as a fallback", got.Outcome, "terminal")
	}
	if got.Failure != FailureMalformed {
		t.Fatalf("failure = %q; want %q", got.Failure, FailureMalformed)
	}
}

// TestNonStreamingSuccessWritesCallRecord is the earlier gate: a non-streaming 200
// must leave a calls.jsonl row and its payloads, so it is distinguishable from
// "no call happened".
func TestNonStreamingSuccessWritesCallRecord(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	servedBody := `{"id":"chatcmpl-1","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}]}`
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(servedBody))
	}))
	t.Cleanup(upstream.Close)

	dir := t.TempDir()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", upstream.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", upstream.URL, 1)
	router := NewRouter(mustParse(t, doc))
	server, err := NewServer(mustParse(t, doc), router, "test-token-0123456789abcdef")
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	server.SetTrace(&PayloadRecorder{Dir: dir})
	gateway := httptest.NewServer(server.Handler())
	t.Cleanup(gateway.Close)

	// stream deliberately ABSENT: this is the non-streaming path.
	body, _ := json.Marshal(map[string]any{
		"model":    "orchestrator/deepseek-flash-max",
		"messages": []map[string]any{{"role": "user", "content": "hi"}},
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
		t.Fatalf("status = %d; want 200", response.StatusCode)
	}
	if ct := response.Header.Get("Content-Type"); strings.Contains(ct, "text/event-stream") {
		t.Fatalf("content-type = %q; this test must exercise the NON-streaming path", ct)
	}

	callsPath := filepath.Join(dir, "calls.jsonl")
	// The handler now FLUSHES before recording (review finding: record I/O must
	// not sit between the body write and the client), so the client can observe
	// the response before the record lands. Poll briefly rather than racing it.
	// Poll until a COMPLETE, parseable record exists. Breaking on the first
	// successful open risks reading a file that exists but is empty or partially
	// written, which would pass or fail for the wrong reason (review finding).
	var raw []byte
	var readErr error
	for attempt := 0; attempt < 200; attempt++ {
		raw, readErr = os.ReadFile(callsPath)
		if readErr == nil && len(bytes.TrimSpace(raw)) > 0 {
			var probe CallRecord
			if json.Unmarshal(bytes.TrimSpace(raw), &probe) == nil && probe.RequestID != "" {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if readErr != nil {
		entries, _ := os.ReadDir(dir)
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("non-streaming success wrote no call record: %v (dir contains %v)", readErr, names)
	}
	lines := bytes.Split(bytes.TrimSpace(raw), []byte("\n"))
	if len(lines) != 1 {
		t.Fatalf("call records = %d; want exactly 1", len(lines))
	}
	var record CallRecord
	if err := json.Unmarshal(lines[0], &record); err != nil {
		t.Fatalf("call record is not valid JSON: %v", err)
	}
	if record.Outcome != "success" || record.Status != http.StatusOK {
		t.Fatalf("record outcome=%q status=%d; want success/200", record.Outcome, record.Status)
	}
	if record.RequestRef == nil || record.ResponseRef == nil {
		t.Fatalf("record is missing payload refs: request=%v response=%v", record.RequestRef, record.ResponseRef)
	}
	// Wire framing: the early flush must NOT have forced chunked encoding. This is
	// the regression the last round fixed and shipped untested (review finding).
	if cl := response.Header.Get("Content-Length"); cl != strconv.Itoa(len(servedBody)) {
		t.Fatalf("Content-Length = %q; want %d - the flush must not drop the declared length", cl, len(servedBody))
	}
	if te := response.TransferEncoding; len(te) > 0 && te[0] == "chunked" {
		t.Fatalf("Transfer-Encoding = %v; the non-streaming success must not be chunked", te)
	}
	if record.Outcome != "success" {
		t.Fatalf("recorded outcome = %q; want success for a delivered, flushed response", record.Outcome)
	}
	if record.TimeToFirst != "" {
		t.Fatalf("TimeToFirst = %q; a non-streaming call must not restate total duration as time-to-first", record.TimeToFirst)
	}
	if record.BytesWritten != len(servedBody) {
		t.Fatalf("BytesWritten = %d; want the bytes actually accepted by the writer", record.BytesWritten)
	}
	// The captured RESPONSE payload must hold the body that was actually served -
	// asserting only the file count would pass on an empty or wrong capture.
	entries, err := os.ReadDir(filepath.Join(dir, "payload"))
	if err != nil || len(entries) < 2 {
		t.Fatalf("payload files = %d (err=%v); want the request AND the response", len(entries), err)
	}
	respFound := false
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), record.RequestID) || !strings.Contains(e.Name(), "resp") {
			continue
		}
		body, readErr := os.ReadFile(filepath.Join(dir, "payload", e.Name()))
		if readErr != nil {
			t.Fatalf("read captured response payload: %v", readErr)
		}
		// Exact comparison, not a substring: "contains hello" would pass on a
		// captured payload that is the wrong response entirely (review finding).
		if string(body) != servedBody {
			t.Fatalf("captured response payload != served body\n got: %q\nwant: %q", string(body), servedBody)
		}
		respFound = true
	}
	if !respFound {
		t.Fatalf("no response payload file for req_id %q in %v", record.RequestID, entries)
	}
}

// TestExecuteStreamTerminalLogsTerminalNotFallback closes the gap left by the
// first test here, which covered only the non-streaming Execute path. The
// streaming path had the same defect: it logged fallback before deciding the
// category was terminal.
func TestExecuteStreamTerminalLogsTerminalNotFallback(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	var secondCalls atomic.Int32
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"message":"bad request"}}`))
	}))
	t.Cleanup(bad.Close)
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secondCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	t.Cleanup(second.Close)

	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", bad.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", second.URL, 1)

	var events []RoutingEvent
	router := NewRouter(mustParse(t, doc), WithLogger(func(event RoutingEvent) {
		events = append(events, event)
	}))

	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err == nil {
		t.Fatal("a 400 must abort the stream, not succeed")
	}
	if secondCalls.Load() != 0 {
		t.Fatalf("second provider calls = %d; a malformed request must not fall back", secondCalls.Load())
	}
	if len(events) == 0 {
		t.Fatal("no routing event recorded")
	}
	if got := events[0].Outcome; got != "terminal" {
		t.Fatalf("streaming outcome = %q; want %q - the streaming path logged a fallback that never happened", got, "terminal")
	}
}

// TestStatusPermitsContentLengthPinsTheRule covers the new branch the review said was
// untested, and pins the rule: no status that sends no body may declare a length
// filled from one - 1xx, 204 and 304.
func TestStatusPermitsContentLengthPinsTheRule(t *testing.T) {
	cases := []struct {
		status int
		want   bool
	}{
		{100, false}, {101, false}, {199, false},
		{200, true}, {201, true},
		{204, false},
		{304, false}, // excluded: this handler would fill the length from a body a 304 never sends
		{400, true}, {500, true},
	}
	for _, c := range cases {
		if got := statusPermitsContentLength(c.status); got != c.want {
			t.Errorf("statusPermitsContentLength(%d) = %v; want %v", c.status, got, c.want)
		}
	}
}

// TestNonStreamingOutcomeNamesBothFailureModes covers the branch that
// distinguishes a failed write from a failed flush.
func TestNonStreamingOutcomeNamesBothFailureModes(t *testing.T) {
	if got := nonStreamingOutcome(nil, nil); got != "success" {
		t.Errorf("clean response = %q; want success", got)
	}
	if got := nonStreamingOutcome(errors.New("short write"), nil); got != "response-write-failed" {
		t.Errorf("write error = %q; want response-write-failed", got)
	}
	if got := nonStreamingOutcome(nil, errors.New("flush broke")); got != "response-flush-failed" {
		t.Errorf("flush error = %q; want response-flush-failed", got)
	}
	// a write failure must win: it is the more specific defect
	if got := nonStreamingOutcome(errors.New("w"), errors.New("f")); got != "response-write-failed" {
		t.Errorf("both failed = %q; want response-write-failed", got)
	}
}
