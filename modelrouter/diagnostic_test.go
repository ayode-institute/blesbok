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
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// ----------------------------------------------------------------------------
// the machine-readable per-attempt record must not be poorer than the
// human gateway.log line, and the original read error must survive the stream
// reader boundary with its TYPE intact.
// ----------------------------------------------------------------------------

// diagnosticReadBody fails every Read with the seeded error, which reproduces a
// transport failure deterministically: a real reset or read timeout cannot be
// timed reliably from a test.
type diagnosticReadBody struct{ err error }

func (b *diagnosticReadBody) Read([]byte) (int, error) { return 0, b.err }
func (b *diagnosticReadBody) Close() error             { return nil }

// diagnosticReadTransport answers a 200 whose BODY fails on read, keyed by
// upstream host.
type diagnosticReadTransport struct {
	mu   sync.Mutex
	errs map[string]error
}

func (t *diagnosticReadTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	t.mu.Lock()
	readErr, present := t.errs[request.URL.Host]
	t.mu.Unlock()
	if !present {
		return nil, errors.New("unexpected upstream host " + request.URL.Host)
	}
	return &http.Response{
		Status: "200 OK", StatusCode: http.StatusOK,
		Header:        http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:          &diagnosticReadBody{err: readErr},
		ContentLength: -1,
		Request:       request,
	}, nil
}

// diagnosticReadTimeout is the shape net/http produces when a read deadline
// expires: `read tcp <local>-><remote>: i/o timeout`.
func diagnosticReadTimeout() error {
	return &net.OpError{
		Op: "read", Net: "tcp",
		Source: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 51000},
		Addr:   &net.TCPAddr{IP: net.IPv4(203, 0, 113, 7), Port: 443},
		Err:    os.ErrDeadlineExceeded,
	}
}

// diagnosticConnectionReset is the shape net/http produces when the peer sends
// an RST.
func diagnosticConnectionReset() error {
	return &net.OpError{
		Op: "read", Net: "tcp",
		Source: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 51001},
		Addr:   &net.TCPAddr{IP: net.IPv4(203, 0, 113, 9), Port: 443},
		Err:    syscall.ECONNRESET,
	}
}

// attemptTrace builds a recorder and returns it with its directory.
func attemptTrace(t *testing.T) (*PayloadRecorder, string) {
	t.Helper()
	dir := t.TempDir()
	return &PayloadRecorder{Dir: dir}, dir
}

// readAttemptRecords decodes every attempts.jsonl row in dir.
func readAttemptRecords(t *testing.T, dir string) []AttemptRecord {
	t.Helper()
	path := filepath.Join(dir, "attempts.jsonl")
	data, err := os.ReadFile(path)
	if err != nil {
		entries, _ := os.ReadDir(dir)
		names := []string{}
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("attempts.jsonl missing: %v; dir has %v", err, names)
	}
	rows := strings.Split(strings.TrimSpace(string(data)), "\n")
	records := make([]AttemptRecord, 0, len(rows))
	for _, row := range rows {
		if strings.TrimSpace(row) == "" {
			continue
		}
		var record AttemptRecord
		if err := json.Unmarshal([]byte(row), &record); err != nil {
			t.Fatalf("attempt record is not valid JSON: %v\n%s", err, row)
		}
		records = append(records, record)
	}
	return records
}

// TestAttemptRecordSurfacesSeededReadErrorType is the central acceptance
// gate for the first erasure: an i/o timeout and a connection reset must be
// DISTINGUISHABLE in the machine-readable artifact, not collapsed into the
// generic "upstream stream read failed" string and then dropped entirely.
func TestAttemptRecordSurfacesSeededReadErrorType(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	transport := &diagnosticReadTransport{errs: map[string]error{
		"ai-gateway.vercel.sh": diagnosticReadTimeout(),
		"openrouter.ai":        diagnosticConnectionReset(),
	}}
	recorder, dir := attemptTrace(t)
	router := NewRouter(
		mustParse(t, testConfigJSON),
		WithHTTPClient(&http.Client{Transport: transport}),
		WithAttemptRecorder(recorder.AppendAttemptRecord),
	)
	ctx := WithRequestID(context.Background(), "join-key-7722")
	_, err := router.ExecuteStream(ctx, "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err == nil {
		t.Fatal("both providers failed; the call must be refused")
	}

	records := readAttemptRecords(t, dir)
	if len(records) != 2 {
		t.Fatalf("attempt records = %d; want one per attempt", len(records))
	}
	first, second := records[0], records[1]

	// The reader's own typed error must still be reachable through the wrapped
	// chain, so a later consumer never has to parse a string.
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 2 {
		t.Fatalf("error = %v; want a two-attempt exhaustion", err)
	}
	if first.Error == nil || second.Error == nil {
		t.Fatalf("records carry no structured error: %+v / %+v", first, second)
	}
	if first.Error.Kind != StreamFailureNoContentFromProvider || second.Error.Kind != StreamFailureNoContentFromProvider {
		// A 200 whose body fails on read is a response-established pre-content
		// failure, which review 3171 H1 names
		// no_content_from_provider; the diagnostic TYPE still carries the
		// transport finding, which is what this test pins.
		t.Fatalf("kinds = %q/%q; want %q", first.Error.Kind, second.Error.Kind, StreamFailureNoContentFromProvider)
	}
	if first.Error.Type != "net_timeout" {
		t.Fatalf("first error type = %q; want the socket-read-timeout classification %q", first.Error.Type, "net_timeout")
	}
	if second.Error.Type != "connection_reset" {
		t.Fatalf("second error type = %q; want %q", second.Error.Type, "connection_reset")
	}
	if first.Error.Type == second.Error.Type {
		t.Fatal("an i/o timeout and a connection reset are indistinguishable in the artifact")
	}
	if first.Error.Message == second.Error.Message || first.Error.Message == "" {
		t.Fatalf("messages = %q/%q; want distinguishable, non-empty detail", first.Error.Message, second.Error.Message)
	}
	if !first.Error.Timeout {
		t.Fatalf("the timeout attempt is not marked as a timeout: %+v", first.Error)
	}
	if second.Error.Timeout {
		t.Fatalf("a connection reset was marked as a timeout: %+v", second.Error)
	}
	// Both attempts were tried in configured order: recording must not have
	// changed the fallback behaviour.
	if first.Provider != "vercel" || second.Provider != "openrouter" {
		t.Fatalf("providers = %q/%q; want the configured fallback order", first.Provider, second.Provider)
	}
	// The reader's structured error also keeps the underlying error reachable.
	// errors.Is must seeing the syscall, and errors.As must see the net.OpError
	// the transport actually produced: the type is what makes the record's
	// classification trustworthy rather than string-parsed.
	wrapped := &StreamReadError{Kind: StreamFailureRead, Cause: diagnosticConnectionReset()}
	if !errors.Is(wrapped, syscall.ECONNRESET) {
		t.Fatal("the underlying read error is not reachable through errors.Is")
	}
	var opError *net.OpError
	if !errors.As(wrapped, &opError) {
		t.Fatalf("typed read error lost through the reader boundary: %v", wrapped.Cause)
	}
	if ClassifyReadError(wrapped.Cause) != "connection_reset" {
		t.Fatalf("classification = %q; want connection_reset", ClassifyReadError(wrapped.Cause))
	}
}

// TestAttemptRecordCarriesIdleWatchdogAndHeartbeats covers the second and third
// acceptance gates: the watchdog is a LOCAL failure and must be recorded as
// such, and heartbeats received while the model reasons must be measured rather
// than defaulted.
func TestAttemptRecordCarriesIdleWatchdogAndHeartbeats(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "")

	// A provider that keeps heartbeating and never produces content: the
	// watchdog must fire, and the record must say so with the measured count.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		for index := 0; index < 3; index++ {
			_, _ = io.WriteString(w, ": keep-alive\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			time.Sleep(20 * time.Millisecond)
		}
		<-request.Context().Done()
	}))
	t.Cleanup(upstream.Close)

	timeouts := DefaultTimeouts()
	timeouts.IdleChunk = 150 * time.Millisecond
	timeouts.HeartbeatCeiling = 3 * time.Second
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", upstream.URL, 1)
	recorder, dir := attemptTrace(t)
	router := NewRouter(mustParse(t, doc), WithTimeouts(timeouts), WithAttemptRecorder(recorder.AppendAttemptRecord))

	_, err := router.ExecuteStream(WithRequestID(context.Background(), "idle-key"), "implementer", map[string]json.RawMessage{
		"messages": json.RawMessage(`[{"role":"user","content":"hi"}]`),
		"stream":   json.RawMessage(`true`),
	}, nil, &syncBuffer{}, nil)
	if err == nil {
		t.Fatal("a heartbeat-only stream was accepted")
	}

	records := readAttemptRecords(t, dir)
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want 1", len(records))
	}
	record := records[0]
	if !record.IdleWatchdog {
		t.Fatalf("idle_watchdog_fired = false; want true: %+v", record.Error)
	}
	if record.Error == nil || record.Error.Kind != StreamFailureIdleWatchdog {
		t.Fatalf("error = %+v; want kind %q", record.Error, StreamFailureIdleWatchdog)
	}
	if record.Heartbeats == 0 {
		t.Fatal("heartbeats received were not measured")
	}
	if record.BytesReceived == 0 {
		t.Fatal("bytes received were not measured")
	}
	if record.Terminal != "none" {
		t.Fatalf("terminal = %q; want %q for a stream that never terminated", record.Terminal, "none")
	}
	if record.ContentDeltas != 0 {
		t.Fatalf("content_deltas = %d; want the measured 0", record.ContentDeltas)
	}
}

// TestAttemptRecordParityWithHumanLogLine is the acceptance test the issue asks
// for by name: the JSONL row and the human log line must carry the SAME fields
// for the same attempt, and the record must not be poorer than the line.
func TestAttemptRecordParityWithHumanLogLine(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	// Attempt 1 heartbeats then dies without [DONE]; attempt 2 answers cleanly.
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, ": keep-alive\n\n: keep-alive\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		// Return without [DONE]: the transport ends, the stream did not.
	}))
	t.Cleanup(broken.Close)
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(sseStream))
	}))
	t.Cleanup(healthy.Close)

	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", broken.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", healthy.URL, 1)

	var humanLines []string
	recorder, dir := attemptTrace(t)
	router := NewRouter(mustParse(t, doc),
		WithLogger(func(event RoutingEvent) { humanLines = append(humanLines, event.LogLine()) }),
		WithAttemptRecorder(recorder.AppendAttemptRecord),
		WithBuildIdentity(BuildIdentity{
			Gateway: "modelrouter", BuildDate: "2026-11-05T00:00:00Z", BuildRevision: "deadbeef1234", PID: 4242,
		}),
	)
	_, err := router.ExecuteStream(WithRequestID(context.Background(), "parity-key"), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err != nil {
		t.Fatalf("stream: %v", err)
	}

	records := readAttemptRecords(t, dir)
	if len(records) != len(humanLines) {
		t.Fatalf("human lines = %d, machine records = %d; want one of each per attempt", len(humanLines), len(records))
	}
	for index, record := range records {
		assertHumanLineMirrored(t, humanLines[index], record)
	}

	// The structured record must carry what the human line can only imply, and
	// the gateway's own contract and build identity.
	failing := records[0]
	if failing.Error == nil || failing.Error.Kind != StreamFailureMissingDone {
		t.Fatalf("first attempt error = %+v; want kind %q", failing.Error, StreamFailureMissingDone)
	}
	if failing.Heartbeats != 2 {
		t.Fatalf("heartbeats = %d; want the 2 the upstream sent", failing.Heartbeats)
	}
	if failing.Terminal != "truncated" {
		t.Fatalf("terminal = %q; want %q", failing.Terminal, "truncated")
	}
	if failing.StartedAt == "" || failing.EndedAt == "" {
		t.Fatalf("attempt has no start/end: %+v", failing)
	}
	if failing.UpstreamStatus != http.StatusOK || !failing.ResponseHeaders {
		t.Fatalf("http status/headers = %d/%v; want 200/true", failing.UpstreamStatus, failing.ResponseHeaders)
	}
	if failing.ParentContext.State == "" || failing.AttemptContext.State == "" {
		t.Fatalf("context states missing: %+v / %+v", failing.ParentContext, failing.AttemptContext)
	}
	if failing.Deadlines.TotalCallDeadline != DefaultTimeouts().TotalCallDeadline.String() {
		t.Fatalf("deadlines = %+v; want the gateway's effective contract", failing.Deadlines)
	}
	if failing.Build.BuildRevision != "deadbeef1234" || failing.Build.Gateway != "modelrouter" || failing.Build.PID != 4242 {
		t.Fatalf("build identity = %+v; want the configured identity", failing.Build)
	}
	if failing.Model == "" || failing.StartedAt == "" || failing.Duration == "" {
		t.Fatalf("record is missing identity/timing fields: %+v", failing)
	}
}

// assertHumanLineMirrored asserts every field the human line carries is present
// in the machine record with the SAME value. A field the record cannot mirror
// fails loudly instead of being quietly dropped — that is the whole defect
func assertHumanLineMirrored(t *testing.T, line string, record AttemptRecord) {
	t.Helper()
	if !strings.HasPrefix(line, "modelrouter: ") {
		t.Fatalf("human line has an unexpected prefix: %q", line)
	}
	human := map[string]string{}
	for _, field := range strings.Fields(strings.TrimPrefix(line, "modelrouter: ")) {
		key, value, present := strings.Cut(field, "=")
		if !present {
			t.Fatalf("human line field %q is not key=value: %q", field, line)
		}
		human[key] = value
	}
	mirrored := map[string]string{
		"ts":             record.Time,
		"req_id":         record.RequestID,
		"agent":          record.Agent,
		"provider":       record.Provider,
		"profile":        record.Profile,
		"route":          record.Route,
		"attempt":        strconv.Itoa(record.Attempt),
		"duration":       record.Duration,
		"failure":        record.Failure,
		"outcome":        record.Outcome,
		"heartbeats":     strconv.Itoa(record.Heartbeats),
		"content_deltas": strconv.Itoa(record.ContentDeltas),
		"terminal":       record.Terminal,
		"finish_reason":  record.FinishReason,
		// The hold-back accounting is rendered on the human line
		// only when it exists, exactly as the record omits it when absent.
		"pre_content_limit_bytes":    strconv.FormatInt(record.PreContentLimitBytes, 10),
		"pre_content_buffered_bytes": strconv.FormatInt(record.PreContentBufferedBytes, 10),
		// The commitment facts: the human line renders them whenever
		// a stream existed, and the record carries the same values.
		"headers_committed":    strconv.FormatBool(record.HeadersCommitted),
		"content_committed":    strconv.FormatBool(record.ContentCommitted),
		"transport_heartbeats": strconv.Itoa(record.TransportHeartbeats),
		"buffering":            record.BufferingDuration,
		// Provider-measured token counts are rendered only when a usage frame
		// supplied them, and the record carries the same numbers.
		"prompt_tokens":             strconv.Itoa(record.PromptTokensReported),
		"prompt_tokens_cached":      strconv.Itoa(record.PromptTokensCachedReported),
		"prompt_tokens_cache_write": strconv.Itoa(record.PromptTokensCacheWriteReported),
		"completion_tokens":         strconv.Itoa(record.CompletionTokensReported),
		"reasoning_tokens":          strconv.Itoa(record.ReasoningTokensReported),
	}
	for key, value := range human {
		want, present := mirrored[key]
		if !present {
			t.Fatalf("human log field %q has no mirror in the machine record (record = %+v)", key, record)
		}
		if want != value {
			t.Fatalf("field %q disagrees: human log = %q, machine record = %q", key, value, want)
		}
	}
	// The record must be RICHER, not merely equal: these keys exist only in the
	// structured artifact.
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("record does not serialise: %v", err)
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &keys); err != nil {
		t.Fatalf("record is not a JSON object: %v", err)
	}
	for _, required := range []string{
		"started_at", "ended_at", "model", "parent_context", "attempt_context",
		"bytes_received", "bytes_written", "http_status", "response_headers",
		"skipped_providers", "deadlines", "build",
	} {
		if _, present := keys[required]; !present {
			t.Fatalf("machine record lacks %q; the structured artifact is poorer than the human line: %s", required, encoded)
		}
	}
}

// TestAttemptRecordRecordsSkippedProviderReasons covers the acceptance gate that
// a provider which was NOT attempted records WHY, distinguishing a cooldown from
// an eligibility filter.
//
// Under the oldest-block rule a call whose choices are ALL cooling no longer
// refuses — it lifts a block and attempts it (see
// TestOrderProbesOldestTransientBlockOnce). So each reason is observed on a
// call that skips one choice and still attempts the other.
func TestAttemptRecordRecordsSkippedProviderReasons(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(sseStream))
	}))
	t.Cleanup(upstream.Close)

	// runCall performs one call and returns the recorded skip reasons keyed by
	// provider, plus the provider the record says was actually attempted.
	runCall := func(t *testing.T, prepare func(*Router)) (map[string]string, string) {
		t.Helper()
		doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", upstream.URL, 1)
		doc = strings.Replace(doc, "https://openrouter.ai/api/v1", upstream.URL, 1)
		recorder, dir := attemptTrace(t)
		router := NewRouter(mustParse(t, doc), WithAttemptRecorder(recorder.AppendAttemptRecord))
		prepare(router)
		if _, err := router.ExecuteStream(WithRequestID(context.Background(), "skip-key"), "orchestrator", streamBody(), nil, &syncBuffer{}, nil); err != nil {
			t.Fatalf("stream: %v", err)
		}
		records := readAttemptRecords(t, dir)
		if len(records) == 0 {
			t.Fatal("a call that skipped a provider produced no record")
		}
		skipped := map[string]string{}
		for _, entry := range records[0].Skipped {
			skipped[entry.Provider] = entry.Reason
		}
		return skipped, records[0].Provider
	}

	t.Run("cooldown reason", func(t *testing.T) {
		t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
		t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
		skipped, attempted := runCall(t, func(router *Router) {
			// Cool one choice through the router's own consequence path: the
			// recorded skip must explain itself, and the other choice runs.
			router.setCooldown("vercel", "", 30*time.Second, FailureServer)
		})
		if reason, present := skipped["vercel"]; !present || !strings.Contains(reason, "cooling down") {
			t.Fatalf("vercel skip = %q; want a cooldown reason", reason)
		}
		if attempted != "openrouter" {
			t.Fatalf("attempted = %q; want the non-cooling choice", attempted)
		}
	})

	// The zero-attempt guarantee must survive independently of the
	// probe: a call with NOTHING eligible still writes one record, with attempt
	// 0 and every skip reason present, so an empty artifact never hides why.
	t.Run("zero-attempt refusal is recorded", func(t *testing.T) {
		t.Setenv("AI_GATEWAY_API_KEY", "")
		t.Setenv("OPENROUTER_API_KEY", "")
		doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", upstream.URL, 1)
		doc = strings.Replace(doc, "https://openrouter.ai/api/v1", upstream.URL, 1)
		recorder, dir := attemptTrace(t)
		router := NewRouter(mustParse(t, doc), WithAttemptRecorder(recorder.AppendAttemptRecord))
		if _, err := router.ExecuteStream(WithRequestID(context.Background(), "zero-attempt"), "orchestrator", streamBody(), nil, &syncBuffer{}, nil); err == nil {
			t.Fatal("a call with no eligible provider must be refused")
		}
		records := readAttemptRecords(t, dir)
		if len(records) != 1 {
			t.Fatalf("attempt records = %d; want exactly one for a zero-attempt refusal", len(records))
		}
		if records[0].Attempt != 0 {
			t.Fatalf("recorded attempt = %d; want 0", records[0].Attempt)
		}
		reasons := map[string]string{}
		for _, entry := range records[0].Skipped {
			reasons[entry.Provider] = entry.Reason
		}
		for _, provider := range []string{"vercel", "openrouter"} {
			if !strings.Contains(reasons[provider], "credential") {
				t.Fatalf("%s skip = %q; want a credential reason in the zero-attempt record", provider, reasons[provider])
			}
		}
	})

	t.Run("eligibility reason", func(t *testing.T) {
		t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
		// An absent credential is an ELIGIBILITY skip, not a cooldown.
		t.Setenv("OPENROUTER_API_KEY", "")
		skipped, attempted := runCall(t, func(*Router) {})
		if reason, present := skipped["openrouter"]; !present || !strings.Contains(reason, "credential") {
			t.Fatalf("openrouter skip = %q; want a credential/eligibility reason", reason)
		}
		if skipped["vercel"] != "" {
			t.Fatalf("vercel skip = %q; want none — it is attempted", skipped["vercel"])
		}
		if attempted != "vercel" {
			t.Fatalf("attempted = %q; want vercel", attempted)
		}
	})
}

// TestAttemptRecordWrittenForEveryAttempt pins the record count: a successful
// attempt is recorded too, so a recovered fallback is not silent in the artifact.
func TestAttemptRecordWrittenForEveryAttempt(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(sseStream))
	}))
	t.Cleanup(upstream.Close)
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", upstream.URL, 1)
	recorder, dir := attemptTrace(t)
	router := NewRouter(mustParse(t, doc), WithAttemptRecorder(recorder.AppendAttemptRecord))

	result, err := router.ExecuteStream(WithRequestID(context.Background(), "success-key"), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err != nil {
		t.Fatalf("stream: %v", err)
	}
	records := readAttemptRecords(t, dir)
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want 1 for the successful attempt", len(records))
	}
	record := records[0]
	if record.Outcome != "success" || record.Failure != "" {
		t.Fatalf("outcome/failure = %q/%q; want success with no failure", record.Outcome, record.Failure)
	}
	if record.UpstreamStatus != http.StatusOK || !record.ResponseHeaders {
		t.Fatalf("http status/headers = %d/%v; want 200/true", record.UpstreamStatus, record.ResponseHeaders)
	}
	if record.Terminal != "done" || record.ContentDeltas == 0 {
		t.Fatalf("stream facts not measured: %+v", record)
	}
	if record.BytesReceived == 0 || record.BytesWritten == 0 {
		t.Fatalf("byte counts not measured: %+v", record)
	}
	if record.RequestID != "success-key" || record.Attempt != 1 || record.Model == "" {
		t.Fatalf("identity fields incomplete: %+v", record)
	}
	if record.Error != nil || record.IdleWatchdog {
		t.Fatalf("a successful attempt recorded a failure: %+v", record.Error)
	}
	if result.Stats.BytesReceived == 0 {
		t.Fatal("StreamStats.BytesReceived was not measured")
	}
}

// TestGatewayErrorRecordCarriesMeasuredStreamFacts covers the two JSONL writers
// named in the issue: errors.jsonl must carry the message (not omit it) and the
// MEASURED stream facts (not the defaults produced by passing nil statistics
// into BuildErrorRecord).
func TestGatewayErrorRecordCarriesMeasuredStreamFacts(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	// Both providers heartbeat and then end without [DONE]: the failure happens
	// on an ESTABLISHED, heartbeating stream, which the old artifact could not
	// express at all.
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, ": keep-alive\n\n: keep-alive\n\n: keep-alive\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	t.Cleanup(failing.Close)
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", failing.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", failing.URL, 1)

	recorder, dir := attemptTrace(t)
	gatewayRouter := NewRouter(mustParse(t, doc), WithAttemptRecorder(recorder.AppendAttemptRecord))
	server, err := NewServer(mustParse(t, doc), gatewayRouter, "test-token-0123456789abcdef")
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	server.SetTrace(recorder)
	gateway := httptest.NewServer(server.Handler())
	t.Cleanup(gateway.Close)

	body, _ := json.Marshal(map[string]any{
		"model":    "orchestrator/deepseek-flash-max",
		"stream":   true,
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
	_, _ = io.Copy(io.Discard, response.Body)
	if response.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d; want 502", response.StatusCode)
	}

	errorData, err := os.ReadFile(filepath.Join(dir, "errors.jsonl"))
	if err != nil {
		t.Fatalf("errors.jsonl missing: %v", err)
	}
	var record ErrorRecord
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(errorData))), &record); err != nil {
		t.Fatalf("error record is not valid JSON: %v", err)
	}
	if record.Category != FailureNetwork {
		t.Fatalf("category = %q; want the unchanged network classification", record.Category)
	}
	if record.Heartbeats == 0 {
		t.Fatalf("heartbeats = 0; the artifact is poorer than the human line: %+v", record)
	}
	if record.BytesReceived == 0 {
		t.Fatalf("bytes_received = 0; it was not measured: %+v", record)
	}
	if record.Terminal != "truncated" {
		t.Fatalf("terminal = %q; want the measured %q", record.Terminal, "truncated")
	}
	if record.FailureMessage == "" {
		t.Fatalf("failure_message is empty; the JSONL writer omitted the message: %+v", record)
	}
	if record.FailureKind != StreamFailureMissingDone {
		t.Fatalf("failure_kind = %q; want %q", record.FailureKind, StreamFailureMissingDone)
	}
	if record.FailureType != "eof" {
		t.Fatalf("failure_type = %q; want the structured type %q", record.FailureType, "eof")
	}
	if record.FailureAttempt != 2 || record.Attempts != 2 {
		t.Fatalf("failure_attempt = %d of %d; want the last of two attempts", record.FailureAttempt, record.Attempts)
	}

	// Every attempt is also individually reconstructable.
	attempts := readAttemptRecords(t, dir)
	if len(attempts) != 2 {
		t.Fatalf("attempt records = %d; want 2", len(attempts))
	}
	for index, attempt := range attempts {
		if attempt.Heartbeats != 3 {
			t.Fatalf("attempt %d heartbeats = %d; want the 3 measured", index+1, attempt.Heartbeats)
		}
		if attempt.Error == nil || attempt.Error.Kind != StreamFailureMissingDone {
			t.Fatalf("attempt %d error = %+v; want kind %q", index+1, attempt.Error, StreamFailureMissingDone)
		}
	}
}

// TestAttemptRecordCarriesSyntheticTruncationByteCounts closes the last parity
// gap: the human log emits a separate synthetic-truncation line carrying
// bytes_written and upstream_bytes_written. That line is an intra-attempt event
// rather than an attempt, so its two counts must also be present on the
// enclosing attempt's record — otherwise the human artifact would still be
// richer.
func TestAttemptRecordCarriesSyntheticTruncationByteCounts(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "")

	// One content delta, then the connection ends without [DONE]: output has
	// already been committed, so the reader synthesizes a terminator and the
	// attempt fails as a partial stream.
	truncating := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(`data: {"choices":[{"index":0,"delta":{"content":"partial"}}]}` + "\n\n"))
	}))
	t.Cleanup(truncating.Close)
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", truncating.URL, 1)

	var humanLines []string
	recorder, dir := attemptTrace(t)
	router := NewRouter(mustParse(t, doc),
		WithLogger(func(event RoutingEvent) { humanLines = append(humanLines, event.LogLine()) }),
		WithAttemptRecorder(recorder.AppendAttemptRecord),
	)
	_, err := router.ExecuteStream(WithRequestID(context.Background(), "truncation-key"), "implementer", map[string]json.RawMessage{
		"messages": json.RawMessage(`[{"role":"user","content":"hi"}]`),
		"stream":   json.RawMessage(`true`),
	}, nil, &syncBuffer{}, nil)
	var partial *PartialStreamError
	if !errors.As(err, &partial) {
		t.Fatalf("error = %v; want *PartialStreamError", err)
	}

	records := readAttemptRecords(t, dir)
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want 1", len(records))
	}
	record := records[0]
	if record.Outcome != "partial" || record.Failure != FailurePartial {
		t.Fatalf("outcome/failure = %q/%q; want partial/%q", record.Outcome, record.Failure, FailurePartial)
	}
	if record.Error == nil || record.Error.Kind != StreamFailureMissingDone {
		t.Fatalf("error = %+v; want kind %q", record.Error, StreamFailureMissingDone)
	}
	if record.Terminal != "truncated" || record.ContentDeltas != 1 {
		t.Fatalf("stream facts = %q/%d; want truncated/1", record.Terminal, record.ContentDeltas)
	}
	if record.BytesWritten <= 0 || record.UpstreamBytesWritten <= 0 {
		t.Fatalf("byte counts = %d/%d; want both measured", record.UpstreamBytesWritten, record.BytesWritten)
	}
	if record.UpstreamBytesWritten >= record.BytesWritten {
		t.Fatalf("upstream %d >= total %d; the synthetic terminator bytes were not accounted for",
			record.UpstreamBytesWritten, record.BytesWritten)
	}

	// The human synthetic-truncation line's fields must all be present on the
	// record with the same values.
	var synthetic map[string]string
	for _, line := range humanLines {
		if strings.Contains(line, "outcome=synthetic_truncation") {
			synthetic = map[string]string{}
			for _, field := range strings.Fields(strings.TrimPrefix(line, "modelrouter: ")) {
				key, value, _ := strings.Cut(field, "=")
				synthetic[key] = value
			}
		}
	}
	if synthetic == nil {
		t.Fatalf("no synthetic-truncation line was emitted: %v", humanLines)
	}
	if synthetic["bytes_written"] != strconv.Itoa(record.BytesWritten) {
		t.Fatalf("bytes_written: human = %q, record = %d", synthetic["bytes_written"], record.BytesWritten)
	}
	if synthetic["upstream_bytes_written"] != strconv.Itoa(record.UpstreamBytesWritten) {
		t.Fatalf("upstream_bytes_written: human = %q, record = %d", synthetic["upstream_bytes_written"], record.UpstreamBytesWritten)
	}
	if record.UpstreamBytesWritten != partial.Stats.UpstreamBytesWritten {
		t.Fatalf("partial stream stats lost the upstream byte count: %d vs %d", partial.Stats.UpstreamBytesWritten, record.UpstreamBytesWritten)
	}

	// The caller-visible failure row must carry the same measurements.
	errorRecord := BuildErrorRecord(err, "truncation-key", http.StatusBadGateway, time.Second, StatsFromError(err))
	if errorRecord.ContentDelta != 1 || errorRecord.Terminal != "truncated" {
		t.Fatalf("error record stream facts = %d/%q; want 1/truncated", errorRecord.ContentDelta, errorRecord.Terminal)
	}
}

// TestAttemptRecordAttributesParentCancellation covers the attribution gate: a
// failure caused by the CALLER leaving must be recorded as local, not as
// provider trouble, because the router puts a provider on cooldown from a
// network-class failure.
func TestAttemptRecordAttributesParentCancellation(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "")

	dribbling := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		for {
			select {
			case <-request.Context().Done():
				return
			case <-time.After(10 * time.Millisecond):
				if _, err := io.WriteString(w, ": keep-alive\n\n"); err != nil {
					return
				}
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
	}))
	t.Cleanup(dribbling.Close)
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", dribbling.URL, 1)

	recorder, dir := attemptTrace(t)
	router := NewRouter(mustParse(t, doc), WithAttemptRecorder(recorder.AppendAttemptRecord))
	ctx, cancel := context.WithCancel(WithRequestID(context.Background(), "cancel-key"))
	go func() {
		time.Sleep(80 * time.Millisecond)
		cancel()
	}()
	defer cancel()
	if _, err := router.ExecuteStream(ctx, "implementer", map[string]json.RawMessage{
		"messages": json.RawMessage(`[{"role":"user","content":"hi"}]`),
		"stream":   json.RawMessage(`true`),
	}, nil, &syncBuffer{}, nil); err == nil {
		t.Fatal("a cancelled call was reported as successful")
	}

	records := readAttemptRecords(t, dir)
	if len(records) == 0 {
		t.Fatal("a cancelled call produced no record")
	}
	record := records[0]
	if record.ParentContext.State != "canceled" {
		t.Fatalf("parent_context.state = %q; want %q", record.ParentContext.State, "canceled")
	}
	if record.ParentContext.Err == "" {
		t.Fatal("parent_context.error is empty; the record cannot say by whom the call was cancelled")
	}
	if record.Error == nil || record.Error.Type != "context_canceled" {
		t.Fatalf("error = %+v; want the structured type %q", record.Error, "context_canceled")
	}
	if record.Error.Timeout {
		t.Fatalf("a cancellation was recorded as a timeout: %+v", record.Error)
	}
}
