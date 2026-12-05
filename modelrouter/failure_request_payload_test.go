// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// the two most
// diagnostic outbound request bodies were the two that were never retained.
//
// Two independent gate runs measured the same sequence: a vercel attempt
// received 473 bytes of SSE comments and zero content deltas before the idle
// watchdog cut it at ~4m01s, the openrouter fallback then returned 2.7–2.8 MB
// of real content, and the NEXT vercel request was rejected in 1.71s as a 400
// with bytes_received=0 and idle_watchdog_fired=false. Neither OUTBOUND body
// existed in payload/ (the stalled call's file is the caller body; the rejected
// call has no file at all), so a shape failure and a size failure were
// indistinguishable after the fact.
//
// These tests pin four behaviours, on the artifacts themselves:
// - a FAILED attempt retains its bounded, redacted outbound request, joined
// to the attempt row that names the failure;
// - the malformed-400 record states zero STREAM bytes, unmeasured stream
// counters, response headers and an upstream status, so it cannot read as
// a provider that never answered;
// - a comment-only stream cut by the idle watchdog states measured body
// bytes, zero content deltas and idle_watchdog_fired=true, so it cannot
// read as a body that simply carried no content;
// - a recovered watchdog fallback still retains the failed attempt's request,
// while the successful attempt (whose call-level request is already in
// calls.jsonl) does not.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const followUpGatewayToken = "test-token-0123456789abcdef"

// payloadFailureBody is a caller body whose outbound serialization carries a
// credential-shaped JSON value. The value must never reach the retained file,
// and the redaction count proves the established gate actually ran.
func payloadFailureBody() map[string]json.RawMessage {
	return map[string]json.RawMessage{
		"messages": json.RawMessage(`[{"role":"user","content":"review this turn"}]`),
		"stream":   json.RawMessage(`true`),
		"metadata": json.RawMessage(`{"api_key":"hunter2-hunter2-secret"}`),
	}
}

// payloadFailureBodyJSON is the same body as the HTTP caller sends it, with the
// role selector the gateway resolves and strips before dispatch.
func payloadFailureBodyJSON(t *testing.T) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"model":    "orchestrator/deepseek-flash-max",
		"messages": []map[string]any{{"role": "user", "content": "review this turn"}},
		"stream":   true,
		"metadata": map[string]any{"api_key": "hunter2-hunter2-secret"},
	})
	if err != nil {
		t.Fatalf("marshal caller body: %v", err)
	}
	return body
}

// distinctVercelModelDoc makes the two providers' outbound model ids different,
// so a retained payload file is attributable to the attempt that wrote it
// without trusting the attempt number alone.
func distinctVercelModelDoc(t *testing.T, vercelURL, openrouterURL string) string {
	t.Helper()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", vercelURL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", openrouterURL, 1)
	return strings.Replace(doc, `"id": "deepseek/deepseek-v4.1-flash-1017"`, `"id": "vercel/outbound-model"`, 1)
}

// tracedGateway builds a real Server over a router whose attempt records and
// failed-attempt request payloads go to one durable-shaped temp trace
// directory. Records are read back from disk instead of from an in-memory sink,
// so the assertions are about the artifacts an operator actually gets.
func tracedGateway(t *testing.T, doc string, extra ...RouterOption) (url, dir string) {
	t.Helper()
	recorder, dir := attemptTrace(t)
	cfg := mustParse(t, doc)
	options := []RouterOption{
		WithAttemptRecorder(recorder.AppendAttemptRecord),
		WithAttemptRequestRecorder(recorder.RecordAttemptRequest),
	}
	options = append(options, extra...)
	server, err := NewServer(cfg, NewRouter(cfg, options...), followUpGatewayToken)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	server.SetTrace(recorder)
	gateway := httptest.NewServer(server.Handler())
	t.Cleanup(gateway.Close)
	return gateway.URL, dir
}

// postGateway sends the caller body the way OpenCode does and drains the
// response, so every record the handler writes exists before the test reads it.
func postGateway(t *testing.T, gatewayURL string, body []byte) (int, []byte) {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, gatewayURL+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build gateway request: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+followUpGatewayToken)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("gateway request: %v", err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("drain gateway response: %v", err)
	}
	return response.StatusCode, data
}

func readSingleCallRecord(t *testing.T, dir string) CallRecord {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "calls.jsonl"))
	if err != nil {
		t.Fatalf("calls.jsonl missing: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 1 {
		t.Fatalf("call rows = %d; want one", len(lines))
	}
	var record CallRecord
	if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
		t.Fatalf("calls.jsonl row is not valid JSON: %v", err)
	}
	return record
}

func readErrorRecords(t *testing.T, dir string) []ErrorRecord {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "errors.jsonl"))
	if err != nil {
		t.Fatalf("errors.jsonl missing: %v", err)
	}
	var records []ErrorRecord
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var record ErrorRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("errors.jsonl row is not valid JSON: %v", err)
		}
		records = append(records, record)
	}
	return records
}

// readRetainedRequest reads one attempt's retained outbound request and proves
// the reference is bounded/redacted: the file is private, the credential value
// is absent, and the redaction count is non-zero.
func readRetainedRequest(t *testing.T, dir string, ref *PayloadRef) []byte {
	t.Helper()
	if ref == nil || ref.File == "" {
		t.Fatalf("attempt carries no request payload reference: %+v", ref)
	}
	if !strings.Contains(ref.File, "-attempt-") || !strings.HasSuffix(ref.File, "-req.json") {
		t.Fatalf("request payload file name is not attempt-scoped: %q", ref.File)
	}
	path := filepath.Join(dir, ref.File)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("retained request %q is missing: %v", ref.File, err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("retained request mode = %o; want 600", info.Mode().Perm())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read retained request %q: %v", ref.File, err)
	}
	if strings.Contains(string(data), "hunter2-hunter2-secret") {
		t.Fatal("the credential-shaped value reached the retained request file")
	}
	if ref.Redactions == 0 {
		t.Fatalf("retained request counts no redactions: %+v", ref)
	}
	return data
}

// TestMalformed400WithZeroResponseBytesRetainsItsOutboundRequest is the
// 400-rejection half of the measured evidence. The caller-visible row must say
// "the provider answered with a status and no stream bytes", and the request
// that was rejected must be recoverable and joined to that attempt. The first
// attempt fails with a 500 so TWO failed attempts exist and each retained file
// can be shown to belong to its own attempt, not merely to the call.
func TestMalformed400WithZeroResponseBytesRetainsItsOutboundRequest(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":{"message":"upstream unavailable"}}`)
	}))
	t.Cleanup(first.Close)
	const rejectedBody = `{"error":{"message":"request shape rejected"}}`
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, rejectedBody)
	}))
	t.Cleanup(second.Close)

	gatewayURL, dir := tracedGateway(t, distinctVercelModelDoc(t, first.URL, second.URL))

	status, body := postGateway(t, gatewayURL, payloadFailureBodyJSON(t))
	if status != http.StatusBadRequest {
		t.Fatalf("gateway status = %d (%s); want 400", status, body)
	}

	attempts := readAttemptRecords(t, dir)
	if len(attempts) != 2 {
		t.Fatalf("attempt rows = %d; want fallback + terminal", len(attempts))
	}
	transient, attempt := attempts[0], attempts[1]
	if transient.Outcome != "fallback" || transient.UpstreamStatus != http.StatusInternalServerError {
		t.Fatalf("first attempt = %q/%d; want fallback/500", transient.Outcome, transient.UpstreamStatus)
	}
	transientRequest := readRetainedRequest(t, dir, transient.RequestRef)
	if !strings.Contains(string(transientRequest), `"model":"vercel/outbound-model"`) {
		t.Fatalf("attempt 1's retained request is not the vercel payload: %s", transientRequest)
	}
	if transient.RequestRef.Bytes != int(transient.PromptBytes) {
		t.Fatalf("attempt 1 request_payload.bytes = %d; prompt_bytes = %d", transient.RequestRef.Bytes, transient.PromptBytes)
	}
	if attempt.RequestID != transient.RequestID {
		t.Fatalf("attempts carry different request ids: %q vs %q", attempt.RequestID, transient.RequestID)
	}
	if attempt.Outcome != "terminal" || attempt.Failure != FailureMalformed {
		t.Fatalf("attempt outcome/failure = %q/%q; want terminal/%s", attempt.Outcome, attempt.Failure, FailureMalformed)
	}
	// The distinction fields. A zero STREAM byte count is truthful, but only
	// alongside "stream counters unmeasured" and "the provider's headers DID
	// arrive with a status"; otherwise it reads as a provider that never
	// answered.
	if attempt.BytesReceived != 0 || attempt.ContentDeltas != 0 {
		t.Fatalf("stream counters = %d/%d; a rejected non-2xx body is not a stream", attempt.BytesReceived, attempt.ContentDeltas)
	}
	if attempt.StatsMeasured {
		t.Fatal("a non-streaming 400 attempt claims measured stream statistics")
	}
	if !attempt.ResponseHeaders || attempt.UpstreamStatus != http.StatusBadRequest {
		t.Fatalf("response_headers/http_status = %v/%d; want true/400", attempt.ResponseHeaders, attempt.UpstreamStatus)
	}
	if attempt.IdleWatchdog || attempt.Error == nil || attempt.Error.Kind != "http_status" {
		t.Fatalf("idle/error = %v/%+v; a status rejection is not a watchdog cut", attempt.IdleWatchdog, attempt.Error)
	}

	retained := readRetainedRequest(t, dir, attempt.RequestRef)
	if !strings.Contains(string(retained), `"model":"deepseek/deepseek-v4.1-flash-1017"`) {
		t.Fatalf("attempt 2's retained request is not the openrouter payload: %s", retained)
	}
	if strings.Contains(string(retained), `"model":"vercel/outbound-model"`) {
		t.Fatalf("attempt 2 retained attempt 1's payload: %s", retained)
	}
	if !strings.Contains(string(retained), `"messages"`) {
		t.Fatalf("retained request lost the messages structure: %s", retained)
	}
	// ref.Bytes is the size BEFORE redaction, so it is the same measurement the
	// row reports as prompt_bytes. That equality is what proves the retained
	// bytes are the prompt the guard measured, not a reconstruction.
	if attempt.RequestRef.Bytes != int(attempt.PromptBytes) {
		t.Fatalf("request_payload.bytes = %d; prompt_bytes = %d; the retained bytes are not the measured prompt",
			attempt.RequestRef.Bytes, attempt.PromptBytes)
	}

	errors := readErrorRecords(t, dir)
	if len(errors) != 1 {
		t.Fatalf("error rows = %d; want one", len(errors))
	}
	row := errors[0]
	if row.RequestID != attempt.RequestID {
		t.Fatalf("error req_id = %q; attempt req_id = %q; the failure is not joined to its attempt",
			row.RequestID, attempt.RequestID)
	}
	if row.Category != FailureMalformed || row.UpstreamStatus != http.StatusBadRequest || !row.ResponseHeaders {
		t.Fatalf("error row = %+v; want a malformed row naming the 400", row)
	}
	if row.BytesReceived != 0 || row.ContentDelta != 0 || row.StatsMeasured {
		t.Fatalf("error row stream counters = %d/%d measured=%v; want an unmeasured zero", row.BytesReceived, row.ContentDelta, row.StatsMeasured)
	}
	if row.IdleFired {
		t.Fatalf("error row attributes a 400 rejection to the local watchdog: %+v", row)
	}
}

// TestCommentOnlyWatchdogCutRetainsItsOutboundRequestAndNamesTheWatchdog is the
// 473-byte half of the measured evidence. The stream delivers real body bytes
// (SSE comments) and no content; the gateway's idle watchdog ends it. The row
// must state both facts, and the request that was cut must be recoverable.
func TestCommentOnlyWatchdogCutRetainsItsOutboundRequestAndNamesTheWatchdog(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "")

	// Exactly 473 bytes of SSE comment framing: the measured "473 bytes, zero
	// content deltas" signature, held open until the router closes the body.
	const commentBytes = 473
	commentOnly := strings.Repeat(":", commentBytes-2) + "\n\n"
	if len(commentOnly) != commentBytes {
		t.Fatalf("fixture is %d bytes; want %d", len(commentOnly), commentBytes)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, commentOnly)
		if flusher != nil {
			flusher.Flush()
		}
		<-r.Context().Done()
	}))
	t.Cleanup(upstream.Close)

	doc := singleProviderStreamConfig(t, upstream.URL)
	timeouts := DefaultTimeouts()
	// The emission cadence is an order of magnitude inside the idle window so
	// the caller's response really is committed by a heartbeat before the cut:
	// this is the measured shape (HTTP 200, terminal error frame, headers
	// committed, no content).
	timeouts.IdleChunk = 300 * time.Millisecond
	timeouts.HeartbeatCeiling = 5 * time.Second
	timeouts.FirstByte = 5 * time.Second
	timeouts.TotalCallDeadline = 10 * time.Second
	gatewayURL, dir := tracedGateway(t, doc, WithTimeouts(timeouts), WithTransportHeartbeat(20*time.Millisecond))

	status, _ := postGateway(t, gatewayURL, payloadFailureBodyJSON(t))
	if status != http.StatusOK {
		t.Fatalf("gateway status = %d; a transport heartbeat commits the response before the watchdog cut", status)
	}

	attempts := readAttemptRecords(t, dir)
	if len(attempts) != 1 {
		t.Fatalf("attempt rows = %d; want one", len(attempts))
	}
	attempt := attempts[0]
	if attempt.IdleWatchdog != true {
		t.Fatalf("idle_watchdog_fired = false on a watchdog-cut stream: %+v", attempt.Error)
	}
	if attempt.Error == nil || attempt.Error.Kind != StreamFailureIdleWatchdog {
		t.Fatalf("failure kind = %+v; want %q", attempt.Error, StreamFailureIdleWatchdog)
	}
	if !attempt.StatsMeasured {
		t.Fatal("a stream that delivered bytes claims unmeasured stream statistics")
	}
	if attempt.BytesReceived != commentBytes || attempt.ContentDeltas != 0 {
		t.Fatalf("stream bytes/content = %d/%d; want %d/0", attempt.BytesReceived, attempt.ContentDeltas, commentBytes)
	}
	if !attempt.ResponseHeaders || attempt.UpstreamStatus != http.StatusOK {
		t.Fatalf("response_headers/http_status = %v/%d; want true/200", attempt.ResponseHeaders, attempt.UpstreamStatus)
	}
	if attempt.Heartbeats == 0 {
		t.Fatal("the row does not state that the upstream sent SSE comments")
	}
	if !attempt.HeadersCommitted || attempt.ContentCommitted {
		t.Fatalf("commitments = headers:%v content:%v; want the measured headers-committed/content-not-committed pair",
			attempt.HeadersCommitted, attempt.ContentCommitted)
	}
	readRetainedRequest(t, dir, attempt.RequestRef)

	errors := readErrorRecords(t, dir)
	if len(errors) != 1 {
		t.Fatalf("error rows = %d; want one", len(errors))
	}
	row := errors[0]
	if row.RequestID != attempt.RequestID {
		t.Fatalf("error req_id = %q; attempt req_id = %q", row.RequestID, attempt.RequestID)
	}
	if !row.IdleFired || row.FailureKind != StreamFailureIdleWatchdog {
		t.Fatalf("idle_watchdog_fired/failure_kind = %v/%q; want true/%q", row.IdleFired, row.FailureKind, StreamFailureIdleWatchdog)
	}
	if !row.StatsMeasured || row.BytesReceived != commentBytes || row.ContentDelta != 0 {
		t.Fatalf("error stream facts = measured:%v bytes:%d content:%d; want true/%d/0",
			row.StatsMeasured, row.BytesReceived, row.ContentDelta, commentBytes)
	}
	if !row.ResponseHeaders || row.UpstreamStatus != http.StatusOK {
		t.Fatalf("error response_headers/http_status = %v/%d; want true/200 (the provider answered, then stalled)",
			row.ResponseHeaders, row.UpstreamStatus)
	}
}

// TestRecoveredWatchdogFallbackRetainsOnlyTheFailedAttemptsRequest is the exact
// measured sequence: the vercel attempt is cut by the watchdog, an openrouter
// fallback answers, and the call succeeds. The recovered failure is still the
// evidence that explains the next 400, so its request must be retained; the
// winning attempt is not captured per attempt because calls.jsonl already holds
// that call's request payload.
func TestRecoveredWatchdogFallbackRetainsOnlyTheFailedAttemptsRequest(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	const commentBytes = 473
	commentOnly := strings.Repeat(":", commentBytes-2) + "\n\n"
	stalled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, commentOnly)
		if flusher != nil {
			flusher.Flush()
		}
		<-r.Context().Done()
	}))
	t.Cleanup(stalled.Close)
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseStream)
	}))
	t.Cleanup(healthy.Close)

	doc := distinctVercelModelDoc(t, stalled.URL, healthy.URL)
	timeouts := DefaultTimeouts()
	timeouts.IdleChunk = 120 * time.Millisecond
	timeouts.HeartbeatCeiling = 5 * time.Second
	timeouts.FirstByte = 5 * time.Second
	timeouts.TotalCallDeadline = 10 * time.Second
	gatewayURL, dir := tracedGateway(t, doc, WithTimeouts(timeouts))

	status, body := postGateway(t, gatewayURL, payloadFailureBodyJSON(t))
	if status != http.StatusOK {
		t.Fatalf("gateway status = %d (%s); the fallback should have served the call", status, body)
	}

	attempts := readAttemptRecords(t, dir)
	if len(attempts) != 2 {
		t.Fatalf("attempt rows = %d; want fallback + success", len(attempts))
	}
	failed, winning := attempts[0], attempts[1]
	if failed.Outcome != "fallback" || !failed.IdleWatchdog {
		t.Fatalf("first attempt = outcome %q idle %v; want a recovered watchdog fallback", failed.Outcome, failed.IdleWatchdog)
	}
	if failed.BytesReceived != commentBytes || failed.ContentDeltas != 0 || !failed.StatsMeasured {
		t.Fatalf("first attempt stream facts = %d/%d measured:%v; want %d/0/true",
			failed.BytesReceived, failed.ContentDeltas, failed.StatsMeasured, commentBytes)
	}
	retained := readRetainedRequest(t, dir, failed.RequestRef)
	if !strings.Contains(string(retained), `"model":"vercel/outbound-model"`) {
		t.Fatalf("retained request is not the vercel attempt's: %s", retained)
	}
	if failed.RequestRef.Bytes != int(failed.PromptBytes) {
		t.Fatalf("request_payload.bytes = %d; prompt_bytes = %d", failed.RequestRef.Bytes, failed.PromptBytes)
	}
	if winning.RequestRef != nil {
		t.Fatalf("the successful attempt retained a per-attempt request: %+v", winning.RequestRef)
	}
	if winning.Outcome != "success" {
		t.Fatalf("second attempt outcome = %q; want success", winning.Outcome)
	}

	// A recovered failure is provider-health signal, not a caller-visible error
	// (the existing exclusions in errors.jsonl are unchanged).
	if _, err := os.Stat(filepath.Join(dir, "errors.jsonl")); !os.IsNotExist(err) {
		t.Fatalf("a recovered fallback wrote an error row (stat err = %v)", err)
	}
	// The call-level capture is the CALLER body, and the retained attempt file
	// is the PROVIDER payload: the two are genuinely different artifacts, which
	// is why the attempt-level file had to exist.
	call := readSingleCallRecord(t, dir)
	if call.RequestRef == nil {
		t.Fatal("the successful call lost its call-level request payload")
	}
	callerBody, err := os.ReadFile(filepath.Join(dir, call.RequestRef.File))
	if err != nil {
		t.Fatalf("read call-level request payload: %v", err)
	}
	if !strings.Contains(string(callerBody), `"model":"orchestrator/deepseek-flash-max"`) {
		t.Fatalf("the call-level request payload is not the caller body: %s", callerBody)
	}
	if strings.Contains(string(retained), `"model":"orchestrator/deepseek-flash-max"`) {
		t.Fatalf("the retained attempt file is the caller body, not the outbound provider request: %s", retained)
	}
}

// TestFailureRecordsDistinguishNoResponseBodyBytesAndTheWatchdog pins the three
// states in ONE place, because telling them apart is the whole requirement:
// - no response bytes at all (a transport failure: no headers, no measurement);
// - response body bytes with zero content deltas (the provider answered and
// delivered framing, then ended without an answer);
// - the same byte-rich, content-free shape ended by the IDLE WATCHDOG.
//
// It asserts both the per-attempt artifact and the caller-visible failure row.
func TestFailureRecordsDistinguishNoResponseBodyBytesAndTheWatchdog(t *testing.T) {
	const commentBytes = 473
	commentOnly := strings.Repeat(":", commentBytes-2) + "\n\n"

	t.Run("no response bytes", func(t *testing.T) {
		t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
		closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		closedURL := closed.URL
		closed.Close()

		recorder, dir := attemptTrace(t)
		router := NewRouter(mustParse(t, singleProviderStreamConfig(t, closedURL)),
			WithAttemptRecorder(recorder.AppendAttemptRecord),
			WithAttemptRequestRecorder(recorder.RecordAttemptRequest),
		)
		_, err := router.ExecuteStream(WithRequestID(context.Background(), "no-response-bytes"), "orchestrator", payloadFailureBody(), nil, &syncBuffer{}, nil)
		if err == nil {
			t.Fatal("a refused connection was reported as success")
		}
		assertDistinction(t, dir, err, 0, false, false, false)
	})

	t.Run("body bytes with no content delta", func(t *testing.T) {
		t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, commentOnly)
		}))
		t.Cleanup(upstream.Close)

		recorder, dir := attemptTrace(t)
		timeouts := DefaultTimeouts()
		timeouts.IdleChunk = 5 * time.Second
		router := NewRouter(mustParse(t, singleProviderStreamConfig(t, upstream.URL)),
			WithTimeouts(timeouts),
			WithAttemptRecorder(recorder.AppendAttemptRecord),
			WithAttemptRequestRecorder(recorder.RecordAttemptRequest),
		)
		_, err := router.ExecuteStream(WithRequestID(context.Background(), "body-bytes-no-content"), "orchestrator", payloadFailureBody(), nil, &syncBuffer{}, nil)
		if err == nil {
			t.Fatal("a comment-only stream that ended without a watchdog was reported as success")
		}
		assertDistinction(t, dir, err, commentBytes, true, false, true)
	})

	t.Run("watchdog ended a comment only stream", func(t *testing.T) {
		t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			_, _ = io.WriteString(w, commentOnly)
			if flusher != nil {
				flusher.Flush()
			}
			<-r.Context().Done()
		}))
		t.Cleanup(upstream.Close)

		recorder, dir := attemptTrace(t)
		timeouts := DefaultTimeouts()
		timeouts.IdleChunk = 120 * time.Millisecond
		timeouts.HeartbeatCeiling = 5 * time.Second
		timeouts.FirstByte = 5 * time.Second
		timeouts.TotalCallDeadline = 10 * time.Second
		router := NewRouter(mustParse(t, singleProviderStreamConfig(t, upstream.URL)),
			WithTimeouts(timeouts),
			WithAttemptRecorder(recorder.AppendAttemptRecord),
			WithAttemptRequestRecorder(recorder.RecordAttemptRequest),
		)
		_, err := router.ExecuteStream(WithRequestID(context.Background(), "watchdog-cut-comment-only"), "orchestrator", payloadFailureBody(), nil, &syncBuffer{}, nil)
		if err == nil {
			t.Fatal("a comment-only stream was never cut")
		}
		assertDistinction(t, dir, err, commentBytes, true, true, true)
	})
}

// assertDistinction checks one scenario's exact state on both artifacts.
// wantBytes is the measured upstream body byte count; wantMeasured says whether
// the stream counters are measurements; wantIdle says whether the watchdog
// fired; wantHeaders says whether the provider's headers arrived at all.
func assertDistinction(t *testing.T, dir string, err error, wantBytes int, wantMeasured, wantIdle, wantHeaders bool) {
	t.Helper()
	attempts := readAttemptRecords(t, dir)
	if len(attempts) != 1 {
		t.Fatalf("attempt rows = %d; want one", len(attempts))
	}
	attempt := attempts[0]
	if attempt.BytesReceived != wantBytes || attempt.ContentDeltas != 0 || attempt.StatsMeasured != wantMeasured {
		t.Fatalf("attempt stream facts = bytes:%d content:%d measured:%v; want bytes:%d content:0 measured:%v",
			attempt.BytesReceived, attempt.ContentDeltas, attempt.StatsMeasured, wantBytes, wantMeasured)
	}
	if attempt.IdleWatchdog != wantIdle {
		t.Fatalf("attempt idle_watchdog_fired = %v; want %v", attempt.IdleWatchdog, wantIdle)
	}
	if attempt.ResponseHeaders != wantHeaders {
		t.Fatalf("attempt response_headers = %v; want %v", attempt.ResponseHeaders, wantHeaders)
	}
	if wantIdle && attempt.Error != nil && attempt.Error.Kind != StreamFailureIdleWatchdog {
		t.Fatalf("attempt failure kind = %q; want %q", attempt.Error.Kind, StreamFailureIdleWatchdog)
	}
	if !wantIdle && attempt.IdleWatchdog {
		t.Fatal("a non-watchdog failure was attributed to the local watchdog")
	}

	row := BuildErrorRecord(err, "distinction-row", http.StatusBadGateway, time.Second, StatsFromError(err))
	if row.BytesReceived != wantBytes || row.ContentDelta != 0 || row.StatsMeasured != wantMeasured {
		t.Fatalf("error row stream facts = bytes:%d content:%d measured:%v; want bytes:%d content:0 measured:%v",
			row.BytesReceived, row.ContentDelta, row.StatsMeasured, wantBytes, wantMeasured)
	}
	if row.IdleFired != wantIdle {
		t.Fatalf("error row idle_watchdog_fired = %v; want %v", row.IdleFired, wantIdle)
	}
	if row.ResponseHeaders != wantHeaders {
		t.Fatalf("error row response_headers = %v; want %v", row.ResponseHeaders, wantHeaders)
	}
	if wantIdle && row.FailureKind != StreamFailureIdleWatchdog {
		t.Fatalf("error row failure_kind = %q; want %q", row.FailureKind, StreamFailureIdleWatchdog)
	}
	// The three scenarios are distinct from each other on the facts above, so a
	// reader cannot collapse any pair into the same interpretation.
	if wantIdle {
		if row.BytesReceived == 0 || !row.StatsMeasured {
			t.Fatal("a watchdog cut on a byte-rich stream is indistinguishable from no response bytes")
		}
	}
	if !wantHeaders && (row.BytesReceived != 0 || row.StatsMeasured) {
		t.Fatal("a no-response failure claims body bytes or measured stream counters")
	}
}

// TestRecordAttemptRequestIsBoundedAndRedacted pins the two safety properties of
// the new artifact path: an over-limit body becomes a size+digest marker, and a
// credential-shaped value is redacted before it reaches disk. The path reuses
// the recorder's single bound and redaction gate; this test would fail if the
// attempt path ever grew its own unbounded writer.
func TestRecordAttemptRequestIsBoundedAndRedacted(t *testing.T) {
	const secret = "sk-ABCDEFGHIJKLMNOPQRSTUVWXYZ012345"
	dir := t.TempDir()
	recorder := &PayloadRecorder{Dir: dir}

	body := []byte(`{"api_key":"` + secret + `","model":"vercel/outbound-model"}`)
	limited := recorder.recordAttemptRequestLimited(64, "req-limit", 2, body)
	if !limited.Truncated {
		t.Fatalf("an over-limit attempt request was not marked truncated: %+v", limited)
	}
	if limited.Bytes != len(body) {
		t.Fatalf("truncation lost the true size: got %d want %d", limited.Bytes, len(body))
	}
	if !strings.HasSuffix(limited.File, "-attempt-2-req.json.marker") {
		t.Fatalf("over-limit attempt request did not become an attempt-scoped marker: %q", limited.File)
	}
	marker, err := os.ReadFile(filepath.Join(dir, limited.File))
	if err != nil {
		t.Fatalf("marker file missing: %v", err)
	}
	if strings.Contains(string(marker), secret) {
		t.Fatal("the secret reached the over-limit marker")
	}
	if !strings.Contains(string(marker), `"bytes":`) || !strings.Contains(string(marker), `"sha256":`) {
		t.Fatalf("marker lacks size/digest identity: %s", marker)
	}

	ref := recorder.RecordAttemptRequest("req-redact", 1, body)
	if ref.File != filepath.Join(payloadDirName, "req-redact-attempt-1-req.json") {
		t.Fatalf("attempt request file = %q; want the attempt-scoped name", ref.File)
	}
	if ref.Redactions == 0 {
		t.Fatalf("credential-shaped value was not counted as a redaction: %+v", ref)
	}
	retained, err := os.ReadFile(filepath.Join(dir, ref.File))
	if err != nil {
		t.Fatalf("retained attempt request missing: %v", err)
	}
	if strings.Contains(string(retained), secret) {
		t.Fatal("the secret reached the retained attempt request")
	}
	if !strings.Contains(string(retained), "[REDACTED:") {
		t.Fatalf("no redaction marker in the retained attempt request: %s", retained)
	}
	if ref.Bytes != len(body) {
		t.Fatalf("ref.Bytes = %d; want the pre-redaction size %d", ref.Bytes, len(body))
	}
}

// TestAttemptRequestRecorderFailsClosed proves the new path inherits the
// fail-closed marker on a redactor malfunction, exactly as the call-level path
// does: no raw bytes, only size and digest.
func TestAttemptRequestRecorderFailsClosed(t *testing.T) {
	original := redactHook
	redactHook = func([]byte) ([]byte, int, error) { return nil, 0, errors.New("redactor offline") }
	defer func() { redactHook = original }()

	dir := t.TempDir()
	recorder := &PayloadRecorder{Dir: dir}
	ref := recorder.RecordAttemptRequest("req-fail", 1, []byte(`{"api_key":"hunter2-hunter2-secret"}`))
	if !ref.RedactFail {
		t.Fatalf("a redactor malfunction was not marked fail-closed: %+v", ref)
	}
	if !strings.HasSuffix(ref.File, ".marker") {
		t.Fatalf("a redactor malfunction did not write a marker: %q", ref.File)
	}
	stored, err := os.ReadFile(filepath.Join(dir, ref.File))
	if err != nil {
		t.Fatalf("marker missing: %v", err)
	}
	if strings.Contains(string(stored), "hunter2") {
		t.Fatal("raw bytes were written despite the redactor malfunction")
	}
}
