// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// ----------------------------------------------------------------------------
// Review requirement: the per-attempt record must keep the upstream response facts on
// a status failure, must never borrow a previous attempt's stream statistics,
// must end the attempt when its STREAM ends, and errors.jsonl must answer the
// watchdog question instead of leaving a declared-and-unassigned field behind.
// ----------------------------------------------------------------------------

// TestAttemptRecordKeepsUpstreamStatusForStatusFailures covers the first
// review finding: a classified non-2xx status had its response body drained and
// closed inside attempt(), so the record reported http_status 0 and
// response_headers false — indistinguishable from a provider that never
// answered at all. Both invocation paths make the same record, so both are
// pinned here.
func TestAttemptRecordKeepsUpstreamStatusForStatusFailures(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(unavailable.Close)
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", unavailable.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", unavailable.URL, 1)

	cases := []struct {
		name      string
		streaming bool
	}{
		{name: "streaming", streaming: true},
		{name: "non_streaming", streaming: false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			recorder, dir := attemptTrace(t)
			router := NewRouter(mustParse(t, doc), WithAttemptRecorder(recorder.AppendAttemptRecord))
			var err error
			if testCase.streaming {
				_, err = router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
			} else {
				_, err = router.Execute(context.Background(), "orchestrator", map[string]json.RawMessage{
					"messages": json.RawMessage(`[{"role":"user","content":"review"}]`),
				})
			}
			if err == nil {
				t.Fatal("every provider answered 503; the call must be refused")
			}
			var exhausted *ExhaustedError
			if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 2 {
				t.Fatalf("error = %v; want a two-attempt exhaustion", err)
			}

			records := readAttemptRecords(t, dir)
			if len(records) != 2 {
				t.Fatalf("attempt records = %d; want one per attempt", len(records))
			}
			for index, record := range records {
				if record.UpstreamStatus != http.StatusServiceUnavailable {
					t.Fatalf("attempt %d http_status = %d; want the 503 the provider returned", index+1, record.UpstreamStatus)
				}
				if !record.ResponseHeaders {
					t.Fatalf("attempt %d reports no response headers for a provider that answered with one", index+1)
				}
				if record.Error == nil || record.Error.Kind != "http_status" {
					t.Fatalf("attempt %d error = %+v; want kind %q", index+1, record.Error, "http_status")
				}
			}
		})
	}
}

// TestFinalFailureDoesNotInheritEarlierAttemptStatistics covers the second
// review finding: the carried LastAttemptStats survived into a LATER attempt
// that never streamed, so the caller-visible errors.jsonl row reported the
// PREVIOUS attempt's heartbeats and terminal state as if they described the
// failure it named.
func TestFinalFailureDoesNotInheritEarlierAttemptStatistics(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	// Attempt 1: an established, heartbeating stream that ends without [DONE].
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, ": keep-alive\n\n: keep-alive\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	t.Cleanup(broken.Close)
	// Attempt 2: a status failure. No stream ever exists, so no stream facts can
	// belong to it.
	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(unavailable.Close)

	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", broken.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", unavailable.URL, 1)
	recorder, dir := attemptTrace(t)
	router := NewRouter(mustParse(t, doc), WithAttemptRecorder(recorder.AppendAttemptRecord))

	_, err := router.ExecuteStream(WithRequestID(context.Background(), "stats-key"), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 2 {
		t.Fatalf("error = %v; want a two-attempt exhaustion", err)
	}
	if exhausted.LastAttemptStats != nil {
		t.Fatalf("the final error carries an EARLIER attempt's statistics: %+v", *exhausted.LastAttemptStats)
	}
	if stats := StatsFromError(err); stats != nil {
		t.Fatalf("StatsFromError returned another attempt's measurements: %+v", *stats)
	}

	// The caller-visible row must describe the attempt it names (a 503), not the
	// attempt before it.
	errorRecord := BuildErrorRecord(err, "stats-key", http.StatusBadGateway, time.Second, StatsFromError(err))
	if errorRecord.Category != FailureServer {
		t.Fatalf("category = %q; want the final attempt's %q", errorRecord.Category, FailureServer)
	}
	if errorRecord.Heartbeats != 0 || errorRecord.ContentDelta != 0 || errorRecord.Terminal != "" {
		t.Fatalf("errors.jsonl inherited attempt 1's stream facts: %+v", errorRecord)
	}

	// The first attempt's OWN record must still carry its measurements: only the
	// borrowing is removed.
	records := readAttemptRecords(t, dir)
	if len(records) != 2 {
		t.Fatalf("attempt records = %d; want 2", len(records))
	}
	if records[0].Heartbeats != 2 || records[0].Terminal != "truncated" {
		t.Fatalf("attempt 1 lost its measured stream facts: %+v", records[0])
	}
	if records[1].Heartbeats != 0 || records[1].Terminal != "" || records[1].UpstreamStatus != http.StatusServiceUnavailable {
		t.Fatalf("attempt 2 reports facts it never measured: %+v", records[1])
	}
}

// TestAttemptDurationCoversStreamCompletion covers the third review finding:
// the attempt's duration and ended_at stopped at the response headers, so every
// streaming attempt was recorded as if it had ended before its stream did.
func TestAttemptDurationCoversStreamCompletion(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "")

	const streamTail = 150 * time.Millisecond
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"content":"hello"}}]}`+"\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		// The headers are already on the wire; the attempt keeps running.
		time.Sleep(streamTail)
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	t.Cleanup(upstream.Close)
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", upstream.URL, 1)

	var humanLines []string
	recorder, dir := attemptTrace(t)
	router := NewRouter(mustParse(t, doc),
		WithLogger(func(event RoutingEvent) { humanLines = append(humanLines, event.LogLine()) }),
		WithAttemptRecorder(recorder.AppendAttemptRecord),
	)
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err != nil {
		t.Fatalf("stream: %v", err)
	}

	records := readAttemptRecords(t, dir)
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want 1", len(records))
	}
	record := records[0]
	duration, err := time.ParseDuration(record.Duration)
	if err != nil {
		t.Fatalf("duration %q is not a duration: %v", record.Duration, err)
	}
	if duration < streamTail {
		t.Fatalf("attempt duration = %s; the stream ran for at least %s, so the clock stopped at the response header",
			duration, streamTail)
	}

	started, err := time.Parse(time.RFC3339Nano, record.StartedAt)
	if err != nil {
		t.Fatalf("started_at %q: %v", record.StartedAt, err)
	}
	ended, err := time.Parse(time.RFC3339Nano, record.EndedAt)
	if err != nil {
		t.Fatalf("ended_at %q: %v", record.EndedAt, err)
	}
	if difference := ended.Sub(started) - duration; difference > time.Millisecond || difference < -time.Millisecond {
		t.Fatalf("ended_at - started_at = %s but duration = %s; the two disagree", ended.Sub(started), duration)
	}

	// Time-to-first-byte still means the response headers, so the call record is
	// not silently changed into a total-duration field.
	if result.Meta.Duration >= duration {
		t.Fatalf("ttfb %s >= attempt duration %s; the attempt now ends later than the first byte", result.Meta.Duration, duration)
	}
	if gap := duration - result.Meta.Duration; gap < streamTail/2 {
		t.Fatalf("attempt duration %s is only %s past ttfb %s; the stream tail was not measured", duration, gap, result.Meta.Duration)
	}

	// The human line is rendered from the same event, so it must carry the
	// completed duration too.
	if len(humanLines) != 1 || !strings.Contains(humanLines[0], "duration="+record.Duration+" ") {
		t.Fatalf("human line does not carry the record's duration %q: %v", record.Duration, humanLines)
	}
}

// TestNonStreamingAttemptDurationCoversBodyRead is the non-streaming half of the
// same rule: a non-streaming attempt's body is read AFTER its headers arrive, so
// a clock stopped at the header understated the attempt by the transfer it
// actually performed.
func TestNonStreamingAttemptDurationCoversBodyRead(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "")

	const bodyTail = 150 * time.Millisecond
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		if flusher != nil {
			flusher.Flush()
		}
		// Headers are on the wire; the body arrives later.
		time.Sleep(bodyTail)
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"hello"}}]}`)
	}))
	t.Cleanup(upstream.Close)
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", upstream.URL, 1)
	recorder, dir := attemptTrace(t)
	router := NewRouter(mustParse(t, doc), WithAttemptRecorder(recorder.AppendAttemptRecord))

	execution, err := router.Execute(context.Background(), "orchestrator", map[string]json.RawMessage{
		"messages": json.RawMessage(`[{"role":"user","content":"review"}]`),
	})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}

	records := readAttemptRecords(t, dir)
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want 1", len(records))
	}
	duration, err := time.ParseDuration(records[0].Duration)
	if err != nil {
		t.Fatalf("duration %q is not a duration: %v", records[0].Duration, err)
	}
	if duration < bodyTail {
		t.Fatalf("attempt duration = %s; the body took at least %s to transfer, so the clock stopped at the response header",
			duration, bodyTail)
	}
	// The call-level figure is unchanged: it still means the header time.
	if execution.Meta.Duration >= duration {
		t.Fatalf("call duration %s >= attempt duration %s; the two are no longer distinct", execution.Meta.Duration, duration)
	}
}

// TestErrorRecordCarriesIdleWatchdogVerdict covers the defect the review named
// in errors.jsonl: a field named idle_watchdog_fired existed that nothing ever
// assigned, while the populated value lived only in attempts.jsonl. A reader of
// the failure file must get an ANSWER — including an explicit false — because
// silence reads as "the watchdog did not fire".
func TestErrorRecordCarriesIdleWatchdogVerdict(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")

	t.Run("idle_watchdog_failure", func(t *testing.T) {
		t.Setenv("OPENROUTER_API_KEY", "")

		// Heartbeat forever and never produce content: the gateway's own idle
		// watchdog ends this attempt.
		heartbeating := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			for {
				select {
				case <-request.Context().Done():
					return
				case <-time.After(20 * time.Millisecond):
					if _, err := io.WriteString(w, ": keep-alive\n\n"); err != nil {
						return
					}
					if flusher != nil {
						flusher.Flush()
					}
				}
			}
		}))
		t.Cleanup(heartbeating.Close)
		doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", heartbeating.URL, 1)
		timeouts := DefaultTimeouts()
		timeouts.IdleChunk = 150 * time.Millisecond
		timeouts.HeartbeatCeiling = 3 * time.Second
		router := NewRouter(mustParse(t, doc), WithTimeouts(timeouts))

		_, err := router.ExecuteStream(WithRequestID(context.Background(), "idle-errors-key"), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
		if err == nil {
			t.Fatal("a watchdog-expired call was reported as successful")
		}
		record := BuildErrorRecord(err, "idle-errors-key", http.StatusBadGateway, time.Second, StatsFromError(err))
		if record.FailureKind != StreamFailureIdleWatchdog {
			t.Fatalf("failure_kind = %q; want %q", record.FailureKind, StreamFailureIdleWatchdog)
		}
		if !record.IdleFired {
			t.Fatalf("idle_watchdog_fired = false on a watchdog failure: %+v", record)
		}
		if value, present := encodedField(t, record, "idle_watchdog_fired"); !present || value != true {
			t.Fatalf("idle_watchdog_fired = %v (present=%v); want an explicit true", value, present)
		}
	})

	t.Run("other_failure_is_explicitly_false", func(t *testing.T) {
		t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
		unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(unavailable.Close)
		doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", unavailable.URL, 1)
		doc = strings.Replace(doc, "https://openrouter.ai/api/v1", unavailable.URL, 1)
		router := NewRouter(mustParse(t, doc))

		_, err := router.ExecuteStream(WithRequestID(context.Background(), "status-errors-key"), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
		if err == nil {
			t.Fatal("every provider answered 503; the call must be refused")
		}
		record := BuildErrorRecord(err, "status-errors-key", http.StatusBadGateway, time.Second, StatsFromError(err))
		if record.IdleFired {
			t.Fatalf("a provider status failure was attributed to the local watchdog: %+v", record)
		}
		if value, present := encodedField(t, record, "idle_watchdog_fired"); !present || value != false {
			t.Fatalf("idle_watchdog_fired = %v (present=%v); want an explicit false, not silence", value, present)
		}
	})
}

// encodedField returns one field of a record as JSON actually writes it.
func encodedField(t *testing.T, record ErrorRecord, field string) (any, bool) {
	t.Helper()
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("record does not serialise: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("record is not a JSON object: %v", err)
	}
	value, present := decoded[field]
	return value, present
}

// ----------------------------------------------------------------------------
// Review round 2: ONE redact-then-bound path for every serialized
// failure detail.
//
// The rebase left two parallel renderers: attempt_messages went through
// recordedAttemptMessage, while failure_message and attempts.jsonl's
// error.message went through SanitizeDiagnosticText. Both redacted and bounded,
// but only one collapsed control whitespace, so the same failure could be
// recorded two different ways in two artifacts — and a reader had no way to
// know which one honoured the ordering. The fixtures below fail against
// that split: the upstream text carries BOTH a credential and control
// whitespace, so a field on its own path is visible in its own artifact.
// ----------------------------------------------------------------------------

const sharedPathSecret = "sk-live-abcdefghijklmnopqrstuvwxyz012345"

// TestEverySerializedFailureDetailUsesTheOneSharedPath pins the invariant at the
// artifact level: every field that carries failure text — attempt_messages,
// failure_message, attempts.jsonl's error.message and its context error text —
// is exactly recordedFailureDetail's rendering of its input. It is one function,
// one bound, one ordering, so the fields cannot disagree.
func TestEverySerializedFailureDetailUsesTheOneSharedPath(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	// Control whitespace AND a credential inside the upstream's own error text.
	// The first is what the two pre-fix paths disagreed about; the second is the
	// material neither may ever record.
	upstreamErr := errors.New("read tcp 127.0.0.1:51000->203.0.113.7:443:\n\tread: Authorization: Bearer " +
		sharedPathSecret + "\n\tconnection reset by peer")
	transport := &diagnosticReadTransport{errs: map[string]error{
		"ai-gateway.vercel.sh": upstreamErr,
		"openrouter.ai":        upstreamErr,
	}}
	recorder, dir := attemptTrace(t)
	router := NewRouter(mustParse(t, testConfigJSON),
		WithHTTPClient(&http.Client{Transport: transport}),
		WithAttemptRecorder(recorder.AppendAttemptRecord),
	)
	const requestID = "one-shared-path-key"
	_, err := router.ExecuteStream(WithRequestID(context.Background(), requestID), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err == nil {
		t.Fatal("both providers failed on read; the call must be refused")
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 2 {
		t.Fatalf("error = %v; want a two-attempt exhaustion", err)
	}

	// attempts.jsonl — one record per attempt.
	attempts := readAttemptRecords(t, dir)
	if len(attempts) != 2 {
		t.Fatalf("attempt records = %d; want one per attempt", len(attempts))
	}
	wantAttemptDetail := recordedFailureDetail(upstreamErr.Error())
	if wantAttemptDetail == "" {
		t.Fatal("the shared path rendered the upstream error as nothing")
	}
	for index, record := range attempts {
		if record.Error == nil {
			t.Fatalf("attempt %d carries no structured error", index+1)
		}
		if record.Error.Message != wantAttemptDetail {
			t.Fatalf("attempt %d error.message = %q; want the shared rendering %q",
				index+1, record.Error.Message, wantAttemptDetail)
		}
		assertSharedFailureDetail(t, fmt.Sprintf("attempt %d error.message", index+1), record.Error.Message)
		assertSharedFailureDetail(t, fmt.Sprintf("attempt %d parent_context.error", index+1), record.ParentContext.Err)
		assertSharedFailureDetail(t, fmt.Sprintf("attempt %d attempt_context.error", index+1), record.AttemptContext.Err)
	}

	// errors.jsonl — the caller-visible row.
	errorRecord := BuildErrorRecord(err, requestID, http.StatusBadGateway, time.Second, StatsFromError(err))
	if len(errorRecord.AttemptMessages) != 2 {
		t.Fatalf("attempt_messages = %v; want one per attempt", errorRecord.AttemptMessages)
	}
	for index, message := range errorRecord.AttemptMessages {
		want := recordedFailureDetail(exhausted.Attempted[index].recordedMessage())
		if message != want {
			t.Fatalf("attempt_messages[%d] = %q; want the shared rendering %q", index, message, want)
		}
		assertSharedFailureDetail(t, fmt.Sprintf("attempt_messages[%d]", index), message)
	}
	if errorRecord.FailureMessage != errorRecord.AttemptMessages[len(errorRecord.AttemptMessages)-1] {
		t.Fatalf("failure_message = %q is a SECOND rendering of the failing attempt, not %q",
			errorRecord.FailureMessage, errorRecord.AttemptMessages[len(errorRecord.AttemptMessages)-1])
	}
	assertSharedFailureDetail(t, "failure_message", errorRecord.FailureMessage)

	// The credential never survives anywhere, and the control whitespace the two
	// pre-fix paths disagreed about is gone from all of them.
	for _, detail := range append([]string{errorRecord.FailureMessage}, errorRecord.AttemptMessages...) {
		if strings.Contains(detail, sharedPathSecret) || strings.Contains(detail, "sk-live-") {
			t.Fatalf("a credential survived in a serialized failure detail: %q", detail)
		}
		if strings.ContainsAny(detail, "\r\n\t") {
			t.Fatalf("control whitespace survived in a serialized failure detail: %q", detail)
		}
	}
}

// assertSharedFailureDetail checks one serialized failure detail against the
// contract recordedFailureDetail enforces. An empty value is legitimate (a
// field is omitted rather than recorded as noise), so it is not a failure.
func assertSharedFailureDetail(t *testing.T, name, detail string) {
	t.Helper()
	if detail == "" {
		return
	}
	if len(detail) > FailureDetailLimit {
		t.Fatalf("%s = %d bytes; the one shared bound is %d", name, len(detail), FailureDetailLimit)
	}
	if strings.ContainsAny(detail, "\r\n\t") {
		t.Fatalf("%s kept control whitespace: %q", name, detail)
	}
	if strings.Contains(detail, sharedPathSecret) || strings.Contains(detail, "sk-live-") {
		t.Fatalf("%s recorded a credential: %q", name, detail)
	}
}

// TestSharedFailureDetailRedactsBeforeShaping pins the ORDER the one path
// enforces: the redactor sees the ENTIRE message, including a credential whose
// value spans the control whitespace that is later collapsed, and only the
// redacted OUTPUT is reshaped and bounded. A path that collapsed or truncated
// first could split that credential into fragments no pattern matches.
func TestSharedFailureDetailRedactsBeforeShaping(t *testing.T) {
	message := "upstream read failed:\n" + sharedPathSecret + "\t(peer reset)"

	var scanned string
	original := redactHook
	redactHook = func(data []byte) ([]byte, int, error) {
		scanned = string(data)
		return data, 0, nil
	}
	defer func() { redactHook = original }()

	got := recordedFailureDetail(message)
	if scanned != message {
		t.Fatalf("the redactor saw %d of %d bytes; something reshaped the text ahead of it", len(scanned), len(message))
	}
	if got != "upstream read failed: "+sharedPathSecret+" (peer reset)" {
		t.Fatalf("detail = %q; want the whole message on one line with its tabs collapsed", got)
	}
}
