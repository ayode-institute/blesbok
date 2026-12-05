// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// the named contentless-stream failure.
//
// Acceptance #2: a stream that delivers BYTES (heartbeats, reasoning) but no
// content for a bounded interval must fail with the named no-content kind — not
// as read_failure after minutes of silence — and the record must carry
// bytes_received, content_deltas and the prompt size. A control stream that
// emits reasoning and then content must still succeed.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func reasoningOnlyServer(t *testing.T, calls *atomic.Int32) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		for index := 0; ; index++ {
			select {
			case <-r.Context().Done():
				return
			default:
			}
			if index%2 == 0 {
				// A transport heartbeat: liveness, never progress.
				_, _ = fmt.Fprint(w, ": keep-alive\n\n")
			} else {
				// Reasoning framing: a data line that resets the idle watchdog,
				// which is exactly why the distinct contentless bound is needed.
				_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"still thinking\"}}]}\n\n")
			}
			if flusher != nil {
				flusher.Flush()
			}
			time.Sleep(20 * time.Millisecond)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func singleProviderStreamConfig(t *testing.T, url string) string {
	t.Helper()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", url, 1)
	return strings.Replace(doc, `[{"provider": "vercel", "model": "deepseek-flash-max"}, {"provider": "openrouter", "model": "deepseek-flash-max"}]`, `[{"provider": "vercel", "model": "deepseek-flash-max"}]`, 1)
}

func TestReasoningOnlyStreamFailsWithTheNamedNoContentKind(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	var calls atomic.Int32
	server := reasoningOnlyServer(t, &calls)

	timeouts := DefaultTimeouts()
	timeouts.NoContentProgress = 150 * time.Millisecond
	timeouts.IdleChunk = 10 * time.Second
	timeouts.HeartbeatCeiling = 10 * time.Second
	timeouts.TotalCallDeadline = 30 * time.Second
	var records []AttemptRecord
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)),
		WithTimeouts(timeouts),
		WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
	)

	started := time.Now()
	sink := &syncBuffer{}
	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	elapsed := time.Since(started)
	if err == nil {
		t.Fatal("a reasoning-only stream was reported as success")
	}
	if elapsed < 150*time.Millisecond {
		t.Fatalf("stream failed after %s; the contentless bound did not govern", elapsed)
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("error = %T; want *ExhaustedError", err)
	}
	if exhausted.Deadline {
		t.Fatal("the contentless bound was recorded as a total-call deadline")
	}
	if len(exhausted.Attempted) != 1 {
		t.Fatalf("attempted = %+v; want one named attempt", exhausted.Attempted)
	}
	attempt := exhausted.Attempted[0]
	if attempt.Category != FailureNoContentFromProvider {
		t.Fatalf("category = %q; want %q", attempt.Category, FailureNoContentFromProvider)
	}
	if kind := attempt.failureKind(); kind != StreamFailureNoContentFromProvider {
		t.Fatalf("failure kind = %q; want the reader's %q (never read_failure)", kind, StreamFailureNoContentFromProvider)
	}
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want exactly one", len(records))
	}
	record := records[0]
	if record.Failure != FailureNoContentFromProvider {
		t.Fatalf("record failure = %q; want %q", record.Failure, FailureNoContentFromProvider)
	}
	if record.BytesReceived <= 0 {
		t.Fatal("record carries no bytes_received; the stream did deliver bytes")
	}
	if record.ContentDeltas != 0 {
		t.Fatalf("content_deltas = %d; a reasoning-only stream has none", record.ContentDeltas)
	}
	if record.PromptBytes <= 0 || record.Duration == "" {
		t.Fatalf("record lost the prompt size or duration: %+v", record)
	}
	// The CALLER-VISIBLE row must carry the same measurement as the attempt
	// row, not only the attempt one: a zero content count is what makes the
	// named failure readable, and a row that never measured it would show the
	// same zero for a stream that delivered content.
	errRecord := BuildErrorRecord(err, "req-7961-m7", http.StatusBadGateway, elapsed, StatsFromError(err))
	if errRecord.ContentDelta != 0 {
		t.Fatalf("error record content_deltas = %d; a reasoning-only stream has none", errRecord.ContentDelta)
	}
	if errRecord.BytesReceived <= 0 {
		t.Fatal("error record carries no bytes_received; the stream did deliver bytes")
	}
	// The named reason must be a stable WIRE field, not only message text
	recorder := httptest.NewRecorder()
	if status := writeRoutingErrorTo(recorder, err); status != http.StatusBadGateway {
		t.Fatalf("status = %d; want 502", status)
	}
	var wire struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if unmarshalErr := json.Unmarshal(recorder.Body.Bytes(), &wire); unmarshalErr != nil {
		t.Fatalf("wire body is not JSON: %v (%s)", unmarshalErr, recorder.Body.String())
	}
	if wire.Error.Code != FailureNoContentFromProvider {
		t.Fatalf("wire code = %q; want %q", wire.Error.Code, FailureNoContentFromProvider)
	}
	if record.Deadlines.NoContentProgress != "150ms" {
		t.Fatalf("deadlines.no_content_progress = %q; want the configured 150ms", record.Deadlines.NoContentProgress)
	}
	// The provider delivered a healthy 200 stream: no health penalty.
	if until, cooling := router.CooldownUntil("vercel", "deepseek/deepseek-v4.1-flash-1017"); cooling {
		t.Fatalf("a contentless stream cooled the provider down until %v", until)
	}
	if sink.String() != "" {
		t.Fatalf("held-back framing reached the caller: %q", sink.String())
	}
}

func TestReasoningThenContentStreamStillSucceeds(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"thinking\"}}]}\n\n" +
			"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"}}]}\n\n" +
			"data: [DONE]\n\n"))
	}))
	t.Cleanup(server.Close)

	timeouts := DefaultTimeouts()
	timeouts.NoContentProgress = 150 * time.Millisecond
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)), WithTimeouts(timeouts))
	sink := &syncBuffer{}
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	if err != nil {
		t.Fatalf("a stream that produced content was refused: %v", err)
	}
	if result == nil || result.Written <= 0 || !strings.Contains(sink.String(), "hello") {
		t.Fatalf("content was not delivered: result=%+v sink=%q", result, sink.String())
	}
	if calls.Load() != 1 {
		t.Fatalf("provider calls = %d; want one", calls.Load())
	}
}

// TestNoContentProgressValidation is a VALIDATION/CONSTANT guard only: it pins
// what Timeouts.Validate refuses and what the effective accessor resolves to.
// It says nothing about the TIMER, which is proved behaviourally by
// TestContentlessTimerEndsAPreContentStall and
// TestRealContentlessStreamReachesTheNamedWireCode in
// no_content_behaviour_7961_test.go.
func TestNoContentProgressValidation(t *testing.T) {
	for _, test := range []struct {
		name     string
		bound    time.Duration
		deadline time.Duration
		valid    bool
	}{
		{"unset", 0, DefaultTimeouts().TotalCallDeadline, true},
		{"below deadline", 10 * time.Minute, 30 * time.Minute, true},
		{"equal to deadline", 30 * time.Minute, 30 * time.Minute, false},
		{"above deadline", 40 * time.Minute, 30 * time.Minute, false},
		{"negative", -time.Second, 30 * time.Minute, false},
		// The unchanged default under a shortened total deadline is coherent: the
		// deadline owns the attempt and the bound is inert, so it must not be
		// refused. An explicitly configured value
		// at or beyond the deadline is still refused, above.
		{"the unchanged default under a shorter deadline", DefaultNoContentProgress, 10 * time.Minute, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			timeouts := DefaultTimeouts()
			timeouts.NoContentProgress = test.bound
			timeouts.TotalCallDeadline = test.deadline
			err := timeouts.Validate()
			if test.valid && err != nil {
				t.Fatalf("bound %v/%v refused: %v", test.bound, test.deadline, err)
			}
			if !test.valid && err == nil {
				t.Fatalf("bound %v/%v accepted", test.bound, test.deadline)
			}
		})
	}
	if got := DefaultTimeouts().EffectiveNoContentProgress(); got != DefaultNoContentProgress {
		t.Fatalf("default contentless bound = %v; want %v", got, DefaultNoContentProgress)
	}
	if DefaultTimeouts().TotalCallDeadline > 0 && DefaultNoContentProgress >= DefaultTimeouts().TotalCallDeadline {
		t.Fatalf("the default contentless bound %v is not below the total call deadline %v", DefaultNoContentProgress, DefaultTimeouts().TotalCallDeadline)
	}
}

// TestContentlessBoundDefaultClearsTheMeasuredSuccesses is a CONSTANT guard
// only: it pins the DEFAULT against the measurement that forced it. It cannot
// show the timer fires, so the interval's behaviour is proved at a scaled bound
// by TestContentlessTimerEndsAPreContentStall and
// TestReasoningBeyondTheOldBoundSurvivesInsideTheNewOne (review R2
// M3). The slowest healthy pre-content interval among the calls the issue cites
// is 12m01s (720 s); the plan's first choice of 600 s would have aborted that
// call AND the 10m13s one (review M4).
func TestContentlessBoundDefaultClearsTheMeasuredSuccesses(t *testing.T) {
	const slowestMeasuredSuccess = 12*time.Minute + time.Second
	if DefaultNoContentProgress <= slowestMeasuredSuccess {
		t.Fatalf("default contentless bound = %v; it must clear the measured %v success with margin",
			DefaultNoContentProgress, slowestMeasuredSuccess)
	}
	if DefaultTimeouts().TotalCallDeadline > 0 && DefaultNoContentProgress >= DefaultTimeouts().TotalCallDeadline {
		t.Fatalf("default contentless bound = %v; it must stay below the %v total-call deadline",
			DefaultNoContentProgress, DefaultTimeouts().TotalCallDeadline)
	}
	if got := DefaultTimeouts().EffectiveNoContentProgress(); got != DefaultNoContentProgress {
		t.Fatalf("effective default = %v; want the declared %v", got, DefaultNoContentProgress)
	}
	// A configured value still wins, which is what makes the bound adjustable
	// per role without a code change.
	timeouts := DefaultTimeouts()
	timeouts.NoContentProgress = time.Minute
	if got := timeouts.EffectiveNoContentProgress(); got != time.Minute {
		t.Fatalf("effective configured bound = %v; want the configured 1m", got)
	}
}

// delayedContentServer emits reasoning framing for delay and then, if it is
// still connected, one content delta and [DONE].
func delayedContentServer(t *testing.T, delay time.Duration, calls *atomic.Int32) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		deadline := time.Now().Add(delay)
		for time.Now().Before(deadline) {
			select {
			case <-r.Context().Done():
				return
			default:
			}
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"thinking\"}}]}\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			time.Sleep(20 * time.Millisecond)
		}
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"late but here\"}}]}\n\n")
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// TestContentArrivingLateButWithinTheBoundStillSucceeds proves the bound is the
// CONFIGURED value and that it punishes only a stream that never produces
// content: content arriving at about three quarters of the bound succeeds, and
// the same stream against a bound shorter than the delay fails by name. A
// hardcoded or over-eager bound fails the first subtest.
//
// The 15-minute default itself is pinned by
// TestContentlessBoundDefaultClearsTheMeasuredSuccesses: waiting 12 minutes
// inside a unit test is not affordable, so the shape is proved at a scaled
// bound and the constant against the measurement.
func TestContentArrivingLateButWithinTheBoundStillSucceeds(t *testing.T) {
	const delay = 240 * time.Millisecond
	t.Run("content inside the bound succeeds", func(t *testing.T) {
		t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
		var calls atomic.Int32
		server := delayedContentServer(t, delay, &calls)
		timeouts := DefaultTimeouts()
		timeouts.NoContentProgress = 600 * time.Millisecond
		timeouts.IdleChunk = 10 * time.Second
		timeouts.HeartbeatCeiling = 10 * time.Second
		timeouts.TotalCallDeadline = 30 * time.Second
		router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)), WithTimeouts(timeouts))
		sink := &syncBuffer{}
		result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
		if err != nil {
			t.Fatalf("a stream that produced content inside the bound was refused: %v", err)
		}
		if result == nil || !strings.Contains(sink.String(), "late but here") {
			t.Fatalf("the late content was not delivered: result=%+v sink=%q", result, sink.String())
		}
	})

	t.Run("content after the bound is named, not waited out", func(t *testing.T) {
		t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
		var calls atomic.Int32
		server := delayedContentServer(t, delay, &calls)
		timeouts := DefaultTimeouts()
		timeouts.NoContentProgress = 100 * time.Millisecond
		timeouts.IdleChunk = 10 * time.Second
		timeouts.HeartbeatCeiling = 10 * time.Second
		timeouts.TotalCallDeadline = 30 * time.Second
		router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)), WithTimeouts(timeouts))
		sink := &syncBuffer{}
		_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
		if err == nil {
			t.Fatal("content arriving after the configured bound was accepted")
		}
		var exhausted *ExhaustedError
		if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 1 {
			t.Fatalf("error = %v; want one named attempt", err)
		}
		if exhausted.Attempted[0].Category != FailureNoContentFromProvider {
			t.Fatalf("category = %q; want %q", exhausted.Attempted[0].Category, FailureNoContentFromProvider)
		}
	})
}

// TestContentCommitGateRefusesToCloseACommittedStream is the deterministic UNIT
// half of the race fix: the commit and the expiry take
// the same lock, so a timer that fires as content commits can never close the
// body. It does not prove the READER uses the gate; that is proved behaviourally
// by TestContentlessBoundStopsAtTheFirstContentCommit and by the expiry-ordering
// test, both of which fail if the reader stops consulting it (review R2 M3).
func TestContentCommitGateRefusesToCloseACommittedStream(t *testing.T) {
	var committed contentCommitGate
	closed := false
	committed.commit()
	if committed.expireInactive(time.Second, func() { closed = true }) != 0 {
		t.Fatal("expire reported firing after content had committed")
	}
	if closed {
		t.Fatal("the body was closed after content committed")
	}
	if committed.hasExpired() {
		t.Fatal("expire published an expiration after content had committed")
	}

	var pending contentCommitGate
	if pending.expireInactive(time.Second, func() { closed = true }) != 0 {
		t.Fatal("expire did not fire before any content committed")
	}
	if !closed {
		t.Fatal("the body was not closed when the bound expired pre-content")
	}
	if !pending.hasExpired() {
		t.Fatal("expire closed the body without publishing the expiration fact")
	}
}

// TestContentlessBoundStopsAtTheFirstContentCommit pins the BEHAVIOUR the gate
// exists for: one content delta, then a stall longer than the bound with no
// [DONE]. The attempt must not be classified no_content_from_provider — that
// name belongs to a stream that never produced content — and the body must not
// be closed at the bound, which is what a watchdog that ignores the commit does
func TestContentlessBoundStopsAtTheFirstContentCommit(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	const bound = 100 * time.Millisecond
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial answer\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		// Stall well past the bound WITHOUT a terminator: after content the
		// ordinary idle/EOF boundaries own the attempt, not this bound.
		time.Sleep(2*bound + 150*time.Millisecond)
	}))
	t.Cleanup(server.Close)

	timeouts := DefaultTimeouts()
	timeouts.NoContentProgress = bound
	timeouts.IdleChunk = 10 * time.Second
	timeouts.HeartbeatCeiling = 10 * time.Second
	timeouts.TotalCallDeadline = 30 * time.Second
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)), WithTimeouts(timeouts))

	sink := &syncBuffer{}
	started := time.Now()
	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	elapsed := time.Since(started)
	if err == nil {
		t.Fatal("a truncated stream was reported as success")
	}
	var partial *PartialStreamError
	if !errors.As(err, &partial) {
		t.Fatalf("error = %T (%v); want *PartialStreamError because content was already committed", err, err)
	}
	if partial.Written == 0 {
		t.Fatal("the partial stream reports no delivered bytes")
	}
	if elapsed < 2*bound {
		t.Fatalf("the stream ended after %s; the contentless bound closed a stream that had already committed", elapsed)
	}
	if kind := partial.Attempt.failureKind(); kind == StreamFailureNoContentFromProvider {
		t.Fatalf("failure kind = %q; a stream that produced content must never be named contentless", kind)
	}
	if !strings.Contains(sink.String(), "partial answer") {
		t.Fatalf("the committed content was not delivered: %q", sink.String())
	}
}

// TestContentDeltasCountsEveryDeliveredDelta pins the POSITIVE measurement:
// content_deltas must equal the number of content-bearing deltas the stream
// carried, not merely read zero on a failed one. A counter that is never
// incremented satisfies every negative assertion in this file, so removing the
// increment at the reader must fail here.
func TestContentDeltasCountsEveryDeliveredDelta(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	const want = 3
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, word := range []string{"one", "two", "three"} {
			_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":%q}}]}\n\n", word)
		}
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n")
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(server.Close)

	var records []AttemptRecord
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)),
		WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
	)
	sink := &syncBuffer{}
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	if err != nil {
		t.Fatalf("a content-bearing stream failed: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want exactly one", len(records))
	}
	if got := records[0].ContentDeltas; got != want {
		t.Fatalf("attempt record content_deltas = %d; want %d", got, want)
	}
	if result == nil || result.Stats.ContentDeltas != want {
		t.Fatalf("result stats content_deltas = %+v; want %d", result, want)
	}
	if !strings.Contains(sink.String(), "three") {
		t.Fatalf("the stream's content was not delivered: %q", sink.String())
	}
}

// TestExhaustionWireCodeNamesTheNoContentFailureAlone is a WIRE-MAPPING TABLE
// only: it builds ExhaustedError values directly to pin WHEN the named code
// applies. The path from a REAL stream to that wire response is proved by
// TestRealContentlessStreamReachesTheNamedWireCode in
// no_content_behaviour_7961_test.go.
//
// Every attempt that ran ended contentless and nothing was skipped. A
// mixed exhaustion keeps the generic code, because one provider that never
// produced content does not explain a call that also failed to connect, and a
// skipped profile was never asked.
func TestExhaustionWireCodeNamesTheNoContentFailureAlone(t *testing.T) {
	contentless := AttemptError{Provider: "vercel", Profile: "p", Category: FailureNoContentFromProvider, Message: "no content"}
	transport := AttemptError{Provider: "openrouter", Profile: "p", Category: FailureNetwork, Message: "connection reset"}
	for _, test := range []struct {
		name      string
		exhausted *ExhaustedError
		wantCode  string
	}{
		{
			name:      "one contentless attempt",
			exhausted: &ExhaustedError{Agent: "orchestrator", Attempted: []AttemptError{contentless}},
			wantCode:  FailureNoContentFromProvider,
		},
		{
			name:      "every attempt contentless",
			exhausted: &ExhaustedError{Agent: "orchestrator", Attempted: []AttemptError{contentless, contentless}},
			wantCode:  FailureNoContentFromProvider,
		},
		{
			name:      "mixed with a transport failure",
			exhausted: &ExhaustedError{Agent: "orchestrator", Attempted: []AttemptError{contentless, transport}},
			wantCode:  "all_providers_failed",
		},
		{
			name: "a skipped profile was never asked",
			exhausted: &ExhaustedError{Agent: "orchestrator", Attempted: []AttemptError{contentless},
				Skipped: []SkippedChoice{{Provider: "x", Reason: "cooling down"}}},
			wantCode: "all_providers_failed",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			writeRoutingErrorTo(recorder, test.exhausted)
			var wire struct {
				Error struct {
					Code string `json:"code"`
				} `json:"error"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &wire); err != nil {
				t.Fatalf("wire body is not JSON: %v (%s)", err, recorder.Body.String())
			}
			if wire.Error.Code != test.wantCode {
				t.Fatalf("wire code = %q; want %q", wire.Error.Code, test.wantCode)
			}
		})
	}
}
