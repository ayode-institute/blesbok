// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// the contentless bound and its wire
// result must be proved BEHAVIOURALLY.
//
// The default-bound accessor tests and the synthetic wire-code table cannot show
// that a real pre-content stall is ended by the TIMER or that a real stream
// reaches the named wire response. Each test here fails if the timer is removed
// or if the wire mapping is removed, and each names that mutation.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// errStallCapReached is the read error a stall body reports when the hard cap
// expires, which can only happen if nothing closed the body. It is deliberately
// NOT io.EOF so the reader classifies it as a transport read failure.
var errStallCapReached = errors.New("stall body cap reached: the contentless timer never closed it")

// hardStallBody blocks Read until Close is called, with a hard cap after which
// it reports a distinctive transport error. The cap is the failure mode of the
// timer-removal mutation, not a normal path.
type hardStallBody struct {
	closed chan struct{}
	once   sync.Once
	cap    time.Duration
}

func (b *hardStallBody) Read([]byte) (int, error) {
	select {
	case <-b.closed:
		return 0, io.ErrUnexpectedEOF
	case <-time.After(b.cap):
		return 0, errStallCapReached
	}
}

func (b *hardStallBody) Close() error {
	b.once.Do(func() { close(b.closed) })
	return nil
}

// TestContentlessTimerEndsAPreContentStall proves the TIMER itself ends a stall,
// at the configured bound rather than at some other boundary. MUTATION KILLED:
// deleting the noContent timer case leaves the body unclosed, so the read
// returns errStallCapReached after the 2 s cap and the attempt is classified
// read_failure — the elapsed check and the kind check both fail.
func TestContentlessTimerEndsAPreContentStall(t *testing.T) {
	body := &hardStallBody{closed: make(chan struct{}), cap: 2 * time.Second}
	const bound = 50 * time.Millisecond
	timeouts := Timeouts{
		IdleChunk:         time.Hour, // the idle watchdog cannot explain this end
		HeartbeatCeiling:  time.Hour,
		TotalCallDeadline: time.Hour,
		NoContentProgress: bound,
	}

	started := time.Now()
	written, err := copyUpstreamStream(body, io.Discard, nil, timeouts, nil, ResolvedProfile{})
	elapsed := time.Since(started)
	if written != 0 {
		t.Fatalf("written = %d; a contentless stall delivers nothing", written)
	}
	var streamErr *StreamReadError
	if !errors.As(err, &streamErr) {
		t.Fatalf("error = %T (%v) after %s; want *StreamReadError", err, err, elapsed)
	}
	if streamErr.Kind != StreamFailureNoContentFromProvider {
		t.Fatalf("kind = %q after %s (cause %v); want %q — the bound did not end the stall",
			streamErr.Kind, elapsed, streamErr.Cause, StreamFailureNoContentFromProvider)
	}
	if streamErr.NoContentCause != NoContentCauseTimer {
		t.Fatalf("cause = %q; OUR bound ended this stall, want %q (Dispatcher directive 3192)",
			streamErr.NoContentCause, NoContentCauseTimer)
	}
	if elapsed >= time.Second {
		t.Fatalf("the stall ended after %s; the configured %s contentless bound did not govern", elapsed, bound)
	}
}

// quietReasoningUpstream emits one reasoning frame and then holds the stream
// open, sending nothing further, until the client goes away.
func quietReasoningUpstream(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"still thinking\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)
	return server
}

// TestRealContentlessStreamReachesTheNamedWireCode drives a REAL stream through
// the router to the caller-visible wire response and checks the measured fields
// on the way. MUTATION KILLED: removing the FailureNoContentFromProvider case
// from noContentExplainsExhaustion returns the generic all_providers_failed code
// and fails the wire assertion; removing the timer makes the 2 s total-call
// deadline end the run first, which fails the elapsed and kind assertions.
func TestRealContentlessStreamReachesTheNamedWireCode(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	const model = "deepseek/deepseek-v4.1-flash-1017"
	server := quietReasoningUpstream(t)

	timeouts := DefaultTimeouts()
	timeouts.NoContentProgress = 40 * time.Millisecond
	timeouts.IdleChunk = 10 * time.Second
	timeouts.HeartbeatCeiling = 10 * time.Second
	// Below the contentless timer on purpose: with the timer removed, the total
	// deadline ends the call in about two seconds and the test fails rather
	// than hanging.
	timeouts.TotalCallDeadline = 2 * time.Second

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
		t.Fatal("a contentless stream was reported as success")
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 1 {
		t.Fatalf("error = %v; want one named attempt", err)
	}
	if exhausted.Deadline {
		t.Fatalf("the attempt was ended by the total-call deadline after %s, not by the contentless bound", elapsed)
	}
	attempt := exhausted.Attempted[0]
	if attempt.Category != FailureNoContentFromProvider {
		t.Fatalf("category = %q after %s; want %q", attempt.Category, elapsed, FailureNoContentFromProvider)
	}
	if kind := attempt.failureKind(); kind != StreamFailureNoContentFromProvider {
		t.Fatalf("failure kind = %q; want %q", kind, StreamFailureNoContentFromProvider)
	}
	if elapsed >= timeouts.TotalCallDeadline {
		t.Fatalf("the call ended after %s; the contentless bound did not end it", elapsed)
	}
	// Measured fields: the stream DID deliver bytes (framing), produced ZERO
	// content, and the prompt it was measured against is present.
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want exactly one", len(records))
	}
	record := records[0]
	if record.BytesReceived <= 0 {
		t.Fatal("record carries no bytes_received; the stream delivered framing")
	}
	if record.ContentDeltas != 0 {
		t.Fatalf("content_deltas = %d; a reasoning-only stream has none", record.ContentDeltas)
	}
	if record.PromptBytes <= 0 || record.PromptTokensEstimate <= 0 {
		t.Fatalf("record lost the prompt measurement: %+v", record)
	}
	if record.Deadlines.NoContentProgress != "40ms" {
		t.Fatalf("deadlines.no_content_progress = %q; want the configured 40ms", record.Deadlines.NoContentProgress)
	}
	// The caller-visible wire result names the same cause.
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
	// No health penalty: the provider delivered a healthy 200 stream.
	if until, cooling := router.CooldownUntil("vercel", model); cooling {
		t.Fatalf("a contentless stream cooled the provider down until %v", until)
	}
}

// TestReasoningBeyondTheOldBoundSurvivesInsideTheNewOne is the SCALED replica of
// the interval that forced the 900 s default: the slowest measured healthy call
// was contentless for 12m01s (720 s), which is ABOVE the plan's first-choice
// 600 s bound and BELOW the 900 s default now in force. At 1 ms per second the
// replica stalls for 720 ms, is refused at a 600 ms bound and succeeds at a
// 900 ms bound — so it fails if a 600 s-style bound is restored, and it fails if
// the timer is removed (the stalled stream then delivers its content and the
// refusal assertion fails). The 15-minute default's own 3-minute margin over the
// 12m01s measurement is named as residual risk in the runtime constants; 12 real
// minutes cannot be waited out in a unit test, which is why the shape is proved
// here and the constant against the measurement.
func TestReasoningBeyondTheOldBoundSurvivesInsideTheNewOne(t *testing.T) {
	const delay = 720 * time.Millisecond
	for _, test := range []struct {
		name     string
		bound    time.Duration
		admitted bool
	}{
		{"the plan's superseded 600 s bound (600 ms scaled)", 600 * time.Millisecond, false},
		{"the 900 s default in force (900 ms scaled)", 900 * time.Millisecond, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
			var calls atomic.Int32
			server := delayedContentServer(t, delay, &calls)
			timeouts := DefaultTimeouts()
			timeouts.NoContentProgress = test.bound
			timeouts.IdleChunk = 10 * time.Second
			timeouts.HeartbeatCeiling = 10 * time.Second
			timeouts.TotalCallDeadline = 10 * time.Second
			router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)), WithTimeouts(timeouts))
			sink := &syncBuffer{}
			_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
			if test.admitted {
				if err != nil {
					t.Fatalf("content arriving %s into a %s bound was refused: %v", delay, test.bound, err)
				}
				if !strings.Contains(sink.String(), "late but here") {
					t.Fatalf("the delivered content reached no caller: %q", sink.String())
				}
				return
			}
			if err == nil {
				t.Fatalf("content arriving %s into a %s bound was admitted; the bound is not enforced", delay, test.bound)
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
}
