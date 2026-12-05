// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// the no-content outcome carries an
// explicit CAUSE, and the cooldown branches on it.
//
// The external category stays `no_content_from_provider` for every
// response-established pre-content outcome, but the category cannot decide
// provider health: a socket that failed on an established stream IS evidence
// about the provider's transport (30-second network cooldown), while our own
// NoContentProgress bound expiring is evidence of nothing (cooldown-exempt). The
// cause is recorded at the boundary, carried onto the attempt record as
// `no_content_cause`, and read by applyCooldown — never inferred from a message.
//
// Every test below names the mutation it kills.

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"syscall"
	"testing"
	"time"
)

// assertProviderNetworkCooldown proves the EXISTING 30-second network block is
// the one armed: provider-wide (model "") and about 30 seconds out. A cooldown
// the assertion cannot tell from a different duration or scope would not prove
// the directive's ruling.
func assertProviderNetworkCooldown(t *testing.T, router *Router, provider string) {
	t.Helper()
	until, cooling := router.CooldownUntil(provider, "")
	if !cooling {
		t.Fatalf("provider %q has no cooldown; a transport-caused no-content failure must arm one", provider)
	}
	remaining := time.Until(until)
	if remaining < 25*time.Second || remaining > 31*time.Second {
		t.Fatalf("cooldown remaining = %s; want the existing ~30s network block", remaining)
	}
}

// TestTimerExpiryRecordsCauseTimerAndStaysCooldownExempt is ruling 2 through the
// real router: the contentless bound — not the provider — ends a healthy stream,
// so the cause is `timer` and there is NO health penalty.
// MUTATION KILLED: recording the transport cause on the timer branch (or
// applying a cooldown for both causes) fails the cause or cooldown assertion.
func TestTimerExpiryRecordsCauseTimerAndStaysCooldownExempt(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	server := quietReasoningUpstream(t)

	timeouts := DefaultTimeouts()
	timeouts.NoContentProgress = 40 * time.Millisecond
	timeouts.IdleChunk = 10 * time.Second
	timeouts.HeartbeatCeiling = 10 * time.Second
	timeouts.TotalCallDeadline = 2 * time.Second
	var records []AttemptRecord
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)),
		WithTimeouts(timeouts),
		WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
	)

	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err == nil {
		t.Fatal("a contentless stream was reported as success")
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 1 {
		t.Fatalf("error = %v; want one named attempt", err)
	}
	attempt := exhausted.Attempted[0]
	if attempt.Category != FailureNoContentFromProvider {
		t.Fatalf("category = %q; want %q", attempt.Category, FailureNoContentFromProvider)
	}
	if attempt.NoContentCause != NoContentCauseTimer {
		t.Fatalf("cause = %q; want %q — our own bound ended this stream", attempt.NoContentCause, NoContentCauseTimer)
	}
	if len(records) != 1 || records[0].NoContentCause != NoContentCauseTimer {
		t.Fatalf("records = %+v; want one row carrying no_content_cause=%q", records, NoContentCauseTimer)
	}
	if until, cooling := router.CooldownUntil("vercel", ""); cooling {
		t.Fatalf("a timer-ended healthy stream cooled the provider down until %v", until)
	}
}

// emptyCompletionServer completes a stream cleanly with [DONE] and no content at
// all: the shape ruling 3 names.
func emptyCompletionServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = w.Write([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		if flusher != nil {
			flusher.Flush()
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// TestHealthyContentlessCompletionKeepsItsCleanCategoryAndNoCooldown is ruling 3:
// a NORMALLY COMPLETED stream that produced no content is unchanged — the
// existing clean-completion category, no cause fact, and no health penalty.
// MUTATION KILLED: routing a clean empty completion into the no-content category
// (or arming any cooldown for it) fails a category or cooldown assertion.
func TestHealthyContentlessCompletionKeepsItsCleanCategoryAndNoCooldown(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	server := emptyCompletionServer(t)
	timeouts := DefaultTimeouts()
	timeouts.NoContentProgress = time.Hour
	timeouts.IdleChunk = 10 * time.Second
	timeouts.HeartbeatCeiling = 10 * time.Second
	timeouts.TotalCallDeadline = 10 * time.Second
	var records []AttemptRecord
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)),
		WithTimeouts(timeouts),
		WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
	)

	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err == nil {
		t.Fatal("an empty completion was reported as success")
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 1 {
		t.Fatalf("error = %v; want one named attempt", err)
	}
	attempt := exhausted.Attempted[0]
	if attempt.Category != FailureEmptyCompletion {
		t.Fatalf("category = %q; want the existing clean-completion %q", attempt.Category, FailureEmptyCompletion)
	}
	if attempt.NoContentCause != "" {
		t.Fatalf("cause = %q; a clean completion has no no-content cause", attempt.NoContentCause)
	}
	if len(records) != 1 || records[0].NoContentCause != "" {
		t.Fatalf("records = %+v; a clean completion must not carry no_content_cause", records)
	}
	if until, cooling := router.CooldownUntil("vercel", ""); cooling {
		t.Fatalf("a clean empty completion cooled the provider down until %v", until)
	}
}

// TestCancelledCallerCannotSuppressATransportNoContentCooldown is ruling 5 in the
// deterministic form. The cause the READER produces for an established-stream
// reset is fed, with a canceled parent context, into the router's own cooldown
// path: the cancellation must neither be recorded as the terminating cause
// (`upstream_fault`, not `cancellation_terminating`) nor suppress the network
// cooldown. The ordering of a real race cannot be forced in a hermetic test, but
// the DECISION it produces can be: this is the same facts/vale pair the router
// builds at the call site.
// MUTATION KILLED: exempting the no-content category from the cancellation check,
// or classifying the reset as a non-transport cause, fails the causation or
// cooldown assertion.
func TestCancelledCallerCannotSuppressATransportNoContentCooldown(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	reset := &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	body := &framedThenErrorBody{frames: framingThenErrorFrames(), err: reset}
	timeouts := Timeouts{
		IdleChunk:         time.Hour,
		HeartbeatCeiling:  time.Hour,
		TotalCallDeadline: time.Hour,
		NoContentProgress: time.Hour,
	}
	// The genuine reader outcome for this boundary, not a hand-built stand-in.
	_, streamErrValue := copyUpstreamStream(body, io.Discard, nil, timeouts, nil, ResolvedProfile{})
	var streamErr *StreamReadError
	if !errors.As(streamErrValue, &streamErr) {
		t.Fatalf("reader error = %T (%v); want *StreamReadError", streamErrValue, streamErrValue)
	}
	if streamErr.Kind != StreamFailureNoContentFromProvider || streamErr.NoContentCause != NoContentCauseTransport {
		t.Fatalf("reader outcome = kind %q cause %q; want %q/%q",
			streamErr.Kind, streamErr.NoContentCause, StreamFailureNoContentFromProvider, NoContentCauseTransport)
	}

	profile := ResolvedProfile{Provider: "vercel", Profile: "primary", ModelID: "deepseek/deepseek-v4.1-flash-1017"}
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, "http://127.0.0.1:1")))
	attempt := AttemptError{
		Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID,
		Category: FailureNoContentFromProvider, Status: http.StatusOK, ResponseHeaders: true,
		Message: streamErr.Error(), origin: streamErr.Kind, cause: streamErr,
		NoContentCause: streamErr.NoContentCause,
	}
	facts := attemptFacts{
		Profile: profile, Outcome: "fallback", Failure: FailureNoContentFromProvider,
		FailureCause: streamErr, NoContentCause: streamErr.NoContentCause,
		ParentState: ContextState{State: "canceled"}, AttemptState: ContextState{State: "canceled"},
		CooldownDecided: true,
	}

	if got := cancellationCausationOf(facts); got != CancellationCausationUpstreamFault {
		t.Fatalf("cancellation causation = %q; an established-stream reset is an upstream fault, not the caller's termination", got)
	}
	router.applyCooldown(profile, attempt, facts)
	assertProviderNetworkCooldown(t, router, profile.Provider)
}

// TestPreHeaderNetworkFailureKeepsItsCategoryAndCooldown is ruling 4's control at
// the level the directive is about: the COOLDOWN DECISION. A pre-header network
// failure stays the `network` category, carries NO no-content cause, and keeps
// its existing 30-second provider-wide cooldown — the new branch must not reach
// back into a request that never received response headers.
//
// It is a decision-level control because the live pre-header path does not
// record `network` today: `attempt()` cancels the attempt context BEFORE testing
// it, so every immediate transport failure is recorded as
// `timeout`/`first_byte_timeout` (pre-existing, unrelated to this directive, and
// deliberately NOT changed here — Directive 3192 says the pre-header class keeps
// its existing classification). The behavioural half of this ruling is
// `TestFailureBeforeResponseHeadersIsNotNoContent` (the live pre-header class is
// not renamed, and keeps its 30-second cooldown) plus
// `TestGenuineUpstreamNetworkFailureStillSetsCooldown` (a real 30-second
// provider-wide block after a genuine pre-header fault).
// MUTATION KILLED: giving every attempt a no-content cause, or exempting the
// network category from its cooldown.
func TestPreHeaderNetworkFailureKeepsItsCategoryAndCooldown(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	profile := ResolvedProfile{Provider: "vercel", Profile: "primary", ModelID: "deepseek/deepseek-v4.1-flash-1017"}
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, "http://127.0.0.1:1")))

	cause := &url.Error{Op: "Post", URL: "https://ai-gateway.vercel.sh/v1/chat/completions", Err: syscall.ECONNRESET}
	attempt := AttemptError{
		Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID,
		Category: FailureNetwork, Message: "upstream transport failed", origin: "transport", cause: cause,
	}
	facts := attemptFacts{
		Profile: profile, Outcome: "fallback", Failure: FailureNetwork, FailureCause: cause,
		ParentState: ContextState{State: "active"}, CooldownDecided: true,
	}
	router.applyCooldown(profile, attempt, facts)

	if attempt.NoContentCause != "" || facts.NoContentCause != "" {
		t.Fatalf("pre-header failure carries no_content_cause=%q/%q; only a response-established outcome may carry one",
			attempt.NoContentCause, facts.NoContentCause)
	}
	assertProviderNetworkCooldown(t, router, profile.Provider)
}

// TestOnlyTheNoContentKindCarriesACause guards the closed set's boundary: an idle
// watchdog expiry closes the body too, but it is NOT a no-content outcome and
// must not acquire a cause the cooldown would then read.
// MUTATION KILLED: stamping a cause on every stream failure.
func TestOnlyTheNoContentKindCarriesACause(t *testing.T) {
	body := &hardStallBody{closed: make(chan struct{}), cap: 2 * time.Second}
	timeouts := Timeouts{
		IdleChunk:         50 * time.Millisecond, // the watchdog owns this end
		HeartbeatCeiling:  time.Hour,
		TotalCallDeadline: time.Hour,
		NoContentProgress: time.Hour,
	}
	_, err := copyUpstreamStream(body, io.Discard, nil, timeouts, nil, ResolvedProfile{})
	var streamErr *StreamReadError
	if !errors.As(err, &streamErr) {
		t.Fatalf("error = %T (%v); want *StreamReadError", err, err)
	}
	if streamErr.Kind != StreamFailureIdleWatchdog {
		t.Fatalf("kind = %q; want %q", streamErr.Kind, StreamFailureIdleWatchdog)
	}
	if streamErr.NoContentCause != "" {
		t.Fatalf("idle-watchdog cause = %q; only a no-content outcome carries one", streamErr.NoContentCause)
	}
	if got := StreamNoContentCause(err); got != "" {
		t.Fatalf("StreamNoContentCause = %q; only a no-content outcome carries one", got)
	}
}
