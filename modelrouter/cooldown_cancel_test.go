// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// ----------------------------------------------------------------------------
// a CALLER cancellation must not penalise provider health.
//
// Measured on the 16 MiB validation run: one stream buffered 2,175,518 bytes
// over 4m59.999497342s, terminated as `read_failure / context_canceled /
// parent_context=canceled / deltas=0`, both providers were cooled, and the next
// FOUR requests were answered with zero attempts. The caller's own 300 s client
// timeout was penalising provider health.
//
// The exemption reads the RECORDED termination facts — parent_context.state
// AND error.type — never a message string, because the two terminations below
// produce the SAME caller-facing text. A canceled parent is only the first
// half: the terminating error must BE the cancellation, so an independent
// provider fault that races the caller's cancellation keeps its cooldown
// It is deliberately independent of the earlier fix's local
// pre-content buffer-overflow exemption: neither predicate may cover the other.
// ----------------------------------------------------------------------------

const (
	cooldownTestProvider     = "vercel"
	cooldownTestProviderHost = "ai-gateway.vercel.sh"
	cooldownTestModel        = "deepseek/deepseek-v4.1-flash-1017"
	cooldownTestFallback     = "openrouter"
	cooldownTestFallbackHost = "openrouter.ai"
)

// callerCancelBody is the shape a CALLER walking away produces at the stream
// read boundary: the upstream is still open (nothing failed upstream), the
// attempt's context is cancelled, and the parked read then reports the context
// error. It is deterministic where a real 300 s client timeout is not.
type callerCancelBody struct {
	ctx context.Context
	// prefix is delivered before the read parks. An EMPTY prefix reproduces the
	// measured zero-delta case (bytes held back, deltas=0); a content delta in
	// it reproduces the already-committed case.
	prefix []byte
	// notify is called ONCE, after the prefix has been handed to the reader and
	// the read has parked on the context, so a test can cancel at exactly the
	// instant the measured attempt was terminated.
	notify   func()
	notifyMe sync.Once
}

func (b *callerCancelBody) Read(p []byte) (int, error) {
	if len(b.prefix) > 0 {
		n := copy(p, b.prefix)
		b.prefix = b.prefix[n:]
		return n, nil
	}
	b.notifyMe.Do(func() {
		if b.notify != nil {
			b.notify()
		}
	})
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *callerCancelBody) Close() error { return nil }

// cancelAwareTransport answers every request with a 200 SSE response keyed by
// upstream host. The FIRST request to a host may deliver `firstPrefix` and then
// park until the caller goes away; every later request gets a complete stream,
// which is what proves the provider is attempted again (case 3).
type cancelAwareTransport struct {
	mu          sync.Mutex
	attempts    map[string]int
	firstPrefix map[string]string
	parked      chan struct{}
	parkOnce    sync.Once
	complete    string
}

func newCancelAwareTransport(firstPrefix map[string]string) *cancelAwareTransport {
	return &cancelAwareTransport{
		attempts:    map[string]int{},
		firstPrefix: firstPrefix,
		parked:      make(chan struct{}),
		complete:    "data: {\"id\":\"chatcmpl-7738\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"recovered\"}}]}\n\ndata: [DONE]\n\n",
	}
}

func (t *cancelAwareTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	host := request.URL.Host
	t.mu.Lock()
	t.attempts[host]++
	attempt := t.attempts[host]
	prefix := t.firstPrefix[host]
	t.mu.Unlock()

	var body io.ReadCloser
	if attempt == 1 {
		body = &callerCancelBody{
			ctx: request.Context(), prefix: []byte(prefix),
			notify: func() { t.parkOnce.Do(func() { close(t.parked) }) },
		}
	} else {
		body = io.NopCloser(strings.NewReader(t.complete))
	}
	return &http.Response{
		Status: "200 OK", StatusCode: http.StatusOK,
		Header:        http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:          body,
		ContentLength: -1,
		Request:       request,
	}, nil
}

func (t *cancelAwareTransport) attemptCount(host string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.attempts[host]
}

// cancelCooldownRouter builds the two-provider fixture over the talking
// transport, recording every attempt to a trace directory.
func cancelCooldownRouter(t *testing.T, transport *cancelAwareTransport, options ...RouterOption) (*Router, string) {
	t.Helper()
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	recorder, dir := attemptTrace(t)
	all := append([]RouterOption{
		WithHTTPClient(&http.Client{Transport: transport}),
		WithAttemptRecorder(recorder.AppendAttemptRecord),
	}, options...)
	return NewRouter(mustParse(t, testConfigJSON), all...), dir
}

// waitParked blocks until the first attempt's read has parked on the caller's
// context, so the cancellation below lands mid-attempt rather than before it.
func waitParked(t *testing.T, transport *cancelAwareTransport) {
	t.Helper()
	select {
	case <-transport.parked:
	case <-time.After(5 * time.Second):
		t.Fatal("the attempt never parked on the caller context")
	}
}

// assertNoCooldown proves the provider kept its health: neither the
// provider-wide scope nor the model scope is cooling, for BOTH providers, so a
// following request still attempts them.
func assertNoCooldown(t *testing.T, router *Router) {
	t.Helper()
	for _, provider := range []string{cooldownTestProvider, cooldownTestFallback} {
		if until, cooling := router.CooldownUntil(provider, ""); cooling {
			t.Fatalf("%s was cooled down until %s by a caller cancellation; provider health must be untouched (issue #7738)", provider, until.UTC().Format(time.RFC3339))
		}
		if until, cooling := router.CooldownUntil(provider, cooldownTestModel); cooling {
			t.Fatalf("%s/%s was cooled down until %s by a caller cancellation (issue #7738)", provider, cooldownTestModel, until.UTC().Format(time.RFC3339))
		}
	}
}

// TestCallerCancellationSetsNoProviderCooldown is case 1: the measured shape —
// a caller-cancelled attempt with zero content deltas must set NO provider
// cooldown, and the record must carry the termination fact the decision read.
func TestCallerCancellationSetsNoProviderCooldown(t *testing.T) {
	transport := newCancelAwareTransport(map[string]string{cooldownTestProviderHost: ""})
	router, dir := cancelCooldownRouter(t, transport)

	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	sink := &syncBuffer{}
	go func() {
		_, err := router.ExecuteStream(ctx, "orchestrator", streamBody(), nil, sink, nil)
		errs <- err
	}()
	waitParked(t, transport)
	cancel()

	var err error
	select {
	case err = <-errs:
	case <-time.After(10 * time.Second):
		t.Fatal("a caller cancellation did not end the call")
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("error = %v; want the caller-cancelled call refused", err)
	}
	if sink.String() != "" {
		t.Fatalf("a zero-delta attempt wrote %q to the caller", sink.String())
	}

	// The decision MUST read this fact: the record has to say the caller left.
	records := readAttemptRecords(t, dir)
	if len(records) == 0 {
		t.Fatal("no attempt record was written")
	}
	if records[0].Provider != cooldownTestProvider {
		t.Fatalf("first attempt provider = %q; want the configured first choice", records[0].Provider)
	}
	if records[0].ParentContext.State != "canceled" {
		t.Fatalf("parent_context.state = %q; the exemption reads the recorded termination fact, so this record cannot prove the caller left (err=%q)",
			records[0].ParentContext.State, records[0].ParentContext.Err)
	}
	if records[0].ContentDeltas != 0 || records[0].BytesWritten != 0 {
		t.Fatalf("attempt delivered content deltas=%d bytes=%d; the measured case is the zero-delta one",
			records[0].ContentDeltas, records[0].BytesWritten)
	}
	// Case 1 of the ordering contract: no upstream fault was recorded, so the
	// recorded verdict names the cancellation as the terminating cause — the
	// SAME verdict the cooldown decision read.
	if records[0].CancellationCausation != CancellationCausationTerminating {
		t.Fatalf("cancellation_causation = %q; want %q for a cancellation with no recorded upstream fault (record = %+v)",
			records[0].CancellationCausation, CancellationCausationTerminating, records[0])
	}
	// The caller-facing text is the same generic shape as a genuine transport
	// fault; only the recorded fact separates them.
	if exhausted.Attempted[0].Message != "upstream stream read failed" {
		t.Fatalf("attempt message = %q; want the generic caller-facing text", exhausted.Attempted[0].Message)
	}

	assertNoCooldown(t, router)
}

// TestProviderIsAttemptedAgainAfterCallerCancellation is case 3: the next
// request must ATTEMPT the same provider — a zero-attempt 502 after a caller
// cancellation is the failure this issue exists to remove.
func TestProviderIsAttemptedAgainAfterCallerCancellation(t *testing.T) {
	transport := newCancelAwareTransport(map[string]string{cooldownTestProviderHost: ""})
	router, _ := cancelCooldownRouter(t, transport)

	ctx, cancel := context.WithCancel(context.Background())
	firstErrs := make(chan error, 1)
	go func() {
		_, err := router.ExecuteStream(ctx, "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
		firstErrs <- err
	}()
	waitParked(t, transport)
	cancel()
	select {
	case <-firstErrs:
	case <-time.After(10 * time.Second):
		t.Fatal("a caller cancellation did not end the call")
	}

	if attempts := transport.attemptCount(cooldownTestProviderHost); attempts != 1 {
		t.Fatalf("%s requests after the cancellation = %d; want exactly the cancelled one", cooldownTestProvider, attempts)
	}

	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err != nil {
		t.Fatalf("the request after a caller cancellation: %v; the provider must not be skipped", err)
	}
	if result.Meta.Provider != cooldownTestProvider || result.Meta.Attempts != 1 || result.Meta.Fallback {
		t.Fatalf("result = %#v; want the same provider attempted and reached on the first attempt", result.Meta)
	}
	if attempts := transport.attemptCount(cooldownTestProviderHost); attempts != 2 {
		t.Fatalf("%s requests = %d; want the cancelled attempt plus THIS attempt (a cooled provider would be 1)", cooldownTestProvider, attempts)
	}
	if attempts := transport.attemptCount(cooldownTestFallbackHost); attempts != 0 {
		t.Fatalf("%s requests = %d; the provider must be reached without falling back", cooldownTestFallback, attempts)
	}
}

// TestGenuineUpstreamNetworkFailureStillSetsCooldown is case 2, the NEGATIVE
// CONTROL: the exemption must not be a blanket removal. A real transport
// failure with the caller still present keeps cooling the provider down.
func TestGenuineUpstreamNetworkFailureStillSetsCooldown(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	now := time.Date(2026, 11, 5, 22, 0, 0, 0, time.UTC)
	// A PRE-HEADER transport fault: review 3171 H1 a
	// response-established pre-content read error is named
	// no_content_from_provider, so the network category (and its cooldown) is
	// exercised by the failure class that still owns it — the request that never
	// received response headers.
	transport := &preHeaderFailureTransport{failures: map[string]error{
		"ai-gateway.vercel.sh": diagnosticConnectionReset(),
		"openrouter.ai":        diagnosticConnectionReset(),
	}}
	recorder, dir := attemptTrace(t)
	router := NewRouter(
		mustParse(t, testConfigJSON),
		WithHTTPClient(&http.Client{Transport: transport}),
		WithAttemptRecorder(recorder.AppendAttemptRecord),
		WithClock(func() time.Time { return now }),
	)

	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 2 {
		t.Fatalf("error = %v; want both providers attempted", err)
	}
	records := readAttemptRecords(t, dir)
	if len(records) != 2 {
		t.Fatalf("attempt records = %d; want one per attempt", len(records))
	}
	// The caller never left: parent_context is ACTIVE, which is the fact that
	// separates this control from the exempted case.
	for index, record := range records {
		if record.ParentContext.State != "active" {
			t.Fatalf("attempt %d parent_context.state = %q; this control must hold the caller present", index+1, record.ParentContext.State)
		}
	}

	for _, provider := range []string{cooldownTestProvider, cooldownTestFallback} {
		until, cooling := router.CooldownUntil(provider, "")
		if !cooling {
			t.Fatalf("%s was NOT cooled down after a genuine upstream network failure; the exemption has become a blanket removal (issue #7738)", provider)
		}
		if until.Sub(now) != 30*time.Second {
			t.Fatalf("%s cooldown = %s; want the unchanged 30 s network-failure cooldown", provider, until.Sub(now))
		}
	}
}

// TestCallerCancelledCommittedStreamKeepsNoReplay is case 4: an attempt that
// had ALREADY delivered content keeps the existing no-replay rule — the caller
// gets the partial stream error, no second provider is contacted, no delta is
// replayed — and the cancellation still sets no cooldown.
func TestCallerCancelledCommittedStreamKeepsNoReplay(t *testing.T) {
	const content = "committed-before-cancel"
	prefix := "data: {\"id\":\"chatcmpl-7738\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + content + "\"}}]}\n\n"
	transport := newCancelAwareTransport(map[string]string{cooldownTestProviderHost: prefix})
	router, _ := cancelCooldownRouter(t, transport)

	ctx, cancel := context.WithCancel(context.Background())
	sink := &syncBuffer{}
	errs := make(chan error, 1)
	go func() {
		_, err := router.ExecuteStream(ctx, "orchestrator", streamBody(), nil, sink, nil)
		errs <- err
	}()
	waitParked(t, transport)
	cancel()

	var err error
	select {
	case err = <-errs:
	case <-time.After(10 * time.Second):
		t.Fatal("a caller cancellation after committed content did not end the call")
	}
	var partial *PartialStreamError
	if !errors.As(err, &partial) {
		t.Fatalf("error = %v; want the partial-stream error for an already-committed stream", err)
	}
	if partial.Written == 0 {
		t.Fatal("partial stream reported zero bytes written after content was committed")
	}
	// The existing no-replay rule: the committed delta reaches the caller ONCE
	// and no second provider is contacted.
	if got := strings.Count(sink.String(), content); got != 1 {
		t.Fatalf("the committed delta appears %d times in the caller's stream; want exactly once (no replay)", got)
	}
	if attempts := transport.attemptCount(cooldownTestFallbackHost); attempts != 0 {
		t.Fatalf("%s requests = %d; an already-committed stream must not fall back or replay", cooldownTestFallback, attempts)
	}
	assertNoCooldown(t, router)
}

// TestCooldownExemptionReadsTerminationFactsNotMessages pins the DECISION and
// the RECORDED VERDICT together, independently of any transport. The exemption
// applies only for cancellation_terminating; everything else cooldowns, and an
// ordering the record cannot establish is recorded as "ambiguous" rather than
// refused silently.
//
// The predicate cannot see a message at all — attemptFacts carries a failure
// category, a typed cause, a structured boundary and the context states, never
// a message — so no string comparison can be reinstated by accident.
//
// It also pins the seam with the buffer-overflow path: a pre-content overflow is NOT
// covered by this exemption, so the two stay independently testable.
func TestCooldownExemptionReadsTerminationFactsNotMessages(t *testing.T) {
	cases := map[string]struct {
		facts attemptFacts
		want  bool
		// wantCausation is the ORDERED verdict the decision and the artifact
		// share. The three review-mandated cases are marked below.
		wantCausation CancellationCausation
	}{
		// --- case 1: cancellation with no prior upstream fault => exempt ---
		"caller cancelled and the read reports the cancellation": {
			// The measured shape: the attempt parked on the caller's context and
			// the read returned that context's error, so error.type is
			// context_canceled and no upstream fault was recorded.
			facts: attemptFacts{
				ParentState:  ContextState{State: "canceled"},
				Failure:      FailureNetwork,
				FailureCause: &StreamReadError{Kind: StreamFailureRead, Cause: context.Canceled},
			},
			want:          true,
			wantCausation: CancellationCausationTerminating,
		},
		"caller cancelled and the transport reports the cancellation": {
			facts: attemptFacts{
				ParentState:  ContextState{State: "canceled"},
				Failure:      FailureTimeout,
				FailureCause: &url.Error{Op: "Post", URL: "https://ai-gateway.vercel.sh/v1", Err: context.Canceled},
			},
			want:          true,
			wantCausation: CancellationCausationTerminating,
		},

		// --- case 2: cancellation AFTER an upstream fault => cooldown ---
		"caller cancelled while an INDEPENDENT provider fault is recorded": {
			// The review finding: a canceled parent observed when
			// the outcome is recorded is NOT proof that cancellation caused the
			// failure. The provider failed on its own terms first (or
			// independently), and the caller left afterwards.
			facts: attemptFacts{
				ParentState:  ContextState{State: "canceled"},
				Failure:      FailureNetwork,
				FailureCause: &StreamReadError{Kind: StreamFailureRead, Cause: diagnosticConnectionReset()},
			},
			want:          false,
			wantCausation: CancellationCausationUpstreamFault,
		},
		"caller cancelled after the transport faulted": {
			facts: attemptFacts{
				ParentState:  ContextState{State: "canceled"},
				Failure:      FailureNetwork,
				Origin:       "transport",
				FailureCause: &url.Error{Op: "Post", URL: "https://ai-gateway.vercel.sh/v1", Err: diagnosticConnectionReset()},
			},
			want:          false,
			wantCausation: CancellationCausationUpstreamFault,
		},
		"caller cancelled while a provider status failure is recorded": {
			facts: attemptFacts{
				ParentState:     ContextState{State: "canceled"},
				Failure:         FailureServer,
				UpstreamStatus:  http.StatusInternalServerError,
				ResponseHeaders: true,
			},
			want:          false,
			wantCausation: CancellationCausationUpstreamFault,
		},
		"caller cancelled while the stream is cut short by EOF": {
			facts: attemptFacts{
				ParentState:  ContextState{State: "canceled"},
				Failure:      FailureNetwork,
				FailureCause: &StreamReadError{Kind: StreamFailureMissingDone, Cause: io.ErrUnexpectedEOF},
			},
			want:          false,
			wantCausation: CancellationCausationUpstreamFault,
		},

		// --- case 3: ordering undeterminable => cooldown + ambiguity ---
		"caller cancelled with no recorded cause": {
			// No error value and no provider status: nothing says what ended the
			// attempt. Fail safe toward provider health and record WHY.
			facts:         attemptFacts{ParentState: ContextState{State: "canceled"}, Failure: FailureNetwork},
			want:          false,
			wantCausation: CancellationCausationAmbiguous,
		},
		"caller cancelled while our idle watchdog fires in the same window": {
			// The watchdog is a boundary that fails on its own terms, but the
			// recorded cause is the caller's context error. The record carries no
			// ordering between the two, so the cancellation cannot be named the
			// terminating cause.
			facts: attemptFacts{
				ParentState:  ContextState{State: "canceled"},
				Failure:      FailureNetwork,
				FailureCause: &StreamReadError{Kind: StreamFailureIdleWatchdog, Cause: context.Canceled},
			},
			want:          false,
			wantCausation: CancellationCausationAmbiguous,
		},
		"caller cancelled while our first-byte deadline also expired": {
			facts: attemptFacts{
				ParentState:  ContextState{State: "canceled"},
				Failure:      FailureTimeout,
				Origin:       "first_byte_timeout",
				FailureCause: &url.Error{Op: "Post", URL: "https://ai-gateway.vercel.sh/v1", Err: context.Canceled},
			},
			want:          false,
			wantCausation: CancellationCausationAmbiguous,
		},
		"caller cancelled while our total-call deadline also expired": {
			facts: attemptFacts{
				ParentState:  ContextState{State: "canceled"},
				AttemptState: ContextState{State: "deadline_exceeded"},
				Failure:      FailureTimeout,
				FailureCause: &StreamReadError{Kind: StreamFailureRead, Cause: context.Canceled},
			},
			want:          false,
			wantCausation: CancellationCausationAmbiguous,
		},
		"caller cancelled while our total-call deadline aborted the read": {
			// A CONTEXT deadline is OUR budget, not a provider socket timeout
			// (that is net_timeout): the record cannot order it against the
			// caller's cancellation, so it is ambiguous rather than an upstream
			// fault even though the cooldown applies in both readings.
			facts: attemptFacts{
				ParentState:  ContextState{State: "canceled"},
				AttemptState: ContextState{State: "deadline_exceeded"},
				Failure:      FailureNetwork,
				FailureCause: &StreamReadError{Kind: StreamFailureRead, Cause: context.DeadlineExceeded},
			},
			want:          false,
			wantCausation: CancellationCausationAmbiguous,
		},

		// --- existing negative controls: active callers still cool down ---
		"caller still present, upstream network fault": {
			facts: attemptFacts{ParentState: ContextState{State: "active"}, Failure: FailureNetwork},
			want:  false, wantCausation: CancellationCausationNotCanceled,
		},
		"caller still present, server fault": {
			facts: attemptFacts{ParentState: ContextState{State: "active"}, Failure: FailureServer},
			want:  false, wantCausation: CancellationCausationNotCanceled,
		},
		"caller still present, upstream timeout": {
			facts: attemptFacts{ParentState: ContextState{State: "active"}, Failure: FailureTimeout},
			want:  false, wantCausation: CancellationCausationNotCanceled,
		},
		"per-attempt deadline unchanged": {
			facts: attemptFacts{ParentState: ContextState{State: "active"}, AttemptState: ContextState{State: "deadline_exceeded"}, Failure: FailureTimeout},
			want:  false, wantCausation: CancellationCausationNotCanceled,
		},
		"parent deadline expiry unchanged": {
			facts: attemptFacts{ParentState: ContextState{State: "deadline_exceeded"}},
			want:  false, wantCausation: CancellationCausationNotCanceled,
		},
		"pre-content overflow belongs to #7737": {
			facts: attemptFacts{ParentState: ContextState{State: "active"}, Origin: StreamFailurePreContent},
			want:  false, wantCausation: CancellationCausationNotCanceled,
		},
		"unknown parent state is never exempt": {
			facts: attemptFacts{ParentState: ContextState{State: "unknown"}},
			want:  false, wantCausation: CancellationCausationNotCanceled,
		},
	}
	for name, testCase := range cases {
		if got := cooldownExempt(testCase.facts); got != testCase.want {
			t.Errorf("%s: cooldownExempt = %v; want %v", name, got, testCase.want)
		}
		if got := cancellationCausationOf(testCase.facts); got != testCase.wantCausation {
			t.Errorf("%s: cancellationCausationOf = %q; want %q", name, got, testCase.wantCausation)
		}
	}
}

// racedFailureBody cancels the CALLER's context and then reports an INDEPENDENT
// upstream failure from the SAME read. That is the race the review named: both
// facts are true (the caller left, the provider failed on its own terms), and
// the provider's health penalty must survive because the provider is the one
// that actually failed. It is deterministic where a real race is not.
type racedFailureBody struct {
	err    error
	onRead func()
	once   sync.Once
}

func (b *racedFailureBody) Read([]byte) (int, error) {
	b.once.Do(func() {
		if b.onRead != nil {
			b.onRead()
		}
	})
	return 0, b.err
}

func (b *racedFailureBody) Close() error { return nil }

// preHeaderFailureTransport answers every request with a transport error and no
// response at all — the dial/TLS/DNS class that keeps the FailureNetwork
// category after review 3171 H1.
type preHeaderFailureTransport struct {
	failures map[string]error
}

func (t *preHeaderFailureTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	failure, present := t.failures[request.URL.Host]
	if !present {
		return nil, errors.New("unexpected upstream host " + request.URL.Host)
	}
	return nil, failure
}

// racedFailureTransport answers every request with a 200 whose body races the
// caller's cancellation against its own read error — or, with preHeader set,
// with a transport error and no response while firing the cancellation in the
// same instant.
type racedFailureTransport struct {
	failures  map[string]error
	cancel    context.CancelFunc
	preHeader bool
}

func (t *racedFailureTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	failure, present := t.failures[request.URL.Host]
	if !present {
		return nil, errors.New("unexpected upstream host " + request.URL.Host)
	}
	if t.preHeader {
		if t.cancel != nil {
			t.cancel()
		}
		return nil, failure
	}
	return &http.Response{
		Status: "200 OK", StatusCode: http.StatusOK,
		Header:        http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:          &racedFailureBody{err: failure, onRead: t.cancel},
		ContentLength: -1,
		Request:       request,
	}, nil
}

// TestCancelledParentDoesNotSuppressCooldownForIndependentProviderFailure
// pins the review finding: a parent context that is already
// canceled when the outcome is recorded must NOT erase a health penalty the
// provider EARNED. The old parent-state-only predicate cooled nothing here,
// which meant an independent provider fault could lose its cooldown purely
// because the caller happened to leave in the same instant. The fault is a
// PRE-HEADER transport failure because review 3171 H1 names a
// response-established pre-content read error no_content_from_provider, which
// is cooldown-exempt by its own contract.
func TestCancelledParentDoesNotSuppressCooldownForIndependentProviderFailure(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	now := time.Date(2026, 11, 6, 3, 0, 0, 0, time.UTC)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := &racedFailureTransport{
		failures: map[string]error{
			cooldownTestProviderHost: diagnosticConnectionReset(),
			cooldownTestFallbackHost: diagnosticConnectionReset(),
		},
		cancel:    cancel,
		preHeader: true,
	}
	recorder, dir := attemptTrace(t)
	router := NewRouter(
		mustParse(t, testConfigJSON),
		WithHTTPClient(&http.Client{Transport: transport}),
		WithAttemptRecorder(recorder.AppendAttemptRecord),
		WithClock(func() time.Time { return now }),
	)

	_, err := router.ExecuteStream(ctx, "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("error = %v; want the call refused after the provider failure", err)
	}

	records := readAttemptRecords(t, dir)
	if len(records) == 0 {
		t.Fatal("no attempt record was written")
	}
	first := records[0]
	if first.Provider != cooldownTestProvider {
		t.Fatalf("first attempt provider = %q; want the configured first choice", first.Provider)
	}
	// Both facts must appear on the SAME record: the caller left (parent
	// canceled) AND the provider failed on its own terms (reset). That is the
	// race the decision has to survive, not a clean provider failure.
	if first.ParentContext.State != "canceled" {
		t.Fatalf("parent_context.state = %q; the fixture must reproduce the race, not a clean provider failure", first.ParentContext.State)
	}
	if first.Error == nil || first.Error.Type != "connection_reset" {
		t.Fatalf("error = %+v; want the independent upstream fault recorded as connection_reset", first.Error)
	}
	// Case 2 of the ordering contract: the record must NAME the upstream fault
	// as the cause, not merely cool down for it.
	if first.CancellationCausation != CancellationCausationUpstreamFault {
		t.Fatalf("cancellation_causation = %q; want %q when an independent provider fault races the cancellation",
			first.CancellationCausation, CancellationCausationUpstreamFault)
	}

	until, cooling := router.CooldownUntil(cooldownTestProvider, "")
	if !cooling {
		t.Fatal("the provider that failed independently lost its cooldown because the parent was canceled; provider health must survive an unrelated caller cancellation (PR #7740 review)")
	}
	if until.Sub(now) != 30*time.Second {
		t.Fatalf("cooldown = %s; want the unchanged 30 s network-failure cooldown", until.Sub(now))
	}
	// The provider the router never sent a request to (the parent was already
	// canceled) has no failed attempt of its own, so it must not be penalised.
	if until, cooling := router.CooldownUntil(cooldownTestFallback, ""); cooling {
		t.Fatalf("%s was cooled down until %s without a failed attempt; only the provider that actually failed deserves the penalty",
			cooldownTestFallback, until.UTC().Format(time.RFC3339))
	}
}

// watchdogCancelBody reports the CALLER's context error when the idle watchdog
// closes it: Close() is the watchdog's own action, and it cancels the caller in
// the SAME instant. The recorded failure therefore carries TWO candidate causes
// — the watchdog boundary and the cancellation — and the record has no ordering
// between them. It is the deterministic reproduction of the ambiguous case the
// issue requires to fail safe toward provider health.
type watchdogCancelBody struct {
	ctx    context.Context
	cancel context.CancelFunc
	once   sync.Once
}

func (b *watchdogCancelBody) Read([]byte) (int, error) {
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *watchdogCancelBody) Close() error {
	b.once.Do(b.cancel)
	return nil
}

type watchdogCancelTransport struct {
	body *watchdogCancelBody
}

func (t *watchdogCancelTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Host != cooldownTestProviderHost {
		return nil, errors.New("unexpected upstream host " + request.URL.Host)
	}
	return &http.Response{
		Status: "200 OK", StatusCode: http.StatusOK,
		Header:        http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:          t.body,
		ContentLength: -1,
		Request:       request,
	}, nil
}

// TestAmbiguousCancellationCausationIsRecorded is case 3 at the ROUTER boundary:
// when our idle watchdog and the caller's cancellation fail in the same window,
// the cooldown MUST still be applied and the attempt record MUST say the cause
// was ambiguous. The decision and the artifact read the same derived verdict,
// so a silent "no cooldown" is not reachable here.
func TestAmbiguousCancellationCausationIsRecorded(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	now := time.Date(2026, 11, 6, 4, 0, 0, 0, time.UTC)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := &watchdogCancelTransport{body: &watchdogCancelBody{ctx: ctx, cancel: cancel}}
	recorder, dir := attemptTrace(t)
	timeouts := DefaultTimeouts()
	// The idle window is the ONLY boundary that may fire in this test; it is
	// short so the watchdog and the cancellation land together.
	timeouts.IdleChunk = 50 * time.Millisecond
	timeouts.HeartbeatCeiling = 3 * time.Second
	router := NewRouter(
		mustParse(t, testConfigJSON),
		WithHTTPClient(&http.Client{Transport: transport}),
		WithAttemptRecorder(recorder.AppendAttemptRecord),
		WithTimeouts(timeouts),
		WithClock(func() time.Time { return now }),
	)

	_, err := router.ExecuteStream(ctx, "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("error = %v; want the watchdog/cancellation attempt refused", err)
	}

	records := readAttemptRecords(t, dir)
	if len(records) == 0 {
		t.Fatal("no attempt record was written")
	}
	first := records[0]
	if first.Provider != cooldownTestProvider {
		t.Fatalf("first attempt provider = %q; want the configured first choice", first.Provider)
	}
	// Both candidate causes must be on the SAME record, or this is not the
	// ambiguous shape: our watchdog fired (its kind survives) AND the caller's
	// context error is the recorded type.
	if first.ParentContext.State != "canceled" {
		t.Fatalf("parent_context.state = %q; the fixture must cancel the caller", first.ParentContext.State)
	}
	if first.Error == nil || first.Error.Kind != StreamFailureIdleWatchdog || first.Error.Type != readErrorContextCanceled {
		t.Fatalf("error = %+v; want the watchdog boundary (%q) carrying the caller's context error (%q)",
			first.Error, StreamFailureIdleWatchdog, readErrorContextCanceled)
	}
	// Case 3 of the ordering contract: fail safe, and SAY WHY.
	if first.CancellationCausation != CancellationCausationAmbiguous {
		t.Fatalf("cancellation_causation = %q; want %q when the watchdog and the cancellation cannot be ordered (record = %+v)",
			first.CancellationCausation, CancellationCausationAmbiguous, first)
	}

	until, cooling := router.CooldownUntil(cooldownTestProvider, "")
	if !cooling {
		t.Fatal("an undeterminable cause applied NO cooldown; the fail-safe direction is provider health (issue #7738)")
	}
	if until.Sub(now) != 30*time.Second {
		t.Fatalf("cooldown = %s; want the unchanged 30 s network-failure cooldown", until.Sub(now))
	}
	// The provider the router never sent a request to has no failed attempt of
	// its own, so it must not be penalised: ambiguity is not a blanket cooldown.
	if until, cooling := router.CooldownUntil(cooldownTestFallback, ""); cooling {
		t.Fatalf("%s was cooled down until %s without a failed attempt; only the provider whose boundary failed deserves the penalty",
			cooldownTestFallback, until.UTC().Format(time.RFC3339))
	}
}
