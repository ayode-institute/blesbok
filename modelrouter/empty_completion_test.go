// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
)

// framingOnlyStream is a healthy transport that delivers no answer: reasoning
// framing and a clean terminator, no content or tool_calls delta.
const framingOnlyStream = "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"thinking...\"}}]}\n\n" +
	"data: [DONE]\n\n"

func TestCopyUpstreamStreamReturnsNamedEmptyCompletion(t *testing.T) {
	// The caller must be able to tell "no answer" apart from "broken transport",
	// because only the former is worth refusing as non-retryable.
	sink := &syncBuffer{}
	written, err := copyUpstreamStream(strings.NewReader(framingOnlyStream), sink, nil, DefaultTimeouts(), nil, ResolvedProfile{})
	if !errors.Is(err, ErrEmptyCompletion) {
		t.Fatalf("err = %v; want ErrEmptyCompletion", err)
	}
	if written != 0 || sink.String() != "" {
		t.Fatalf("written = %d, delivered = %q; want nothing delivered", written, sink.String())
	}
}

func TestExecuteStreamPreservesFallbackAndNamesEmptyCompletion(t *testing.T) {
	// Regression guard for the earlier contract AND for the new attribution: a
	// provider that answers with nothing must still be replaced by the next
	// provider (measured: 29 such rescues in one day), while the refusal is
	// recorded as empty_completion rather than collapsed into "network".
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	var firstCalls, secondCalls atomic.Int32
	framing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		firstCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(framingOnlyStream))
	}))
	t.Cleanup(framing.Close)
	emptyToo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secondCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(framingOnlyStream))
	}))
	t.Cleanup(emptyToo.Close)

	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", framing.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", emptyToo.URL, 1)
	router := NewRouter(mustParse(t, doc))

	sink := &syncBuffer{}
	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	if err == nil {
		t.Fatal("two empty completions were reported as success")
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("err = %T; want *ExhaustedError", err)
	}
	if !exhausted.EmptyCompletion {
		t.Fatal("the exhaustion was not attributed to an empty completion")
	}
	if firstCalls.Load() != 1 || secondCalls.Load() != 1 {
		t.Fatalf("first=%d second=%d; the cross-provider fallback was not performed", firstCalls.Load(), secondCalls.Load())
	}
	if sink.String() != "" {
		t.Fatalf("held-back frames reached the caller: %q", sink.String())
	}
}

func TestEmptyCompletionRecordCarriesStreamFacts(t *testing.T) {
	// The record is the whole point: an empty completion must be readable as
	// "healthy transport, no answer" — zero content deltas, a clean terminator,
	// and the provider's own finish_reason — rather than as a bare "network".
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	upstream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"thinking...\"}}]}\n\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"length\"}]}\n\n" +
		"data: [DONE]\n\n"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(upstream))
	}))
	t.Cleanup(server.Close)
	// The empty completion above triggers the cross-provider fallback. Point the
	// second provider at a local server too: without this the fallback dialled the
	// LIVE OpenRouter endpoint with a dummy key (review finding), so the test
	// depended on a production host and could reach it.
	var fallbackCalls atomic.Int32
	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fallbackCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(upstream))
	}))
	t.Cleanup(fallback.Close)

	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", fallback.URL, 1)
	var events []RoutingEvent
	router := NewRouter(mustParse(t, doc), WithLogger(func(event RoutingEvent) {
		events = append(events, event)
	}))

	sink := &syncBuffer{}
	_, _ = router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)

	if len(events) == 0 {
		t.Fatal("no routing event was recorded")
	}
	first := events[0]
	if first.ContentDeltas != 0 {
		t.Fatalf("ContentDeltas = %d; want 0 for an empty completion", first.ContentDeltas)
	}
	if first.Terminal != "done" {
		t.Fatalf("Terminal = %q; want \"done\" (the transport completed cleanly)", first.Terminal)
	}
	if first.FinishReason != "length" {
		t.Fatalf("FinishReason = %q; want the provider's own \"length\"", first.FinishReason)
	}
	if first.Failure != FailureEmptyCompletion {
		t.Fatalf("Failure = %q; want %q", first.Failure, FailureEmptyCompletion)
	}
	if fallbackCalls.Load() != 1 {
		t.Fatalf("fallback calls = %d; want 1 against the LOCAL server (a live dial means this test escaped to production)", fallbackCalls.Load())
	}
}

// TestSkippedProviderKeepsExhaustionRetryable pins the earlier rework: an empty
// completion on one provider must NOT be reported as a permanent refusal when
// another provider was SKIPPED and therefore never ran. A skipped provider may
// still have answered, so the caller must be told it can retry (review finding:
// skipped choices were ignored when deciding EmptyCompletion).
func TestSkippedProviderKeepsExhaustionRetryable(t *testing.T) {
	// Unset for the duration of THIS test only: os.Unsetenv alone mutates the
	// process environment for every later test in the binary (review finding).
	if prior, ok := os.LookupEnv("OPENROUTER_API_KEY"); ok {
		os.Unsetenv("OPENROUTER_API_KEY")
		t.Cleanup(func() { os.Setenv("OPENROUTER_API_KEY", prior) })
	}
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	t.Cleanup(upstream.Close)

	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", upstream.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", upstream.URL, 1)
	router := NewRouter(mustParse(t, doc))

	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("err = %T (%v); want *ExhaustedError", err, err)
	}
	if len(exhausted.Skipped) == 0 {
		t.Fatal("this test requires a skipped provider, but none was recorded — the fixture no longer exercises the skipped-choice path")
	}
	if exhausted.EmptyCompletion {
		t.Fatal("EmptyCompletion = true although a provider was skipped and never ran: the caller would be refused permanently after a call that was only partly attempted")
	}
}

func TestWriteRoutingErrorMapsEmptyCompletionToNonRetryable(t *testing.T) {
	// The refusal status is the lever that stops the caller replaying the turn.
	// A retryable status (502) is what produced ~8 full turns and ~495s.
	empty := &ExhaustedError{Agent: "orchestrator", EmptyCompletion: true}
	recorder := httptest.NewRecorder()
	writeRoutingErrorTo(recorder, empty)
	if recorder.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d; want %d", recorder.Code, http.StatusUnprocessableEntity)
	}
	if !strings.Contains(recorder.Body.String(), FailureEmptyCompletion) {
		t.Fatalf("body = %q; want it to name %q", recorder.Body.String(), FailureEmptyCompletion)
	}

	ordinary := &ExhaustedError{Agent: "orchestrator"}
	recorder = httptest.NewRecorder()
	writeRoutingErrorTo(recorder, ordinary)
	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("ordinary exhaustion status = %d; want %d", recorder.Code, http.StatusBadGateway)
	}
	if strings.Contains(recorder.Body.String(), FailureEmptyCompletion) {
		t.Fatal("an ordinary exhaustion was mislabelled as an empty completion")
	}
}
