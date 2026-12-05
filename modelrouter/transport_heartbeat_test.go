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
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ----------------------------------------------------------------------------
// modelrouter transport heartbeats: the four integration tests.
//
// The premise: an SSE comment
// (`: keep-alive`) is accepted while awaiting model output, is never decoded as
// a chunk, and never reaches the answer. The design rule this file pins is that
// RESPONSE headers committed is NOT PROVIDER CONTENT committed: a heartbeat
// commits the HTTP response, must not disable pre-content fallback, and must not
// count as output for the no-replay rule.
// ----------------------------------------------------------------------------

// hbInterval is the emission cadence these tests run at. It is deliberately far
// below the production default (1 s) so a test proves the CADENCE behaviour in
// milliseconds without changing any timeout.
const hbInterval = 20 * time.Millisecond

// heartbeatTestRouter builds a two-provider router over the shared test config,
// pointing vercel at first and openrouter at second.
func heartbeatTestRouter(t *testing.T, first, second *httptest.Server, options ...RouterOption) *Router {
	t.Helper()
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", first.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", second.URL, 1)
	timeouts := DefaultTimeouts()
	timeouts.IdleChunk = 5 * time.Second
	timeouts.TotalCallDeadline = 30 * time.Second
	all := append([]RouterOption{WithTimeouts(timeouts), WithTransportHeartbeat(hbInterval)}, options...)
	return NewRouter(mustParse(t, doc), all...)
}

// sseServer starts a handler that answers every request with an event stream.
func sseServer(t *testing.T, handler func(w http.ResponseWriter, r *http.Request)) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(server.Close)
	return server
}

// flushStreamHeaders commits 200 + text/event-stream and flushes, which is the
// "provider accepted" instant the production path keys header commitment on.
func flushStreamHeaders(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
}

// writeAndFlush writes one chunk and flushes it.
func writeAndFlush(t *testing.T, w http.ResponseWriter, chunk string) bool {
	t.Helper()
	if _, err := w.Write([]byte(chunk)); err != nil {
		return false
	}
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
	return true
}

const (
	hbDelayedAnswerFrame = `data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"DELAYED-ANSWER"}}]}` + "\n\n"
	hbFinishFrame        = `data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n"
	hbDoneFrame          = "data: [DONE]\n\n"
)

// contentTextOf concatenates every `delta.content` value in an SSE body, which
// is exactly what a consumer renders as the answer.
func contentTextOf(t *testing.T, body string) string {
	t.Helper()
	var answer strings.Builder
	for _, line := range strings.Split(body, "\n") {
		payload, present := strings.CutPrefix(line, "data: ")
		if !present || payload == "[DONE]" {
			continue
		}
		var chunk struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if json.Unmarshal([]byte(payload), &chunk) != nil {
			continue
		}
		for _, choice := range chunk.Choices {
			answer.WriteString(choice.Delta.Content)
		}
	}
	return answer.String()
}

// firstContentIndex returns the byte index of the first data frame carrying a
// content delta, or -1.
func firstContentIndex(body string) int {
	offset := 0
	for _, line := range strings.SplitAfter(body, "\n") {
		if strings.HasPrefix(line, "data: ") && strings.Contains(line, `"content"`) {
			return offset
		}
		offset += len(line)
	}
	return -1
}

// heartbeatGateway starts the gateway handler in front of a router and returns
// its base URL plus the payload-recorder directory the call records land in.
func heartbeatGateway(t *testing.T, router *Router) (*httptest.Server, string) {
	t.Helper()
	server, err := NewServer(router.cfg, router, "test-token-0123456789abcdef")
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	dir := t.TempDir()
	server.SetTrace(&PayloadRecorder{Dir: dir})
	gateway := httptest.NewServer(server.Handler())
	t.Cleanup(gateway.Close)
	return gateway, dir
}

// lastSSEPayload returns the payload of the last `data:` frame in an SSE body,
// which is the frame the consumer's parser reads last.
func lastSSEPayload(t *testing.T, body string) string {
	t.Helper()
	last := ""
	for _, line := range strings.Split(body, "\n") {
		if payload, present := strings.CutPrefix(line, "data: "); present {
			last = payload
		}
	}
	return last
}

// TestHeartbeatDelayedSuccess is integration test 1: the gateway buffers while a
// provider thinks, emits heartbeats to hold the caller open, then delivers the
// answer. The caller must receive the answer, must never see heartbeat text, and
// the attempt record must show both the buffering duration and the heartbeat
// count.
func TestHeartbeatDelayedSuccess(t *testing.T) {
	const buffering = 160 * time.Millisecond

	first := sseServer(t, func(w http.ResponseWriter, _ *http.Request) {
		flushStreamHeaders(t, w)
		time.Sleep(buffering)
		if !writeAndFlush(t, w, hbDelayedAnswerFrame) {
			return
		}
		_ = writeAndFlush(t, w, hbFinishFrame)
		_ = writeAndFlush(t, w, hbDoneFrame)
	})
	second := sseServer(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("the second provider must not be contacted: the first succeeds")
		flushStreamHeaders(t, w)
	})

	var records []AttemptRecord
	var recordsMu sync.Mutex
	router := heartbeatTestRouter(t, first, second, WithAttemptRecorder(func(record AttemptRecord) {
		recordsMu.Lock()
		defer recordsMu.Unlock()
		records = append(records, record)
	}))

	sink := &syncBuffer{}
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	if err != nil {
		t.Fatalf("delayed success failed: %v", err)
	}
	body := sink.String()

	// 1. The answer arrives, exactly once, and is the only answer text.
	answer := contentTextOf(t, body)
	if answer != "DELAYED-ANSWER" {
		t.Fatalf("answer = %q; want the provider's answer and nothing else", answer)
	}
	if strings.Contains(answer, "keep-alive") || strings.Contains(answer, ":") {
		t.Fatalf("heartbeat text leaked into the answer: %q", answer)
	}
	if strings.Count(body, ": keep-alive\n\n") < 3 {
		t.Fatalf("heartbeats emitted = %d; a %s buffer at a %s cadence must emit several",
			strings.Count(body, ": keep-alive\n\n"), buffering, hbInterval)
	}

	// 2. Heartbeats precede the answer: no comment may follow committed content.
	contentAt := firstContentIndex(body)
	if contentAt < 0 {
		t.Fatalf("no content frame in:\n%s", body)
	}
	if after := strings.Index(body[contentAt:], ": keep-alive"); after >= 0 {
		t.Fatal("a heartbeat was emitted AFTER content was committed")
	}

	// 3. The commitment pair is recorded separately, and the record carries the
	// buffering duration and the heartbeat count.
	if !result.Commit.HeadersCommitted || !result.Commit.ContentCommitted {
		t.Fatalf("commit = %+v; both commitments must be true for a delayed success", result.Commit)
	}
	if result.Commit.Heartbeats < 3 {
		t.Fatalf("call-record heartbeats = %d; want several", result.Commit.Heartbeats)
	}
	if buffered := result.Commit.ContentCommittedAt.Sub(result.Commit.HeadersCommittedAt); buffered < buffering/2 {
		t.Fatalf("call-level buffering = %s; want about %s", buffered, buffering)
	}

	recordsMu.Lock()
	defer recordsMu.Unlock()
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want exactly 1", len(records))
	}
	record := records[0]
	if record.TransportHeartbeats < 3 {
		t.Fatalf("attempt record transport_heartbeats = %d; want the heartbeats the caller received", record.TransportHeartbeats)
	}
	if record.BufferingDuration == "" {
		t.Fatal("attempt record carries no buffering_duration for a delayed success")
	}
	parsed, parseErr := time.ParseDuration(record.BufferingDuration)
	if parseErr != nil {
		t.Fatalf("buffering_duration %q is not a duration: %v", record.BufferingDuration, parseErr)
	}
	if parsed < buffering/2 {
		t.Fatalf("recorded buffering = %s; want about %s", parsed, buffering)
	}
	if !record.HeadersCommitted || !record.ContentCommitted {
		t.Fatalf("record commitments = %+v/%+v; want both true", record.HeadersCommitted, record.ContentCommitted)
	}
}

// TestHeartbeatFallbackBeforeContent is integration test 2: provider 1 accepts,
// heartbeats start, provider 1 then fails WITHOUT committing content, and
// provider 2 completes. The caller must see ONE coherent stream with no trace of
// provider 1's held-back bytes, and each failure must be attributed to the
// provider that produced it.
func TestHeartbeatFallbackBeforeContent(t *testing.T) {
	// A frame that carries a role delta only: it is held back (not content), and
	// its marker must never reach the caller because provider 1 never commits.
	const providerOneMarker = "provider-one-BUFFERED-MARKER"
	const providerOneFrame = `data: {"id":"chatcmpl-one","object":"chat.completion.chunk","created":1,"model":"` + providerOneMarker + `","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n"

	var firstCalls, secondCalls atomic.Int32
	first := sseServer(t, func(w http.ResponseWriter, _ *http.Request) {
		firstCalls.Add(1)
		flushStreamHeaders(t, w)
		_ = writeAndFlush(t, w, providerOneFrame)
		// Hold the attempt open long enough for heartbeats to flow, then drop the
		// connection with no [DONE] and no content: a pre-content failure.
		time.Sleep(120 * time.Millisecond)
		if hijacker, ok := w.(http.Hijacker); ok {
			if conn, _, err := hijacker.Hijack(); err == nil {
				_ = conn.Close()
			}
		}
	})
	second := sseServer(t, func(w http.ResponseWriter, _ *http.Request) {
		secondCalls.Add(1)
		flushStreamHeaders(t, w)
		// Heartbeats must KEEP flowing during the second provider's buffering.
		time.Sleep(100 * time.Millisecond)
		_ = writeAndFlush(t, w, hbDelayedAnswerFrame)
		_ = writeAndFlush(t, w, hbFinishFrame)
		_ = writeAndFlush(t, w, hbDoneFrame)
	})

	var records []AttemptRecord
	var recordsMu sync.Mutex
	router := heartbeatTestRouter(t, first, second, WithAttemptRecorder(func(record AttemptRecord) {
		recordsMu.Lock()
		defer recordsMu.Unlock()
		records = append(records, record)
	}))

	sink := &syncBuffer{}
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	if err != nil {
		t.Fatalf("pre-content fallback after heartbeats failed: %v", err)
	}
	body := sink.String()

	// 1. ONE coherent stream, served by provider 2.
	if result.Meta.Provider != "openrouter" || !result.Meta.Fallback || result.Meta.Attempts != 2 {
		t.Fatalf("meta = %+v; want a fallback to openrouter on attempt 2", result.Meta)
	}
	if firstCalls.Load() != 1 || secondCalls.Load() != 1 {
		t.Fatalf("calls = %d/%d; want one attempt each", firstCalls.Load(), secondCalls.Load())
	}

	// 2. NO leakage of provider 1's held-back bytes, and no replay of the answer.
	if strings.Contains(body, providerOneMarker) {
		t.Fatalf("provider 1's held-back frame leaked into the caller's stream:\n%s", body)
	}
	if answer := contentTextOf(t, body); answer != "DELAYED-ANSWER" {
		t.Fatalf("answer = %q; want exactly provider 2's answer", answer)
	}
	if strings.Count(body, `"content":"DELAYED-ANSWER"`) != 1 {
		t.Fatal("the fallback answer was delivered more than once")
	}

	// 3. Heartbeats continue ACROSS the attempt boundary: both attempts emitted.
	if result.Commit.Heartbeats < 4 {
		t.Fatalf("call-level heartbeats = %d; want emission to continue across the fallback", result.Commit.Heartbeats)
	}
	recordsMu.Lock()
	defer recordsMu.Unlock()
	if len(records) != 2 {
		t.Fatalf("attempt records = %d; want 2 (one per provider)", len(records))
	}
	firstRecord, secondRecord := records[0], records[1]
	if firstRecord.Provider != "vercel" || firstRecord.Outcome != "fallback" {
		t.Fatalf("first record = %+v; the failure must be attributed to provider 1", firstRecord)
	}
	if firstRecord.BytesWritten != 0 {
		t.Fatalf("first record bytes_written = %d; provider 1 committed nothing and must be recorded as such", firstRecord.BytesWritten)
	}
	if !firstRecord.HeadersCommitted || firstRecord.ContentCommitted {
		t.Fatalf("first record commitments = headers:%v content:%v; the response was held open by heartbeats while NO content was committed",
			firstRecord.HeadersCommitted, firstRecord.ContentCommitted)
	}
	if firstRecord.TransportHeartbeats < 2 {
		t.Fatalf("first record transport_heartbeats = %d; want the heartbeats emitted during provider 1's window", firstRecord.TransportHeartbeats)
	}
	if secondRecord.Provider != "openrouter" || secondRecord.Outcome != "success" {
		t.Fatalf("second record = %+v; the success must be attributed to provider 2", secondRecord)
	}
	if secondRecord.BytesWritten == 0 || !secondRecord.ContentCommitted {
		t.Fatalf("second record = %+v; provider 2 committed content", secondRecord)
	}
	if secondRecord.TransportHeartbeats < 2 {
		t.Fatalf("second record transport_heartbeats = %d; heartbeats must continue while provider 2 buffers", secondRecord.TransportHeartbeats)
	}
}

// TestHeartbeatAllProvidersFailAfterCommit is integration test 3: every provider
// accepts (HTTP 200 committed, heartbeats flowing) and then fails without
// content. The caller must receive an outcome OpenCode's parser recognises as a
// terminal failure — NOT a false success and NOT an indefinite wait — and the
// call record must show it as such.
func TestHeartbeatAllProvidersFailAfterCommit(t *testing.T) {
	const token = "test-token-0123456789abcdef"
	// A provider that accepts, lets heartbeats flow, then dies with no content.
	failingHandler := func(w http.ResponseWriter, _ *http.Request) {
		flushStreamHeaders(t, w)
		time.Sleep(120 * time.Millisecond)
		if hijacker, ok := w.(http.Hijacker); ok {
			if conn, _, err := hijacker.Hijack(); err == nil {
				_ = conn.Close()
			}
		}
	}

	t.Run("the wire outcome is a terminal in-stream error, not a truncation", func(t *testing.T) {
		first := sseServer(t, failingHandler)
		second := sseServer(t, failingHandler)
		router := heartbeatTestRouter(t, first, second)
		server, err := NewServer(router.cfg, router, token)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		dir := t.TempDir()
		server.SetTrace(&PayloadRecorder{Dir: dir})
		gateway := httptest.NewServer(server.Handler())
		t.Cleanup(gateway.Close)

		response, body := postOverflowStream(t, gateway.URL, token)
		if response.StatusCode != http.StatusOK {
			t.Fatalf("status = %d; the response was committed by the first heartbeat, so it must be 200", response.StatusCode)
		}
		if got := response.Header.Get("Content-Type"); got != "text/event-stream" {
			t.Fatalf("content-type = %q; want an event stream", got)
		}
		// Retry suppression is scoped to the NO-REPLAY boundary: this stream was
		// committed by heartbeats and truncated BEFORE content, so the caller was
		// handed no output and a replay can still produce the whole answer. The
		// response must therefore NOT forbid retrying; the
		// in-stream terminal frame below is what makes the failure terminal.
		if got := response.Header.Get("X-Should-Retry"); got != "" {
			t.Fatalf("X-Should-Retry = %q; a stream committed without content must not suppress the caller's retry", got)
		}
		bodyText := string(body)
		if !strings.Contains(bodyText, ": keep-alive\n\n") {
			t.Fatal("no heartbeat was emitted before the failure")
		}
		if strings.Contains(bodyText, `"choices"`) {
			t.Fatalf("the failed call delivered a chunk:\n%s", body)
		}

		// Exactly one terminal error frame, and it is the OpenAI-compatible
		// envelope OpenCode's parser decodes as an error event.
		var envelopes []struct {
			Error struct {
				Message string `json:"message"`
				Type    string `json:"type"`
				Code    int    `json:"code"`
			} `json:"error"`
		}
		for _, line := range strings.Split(bodyText, "\n") {
			payload, present := strings.CutPrefix(line, "data: ")
			if !present || payload == "[DONE]" {
				continue
			}
			var envelope struct {
				Error struct {
					Message string `json:"message"`
					Type    string `json:"type"`
					Code    int    `json:"code"`
				} `json:"error"`
			}
			if err := json.Unmarshal([]byte(payload), &envelope); err != nil {
				t.Fatalf("non-JSON data frame in the terminal stream: %q", payload)
			}
			envelopes = append(envelopes, envelope)
		}
		if len(envelopes) != 1 {
			t.Fatalf("terminal error frames = %d; want exactly 1", len(envelopes))
		}
		terminal := envelopes[0].Error
		if terminal.Type != "all_providers_failed" {
			t.Fatalf("error type = %q; want %q", terminal.Type, "all_providers_failed")
		}
		// A 4xx numeric code is what the parser classifies as a DETERMINISTIC
		// rejection; a 5xx code classifies as ProviderInternal, which the
		// measured consumer retries ten times before giving up.
		if terminal.Code != http.StatusUnprocessableEntity {
			t.Fatalf("error code = %d; want %d so the consumer's classifier treats the failure as terminal",
				terminal.Code, http.StatusUnprocessableEntity)
		}
		if terminal.Message == "" {
			t.Fatal("the terminal error frame carries no message")
		}
		// [DONE] closes the stream so the parser's terminal event is reachable.
		if !strings.HasSuffix(bodyText, "data: [DONE]\n\n") {
			t.Fatalf("the stream does not end with [DONE]:\n%q", body[max(0, len(body)-80):])
		}

		// The call record must not call this a partial answer or a success.
		record := waitForCallRecord(t, dir)
		if record.Outcome != OutcomeStreamErrorFrame {
			t.Fatalf("call outcome = %q; want %q", record.Outcome, OutcomeStreamErrorFrame)
		}
		if !record.HeadersCommitted || record.ContentCommitted {
			t.Fatalf("call commitments = headers:%v content:%v; the response was committed without content",
				record.HeadersCommitted, record.ContentCommitted)
		}
		if record.TransportHeartbeats == 0 {
			t.Fatal("the call record reports no transport heartbeats")
		}
	})

	t.Run("the router returns an exhaustion carrying the commitment facts", func(t *testing.T) {
		first := sseServer(t, failingHandler)
		second := sseServer(t, failingHandler)
		router := heartbeatTestRouter(t, first, second)
		sink := &syncBuffer{}
		result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
		if result != nil {
			t.Fatalf("result = %+v; an exhausted call must not report a successful stream", result)
		}
		var exhausted *ExhaustedError
		if !errors.As(err, &exhausted) {
			t.Fatalf("error = %v; want an *ExhaustedError", err)
		}
		if len(exhausted.Attempted) != 2 {
			t.Fatalf("attempts = %d; want both providers attempted", len(exhausted.Attempted))
		}
		if !exhausted.Commit.HeadersCommitted || exhausted.Commit.ContentCommitted {
			t.Fatalf("commit = %+v; the failure must be recorded as post-commit, pre-content", exhausted.Commit)
		}
		if exhausted.Commit.Heartbeats == 0 {
			t.Fatal("the exhaustion reports no heartbeats")
		}
		if !postCommitNoContentFailure(err) {
			t.Fatal("the exhaustion was not recognised as the in-stream terminal case")
		}
	})
}

// TestHeartbeatPartialStreamKeepsMeasurements pins the two scoping rules the
// review turned on, on the ONE path where they meet: a provider that is
// held open by transport heartbeats, delivers a content delta, and is then
// truncated.
//
// - Retry suppression belongs to the NO-REPLAY boundary, not to "a provider was
// accepted". A stream whose headers a heartbeat committed first was handed no
// content when those headers left, so the response HEADER must not forbid a
// retry there; a stream committed by CONTENT must still declare itself
// non-retryable in that header. (When the headers are already gone and content
// arrives later, the declaration travels in-band instead — see
// TestHeartbeatPartialStreamKeepsRetrySuppression.)
// - A partial-stream call record must KEEP the heartbeat and buffering
// measurements the broken stream actually made, instead of collapsing them
// into a bare "both commitments happened".
func TestHeartbeatPartialStreamKeepsMeasurements(t *testing.T) {
	// A provider that answers, delivers ONE content delta and then ends its
	// stream without [DONE]: the truncated answer the caller receives as a
	// partial stream.
	truncatedHandler := func(buffer time.Duration) func(http.ResponseWriter, *http.Request) {
		return func(w http.ResponseWriter, _ *http.Request) {
			flushStreamHeaders(t, w)
			if buffer > 0 {
				time.Sleep(buffer)
			}
			_ = writeAndFlush(t, w, hbDelayedAnswerFrame)
		}
	}

	t.Run("a stream committed by content declares itself non-retryable", func(t *testing.T) {
		first := sseServer(t, truncatedHandler(0))
		second := sseServer(t, truncatedHandler(0))
		// Emission is disabled so the FIRST byte the caller ever sees is content.
		// This subtest is about the header decision AT the no-replay boundary, not
		// about the emission cadence.
		router := heartbeatTestRouter(t, first, second, WithTransportHeartbeat(-1))
		gateway, dir := heartbeatGateway(t, router)

		response, body := postOverflowStream(t, gateway.URL, "test-token-0123456789abcdef")
		if response.StatusCode != http.StatusOK {
			t.Fatalf("status = %d; content committed before the failure, so it must be 200", response.StatusCode)
		}
		// The caller holds delivered output and the gateway has already done its
		// own cross-provider fallback: a replay repeats the whole request, which is
		// exactly what this header exists to prevent.
		if got := response.Header.Get("X-Should-Retry"); got != "false" {
			t.Fatalf("X-Should-Retry = %q; a stream that delivered content must declare the failure non-retryable", got)
		}
		// CONTRACT CHANGE. Suppression used to travel through exactly one
		// channel: the header here, the in-band frame only when a heartbeat had already
		// committed the headers. That split left the frame absent in precisely the case a
		// consumer's MESSAGE record can see — the header never reaches it — so a retry gate
		// reading messages could not classify this failure at all.
		//
		// Both channels now say the same thing for a content-committed partial stream: the
		// header declares non-retryability AND the in-band frame carries the classification
		// (and the resume reference). `[DONE]` is therefore withheld unconditionally here,
		// because it is the parser's success terminator and would present a truncated answer
		// as complete while swallowing the frame that follows it.
		if !strings.Contains(string(body), `"error"`) {
			t.Fatalf("no in-band terminal frame: a consumer's message record could not classify this failure:\n%s", body)
		}
		if strings.Contains(string(body), "data: [DONE]") {
			t.Fatalf("a success terminator was written for a truncated answer:\n%s", body)
		}
		if !strings.Contains(string(body), `"content":"DELAYED-ANSWER"`) {
			t.Fatalf("the caller did not receive the delivered content:\n%s", body)
		}
		record := waitForCallRecord(t, dir)
		if record.Outcome != FailurePartial {
			t.Fatalf("call outcome = %q; want %q", record.Outcome, FailurePartial)
		}
		if !record.HeadersCommitted || !record.ContentCommitted {
			t.Fatalf("call commitments = headers:%v content:%v; both happened", record.HeadersCommitted, record.ContentCommitted)
		}
	})

	t.Run("a partial stream committed after heartbeats keeps its measurements", func(t *testing.T) {
		const buffered = 100 * time.Millisecond
		first := sseServer(t, truncatedHandler(buffered))
		second := sseServer(t, truncatedHandler(buffered))
		router := heartbeatTestRouter(t, first, second)

		// 1. The carrier: the commitment facts travel ON the error, because the
		// call record is rendered from it.
		sink := &syncBuffer{}
		result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
		if result != nil {
			t.Fatalf("result = %+v; a truncated answer must not report a successful stream", result)
		}
		var partial *PartialStreamError
		if !errors.As(err, &partial) {
			t.Fatalf("error = %v; want a *PartialStreamError", err)
		}
		if !partial.Commit.HeadersCommitted || !partial.Commit.ContentCommitted {
			t.Fatalf("partial commit = %+v; the response AND content were both committed before the truncation", partial.Commit)
		}
		if partial.Commit.Heartbeats == 0 {
			t.Fatal("the partial error carries no heartbeat count; the heartbeats that held the caller open are unrecoverable")
		}
		if partial.Commit.BufferingDuration <= 0 {
			t.Fatalf("partial buffering duration = %s; the pre-content window was measured and must travel with the error",
				partial.Commit.BufferingDuration)
		}
		if strings.Count(sink.String(), ": keep-alive") != partial.Commit.Heartbeats {
			t.Fatalf("caller saw %d heartbeats but the error reports %d",
				strings.Count(sink.String(), ": keep-alive"), partial.Commit.Heartbeats)
		}

		// 2. The row: a partial-stream call record RETAINS those measurements.
		gateway, dir := heartbeatGateway(t, router)
		response, body := postOverflowStream(t, gateway.URL, "test-token-0123456789abcdef")
		if response.StatusCode != http.StatusOK {
			t.Fatalf("status = %d; the response was committed, so it must be 200", response.StatusCode)
		}
		if !strings.Contains(string(body), ": keep-alive\n\n") {
			t.Fatal("no heartbeat was emitted before the answer began")
		}
		// The header channel closed when the FIRST heartbeat committed the
		// headers, before any content existed, so the suppression cannot travel
		// there. It must travel IN-BAND instead, and it does — see
		// TestHeartbeatPartialStreamKeepsRetrySuppression for that assertion. What
		// this subtest pins is only that the header is not over-claimed.
		if got := response.Header.Get("X-Should-Retry"); got != "" {
			t.Fatalf("X-Should-Retry = %q; headers committed by a heartbeat precede content and cannot carry it", got)
		}
		record := waitForCallRecord(t, dir)
		if record.Outcome != FailurePartial {
			t.Fatalf("call outcome = %q; want %q", record.Outcome, FailurePartial)
		}
		if !record.HeadersCommitted || !record.ContentCommitted {
			t.Fatalf("call commitments = headers:%v content:%v; both happened", record.HeadersCommitted, record.ContentCommitted)
		}
		if record.TransportHeartbeats == 0 {
			t.Fatal("the partial-stream call record lost the heartbeat measurements")
		}
		if record.BufferingDuration == "" {
			t.Fatal("the partial-stream call record lost the buffering window")
		}
	})
}

// TestHeartbeatPartialStreamKeepsRetrySuppression is the fix for the
// review finding "heartbeat-first partial streams lose retry suppression".
//
// A response header can be written exactly once. When the first HEARTBEAT
// commits the headers there is no content yet, so `X-Should-Retry: false` could
// not be declared there — suppression belongs to the NO-REPLAY boundary, and the
// no-replay boundary is content commitment (the previous review's finding). The
// stream then delivers content (the boundary is crossed) and breaks. In the
// shape this test replaces, that truncation carried no terminal signal at all
// and was left to the consumer's ordinary retry classification: a caller replay
// of an answer it had already partially received, which the no-replay rule
// forbids.
//
// Suppression therefore travels through the channel that is still open: the
// in-band 4xx terminal frame, written WITHOUT `[DONE]` so a truncated answer can
// never be presented as a complete stream. The two channels are exclusive — the
// header case is asserted above, and this one is asserted here.
func TestHeartbeatPartialStreamKeepsRetrySuppression(t *testing.T) {
	// assertSuppressedOnTheWire pins the invariant: for a stream whose headers a
	// heartbeat committed before content existed, the suppression reaches the
	// caller IN-BAND, the stream ends with it, and no success terminator
	// precedes it.
	assertSuppressedOnTheWire := func(t *testing.T, response *http.Response, bodyText, dir string) {
		t.Helper()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("status = %d; heartbeats committed the response, so it must be 200", response.StatusCode)
		}
		// 1. The header channel is closed: the FIRST byte the caller ever
		// received was a heartbeat, so the header could not be decided from
		// content.
		if got := response.Header.Get("X-Should-Retry"); got != "" {
			t.Fatalf("X-Should-Retry = %q; a heartbeat committed these headers before any content existed", got)
		}
		// 2. Content WAS committed before the break, which is what makes a replay
		// unrecoverable and therefore what suppression is for.
		if !strings.Contains(bodyText, `"content":"DELAYED-ANSWER"`) {
			t.Fatalf("the caller did not receive the delivered content:\n%s", bodyText)
		}
		if !strings.Contains(bodyText, ": keep-alive\n\n") {
			t.Fatal("no heartbeat was emitted before the answer began")
		}
		// 3. The suppression travels in-band: the stream ENDS with the terminal
		// classification, coded in the 4xx band the consumer's classifier maps to
		// a deterministic, non-retryable rejection.
		last := lastSSEPayload(t, bodyText)
		var frame terminalStreamErrorFrame
		if err := json.Unmarshal([]byte(last), &frame); err != nil {
			t.Fatalf("the last frame is not the terminal error envelope (%v): %q", err, last)
		}
		if frame.Error.Code != http.StatusUnprocessableEntity {
			t.Fatalf("terminal frame code = %d; want %d (a 4xx classification is not retried)",
				frame.Error.Code, http.StatusUnprocessableEntity)
		}
		if frame.Error.Type != FailurePartial {
			t.Fatalf("terminal frame type = %q; want %q", frame.Error.Type, FailurePartial)
		}
		// 4. And it is NOT a synthesised success: [DONE] is the parser's success
		// terminator and must never follow a truncated answer.
		if strings.Contains(bodyText, "[DONE]") {
			t.Fatalf("the truncated stream was terminated as a success:\n%s", bodyText)
		}
		// 5. The record agrees: this is a partial stream, and it kept the
		// measurements the broken stream made (the condition the frame keys on is
		// the same one the row reports).
		record := waitForCallRecord(t, dir)
		if record.Outcome != FailurePartial {
			t.Fatalf("call outcome = %q; want %q", record.Outcome, FailurePartial)
		}
		if !record.HeadersCommitted || !record.ContentCommitted {
			t.Fatalf("call commitments = headers:%v content:%v; both happened", record.HeadersCommitted, record.ContentCommitted)
		}
		if record.TransportHeartbeats == 0 {
			t.Fatal("the partial-stream call record lost the heartbeat measurements")
		}
	}

	// BOTH ways a post-content stream can break: an EOF at a frame boundary (the
	// reader synthesises its incomplete-answer finish chunk) and a transport
	// disconnect (it returns a read error). The suppression must not depend on
	// which one happened.
	t.Run("an upstream stream that ends without [DONE]", func(t *testing.T) {
		const buffered = 100 * time.Millisecond
		truncatedHandler := func(w http.ResponseWriter, _ *http.Request) {
			flushStreamHeaders(t, w)
			time.Sleep(buffered)
			_ = writeAndFlush(t, w, hbDelayedAnswerFrame)
		}
		router := heartbeatTestRouter(t, sseServer(t, truncatedHandler), sseServer(t, truncatedHandler))
		gateway, dir := heartbeatGateway(t, router)
		response, body := postOverflowStream(t, gateway.URL, "test-token-0123456789abcdef")
		assertSuppressedOnTheWire(t, response, string(body), dir)
	})

	t.Run("an upstream connection that breaks after content", func(t *testing.T) {
		const buffered = 100 * time.Millisecond
		disconnecting := func(w http.ResponseWriter, _ *http.Request) {
			flushStreamHeaders(t, w)
			time.Sleep(buffered)
			if !writeAndFlush(t, w, hbDelayedAnswerFrame) {
				return
			}
			// Abrupt disconnect: content is already committed, no [DONE].
			hijacker, ok := w.(http.Hijacker)
			if !ok {
				return
			}
			connection, _, err := hijacker.Hijack()
			if err == nil {
				_ = connection.Close()
			}
		}
		router := heartbeatTestRouter(t, sseServer(t, disconnecting), sseServer(t, disconnecting))
		gateway, dir := heartbeatGateway(t, router)
		response, body := postOverflowStream(t, gateway.URL, "test-token-0123456789abcdef")
		assertSuppressedOnTheWire(t, response, string(body), dir)
	})
}

// TestHeartbeatCallerCancellation is integration test 4: the caller goes away.
// Upstream work and heartbeat emission must stop promptly, and NO provider
// cooldown may be applied for the cancellation.
func TestHeartbeatCallerCancellation(t *testing.T) {
	var calls atomic.Int32
	upstreamCancelled := make(chan struct{}, 4)
	first := sseServer(t, func(w http.ResponseWriter, r *http.Request) {
		call := calls.Add(1)
		flushStreamHeaders(t, w)
		if call > 1 {
			// The post-cancellation control request is served normally.
			_ = writeAndFlush(t, w, hbDelayedAnswerFrame)
			_ = writeAndFlush(t, w, hbFinishFrame)
			_ = writeAndFlush(t, w, hbDoneFrame)
			return
		}
		// Hold the stream open with no content until the CALLER disappears. The
		// handler observing its own request context is the evidence that the
		// upstream work was stopped rather than left running.
		<-r.Context().Done()
		upstreamCancelled <- struct{}{}
	})
	second := sseServer(t, func(w http.ResponseWriter, _ *http.Request) {
		flushStreamHeaders(t, w)
	})

	var records []AttemptRecord
	var recordsMu sync.Mutex
	router := heartbeatTestRouter(t, first, second, WithAttemptRecorder(func(record AttemptRecord) {
		recordsMu.Lock()
		defer recordsMu.Unlock()
		records = append(records, record)
	}))

	ctx, cancel := context.WithCancel(context.Background())
	sink := &syncBuffer{}
	done := make(chan error, 1)
	go func() {
		_, err := router.ExecuteStream(ctx, "orchestrator", streamBody(), nil, sink, nil)
		done <- err
	}()

	// Wait until heartbeats are demonstrably flowing, then cancel.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && strings.Count(sink.String(), ": keep-alive") < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	if got := strings.Count(sink.String(), ": keep-alive"); got < 2 {
		t.Fatalf("heartbeats before cancellation = %d; want at least 2", got)
	}
	cancelledAt := time.Now()
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a cancelled call reported success")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the cancelled call did not return promptly")
	}
	if elapsed := time.Since(cancelledAt); elapsed > time.Second {
		t.Fatalf("cancellation took %s; upstream work must stop promptly", elapsed)
	}

	// Heartbeat emission must stop with the call.
	before := strings.Count(sink.String(), ": keep-alive")
	time.Sleep(6 * hbInterval)
	if after := strings.Count(sink.String(), ": keep-alive"); after != before {
		t.Fatalf("heartbeats kept flowing after cancellation: %d -> %d", before, after)
	}
	select {
	case <-upstreamCancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("the upstream provider never observed the caller's cancellation")
	}

	// No terminal error frame is fabricated for a caller that has gone away.
	if strings.Contains(sink.String(), `"error"`) {
		t.Fatalf("a cancellation was signalled to a caller that had already left:\n%s", sink.String())
	}

	// No provider-health consequence: neither provider is cooling down, at
	// either scope, for a caller cancellation.
	for _, provider := range []string{"vercel", "openrouter"} {
		if until, cooling := router.CooldownUntil(provider, ""); cooling {
			t.Fatalf("%s is cooling down until %s after a CALLER cancellation", provider, until)
		}
	}
	recordsMu.Lock()
	for _, record := range records {
		if record.ParentContext.State != "canceled" {
			t.Fatalf("attempt record parent_context = %q; want %q", record.ParentContext.State, "canceled")
		}
	}
	recordsMu.Unlock()

	// And the next request still ATTEMPTS the same provider: a cooldown would
	// have skipped it entirely.
	second2 := &syncBuffer{}
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, second2, nil)
	if err != nil {
		t.Fatalf("the post-cancellation request failed: %v", err)
	}
	if result.Meta.Provider != "vercel" || result.Meta.Attempts != 1 {
		t.Fatalf("meta = %+v; the provider must be attempted again after a cancellation", result.Meta)
	}
	if answer := contentTextOf(t, second2.String()); answer != "DELAYED-ANSWER" {
		t.Fatalf("post-cancellation answer = %q", answer)
	}
}

// waitForCallRecord polls calls.jsonl until one parseable row exists.
// The handler flushes the response before recording, so the file can be present
// but still empty on the first read.
func waitForCallRecord(t *testing.T, dir string) CallRecord {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(filepath.Join(dir, "calls.jsonl"))
		if err == nil {
			firstLine, _, _ := strings.Cut(string(raw), "\n")
			if strings.TrimSpace(firstLine) != "" {
				var record CallRecord
				if json.Unmarshal([]byte(firstLine), &record) == nil && record.RequestID != "" {
					return record
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("gateway wrote no parseable calls.jsonl row in %s", dir)
	return CallRecord{}
}

type abortHeartbeatWriter struct {
	abort bool
	calls int
}

func (w *abortHeartbeatWriter) Write(data []byte) (int, error) {
	w.calls++
	if w.abort {
		panic(http.ErrAbortHandler)
	}
	return len(data), nil
}
func TestHeartbeatContainsHTTPAbortAndStopsWrites(t *testing.T) {
	for _, inWrite := range []bool{true, false} {
		t.Run(map[bool]string{true: "write", false: "flush"}[inWrite], func(t *testing.T) {
			w := &abortHeartbeatWriter{abort: inWrite}
			e := newStreamEgress(w, func() {
				if !inWrite {
					panic(http.ErrAbortHandler)
				}
			})
			defer func() {
				if value := recover(); value != nil {
					t.Errorf("HTTP abort escaped worker boundary: %v", value)
				}
			}()
			if e.WriteHeartbeat() {
				t.Fatal("failed heartbeat counted as delivered")
			}
			if e.CommitState().Heartbeats != 0 {
				t.Fatal("failed heartbeat credited")
			}
			if _, err := e.Write([]byte("later content")); !errors.Is(err, http.ErrAbortHandler) {
				t.Fatalf("later write accepted: %v", err)
			}
			if w.calls != 1 {
				t.Fatalf("failed sink written again: %d", w.calls)
			}
		})
	}
}
func TestHeartbeatDoesNotSwallowUnexpectedPanic(t *testing.T) {
	e := newStreamEgress(&abortHeartbeatWriter{}, func() { panic("unexpected bug") })
	defer func() {
		if value := recover(); value != "unexpected bug" {
			t.Errorf("unexpected panic lost: %v", value)
		}
	}()
	e.WriteHeartbeat()
}

type failedWriteThenAbortSink struct {
	err   error
	calls int
	n     int
}

func (w *failedWriteThenAbortSink) Write([]byte) (int, error) { w.calls++; return w.n, w.err }

func TestWriteFailureSurvivesAbortingFlush(t *testing.T) {
	for _, tc := range []struct {
		name string
		n    int
		err  error
	}{
		{"zero", 0, errors.New("original zero write failure")},
		{"partial", 2, errors.New("original partial write failure")},
		{"short", 2, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sink := &failedWriteThenAbortSink{err: tc.err, n: tc.n}
			flushes := 0
			e := newStreamEgress(sink, func() { flushes++; panic(http.ErrAbortHandler) })
			callbacks := 0
			var notified error
			e.onWriteError = func(err error) { callbacks++; notified = err }
			want := tc.err
			if want == nil {
				want = io.ErrShortWrite
			}
			n, err := e.Write([]byte("payload"))
			if n != tc.n || !errors.Is(err, want) || !errors.Is(e.WriteError(), want) || !errors.Is(notified, want) || !errors.Is(err, http.ErrAbortHandler) || !errors.Is(e.WriteError(), http.ErrAbortHandler) {
				t.Fatalf("original failure lost: n=%d returned=%v sticky=%v notified=%v", n, err, e.WriteError(), notified)
			}
			if _, err = e.Write([]byte("later")); !errors.Is(err, want) {
				t.Fatalf("later write lost cause: %v", err)
			}
			if callbacks != 1 || sink.calls != 1 || flushes != 1 {
				t.Fatalf("writes=%d flushes=%d callbacks=%d", sink.calls, flushes, callbacks)
			}
		})
	}
}
