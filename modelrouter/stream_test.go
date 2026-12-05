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
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// syncBuffer is a concurrency-safe sink for a streamed body.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(data)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

const sseStream = "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n" +
	"data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n" +
	"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"t1\"}]}}]}\n\n" +
	"data: {\"choices\":[],\"usage\":{\"total_tokens\":9}}\n\n" +
	"data: [DONE]\n\n"

func streamingFixture(t *testing.T, timeouts Timeouts) (*Router, *syncBuffer) {
	t.Helper()
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	okStream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(sseStream))
	}))
	t.Cleanup(okStream.Close)
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", okStream.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", okStream.URL, 1)
	return NewRouter(mustParse(t, doc), WithTimeouts(timeouts)), &syncBuffer{}
}

func streamBody() map[string]json.RawMessage {
	return map[string]json.RawMessage{
		"messages": json.RawMessage(`[{"role":"user","content":"review"}]`),
		"stream":   json.RawMessage(`true`),
	}
}

func TestExecuteStreamForwardsFramesAndTerminator(t *testing.T) {
	router, sink := streamingFixture(t, DefaultTimeouts())
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	if err != nil {
		t.Fatalf("stream: %v", err)
	}
	if result.Meta.Provider != "vercel" || result.Meta.Attempts != 1 {
		t.Fatalf("meta = %#v", result.Meta)
	}
	body := sink.String()
	for _, want := range []string{`"content":"hello"`, `"tool_calls"`, `"usage"`, "data: [DONE]"} {
		if !strings.Contains(body, want) {
			t.Fatalf("streamed body missing %q:\n%s", want, body)
		}
	}
	if result.Written != len(body) {
		t.Fatalf("written = %d, body = %d bytes", result.Written, len(body))
	}
}

func TestCopyUpstreamStreamSynthesizesTruncationFinishReason(t *testing.T) {
	upstream := "data: {\"id\":\"chatcmpl-test\",\"object\":\"chat.completion.chunk\",\"created\":1735689600,\"model\":\"upstream-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n"
	var events []RoutingEvent
	router := NewRouter(mustParse(t, testConfigJSON), WithLogger(func(event RoutingEvent) {
		events = append(events, event)
	}))
	profile := ResolvedProfile{Agent: "orchestrator", Provider: "vercel", Profile: "deepseek-flash-max", ModelID: "deepseek-flash-max"}
	sink := &syncBuffer{}
	written, err := copyUpstreamStream(strings.NewReader(upstream), sink, nil, DefaultTimeouts(), router, profile)
	if err == nil || !strings.Contains(err.Error(), "ended before [DONE]") {
		t.Fatalf("stream error = %v; want upstream EOF before [DONE]", err)
	}
	if written == 0 || written != len(sink.String()) {
		t.Fatalf("written = %d, delivered = %d bytes; want all delivered bytes accounted for", written, len(sink.String()))
	}
	if strings.Contains(upstream, "[DONE]") {
		t.Fatal("test fixture unexpectedly includes an upstream [DONE]")
	}

	frames := strings.Split(strings.TrimSpace(sink.String()), "\n\n")
	if len(frames) != 2 || !strings.Contains(frames[0], `"content":"partial"`) {
		t.Fatalf("frames = %#v; want the content delta and the synthetic finish chunk, and no [DONE]", frames)
	}
	var terminal struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		Model   string `json:"model"`
		Choices []struct {
			Delta        map[string]json.RawMessage `json:"delta"`
			FinishReason string                     `json:"finish_reason"`
		} `json:"choices"`
	}
	payload := strings.TrimPrefix(frames[1], "data: ")
	if err := json.Unmarshal([]byte(payload), &terminal); err != nil {
		t.Fatalf("synthetic terminal chunk is not valid Chat Completions JSON: %v", err)
	}
	if terminal.ID != "chatcmpl-test" {
		t.Fatalf("terminal chunk id = %q; want upstream id chatcmpl-test", terminal.ID)
	}
	if terminal.Object != "chat.completion.chunk" {
		t.Fatalf("terminal chunk object = %q; want chat.completion.chunk", terminal.Object)
	}
	if terminal.Created != 1735689600 {
		t.Fatalf("terminal chunk created = %d; want upstream timestamp 1735689600", terminal.Created)
	}
	if terminal.Model != "upstream-model" {
		t.Fatalf("terminal chunk model = %q; want upstream model upstream-model", terminal.Model)
	}
	if len(terminal.Choices) != 1 || terminal.Choices[0].FinishReason != "length" {
		t.Fatalf("synthetic terminal chunk = %s; want finish_reason length", payload)
	}
	// CONTRACT CHANGE: a truncated answer no longer ends with the parser's
	// success terminator. `finish_reason: "length"` identifies it and the in-band terminal
	// frame the HTTP handler appends classifies it; `[DONE]` would present it as complete.
	if len(terminal.Choices[0].Delta) != 0 {
		t.Fatalf("terminal frame = %s; want an empty terminal delta", payload)
	}
	if strings.Contains(strings.Join(frames, "\n\n"), "[DONE]") {
		t.Fatalf("a truncated answer ended with a success terminator: %#v", frames)
	}

	if len(events) != 1 {
		t.Fatalf("routing events = %#v; want one synthetic-truncation event", events)
	}
	event := events[0]
	if event.Provider != "vercel" || event.Route != "vercel/deepseek-flash-max" || event.BytesWritten != written {
		t.Fatalf("synthetic-truncation event = %#v; want provider, route, and total delivered-byte count", event)
	}
	if event.UpstreamBytesWritten != len(upstream) || event.BytesWritten <= event.UpstreamBytesWritten {
		t.Fatalf("synthetic-truncation byte counts = upstream %d / total %d; want upstream content frame %d and total including synthetic frames", event.UpstreamBytesWritten, event.BytesWritten, len(upstream))
	}
	if event.Outcome != "synthetic_truncation" || event.Failure != FailurePartial {
		t.Fatalf("synthetic-truncation event = %#v; want partial synthetic-truncation outcome", event)
	}
}

func TestCopyUpstreamStreamPreservesZeroCreatedTimestamp(t *testing.T) {
	upstream := "data: {\"id\":\"chatcmpl-zero-created\",\"object\":\"chat.completion.chunk\",\"created\":0,\"model\":\"upstream-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n"
	sink := &syncBuffer{}
	profile := ResolvedProfile{Agent: "orchestrator", Provider: "vercel", Profile: "deepseek-flash-max", ModelID: "deepseek-flash-max"}
	written, err := copyUpstreamStream(strings.NewReader(upstream), sink, nil, DefaultTimeouts(), nil, profile)
	if err == nil || !strings.Contains(err.Error(), "ended before [DONE]") {
		t.Fatalf("stream error = %v; want upstream EOF before [DONE]", err)
	}
	if written == 0 || written != len(sink.String()) {
		t.Fatalf("written = %d, delivered = %d bytes; want all delivered bytes accounted for", written, len(sink.String()))
	}
	frames := strings.Split(strings.TrimSpace(sink.String()), "\n\n")
	if len(frames) != 2 {
		t.Fatalf("frames = %#v; want the content delta and the synthetic finish chunk, and no [DONE]", frames)
	}
	var terminal struct {
		Created *int64 `json:"created"`
	}
	payload := strings.TrimPrefix(frames[1], "data: ")
	if err := json.Unmarshal([]byte(payload), &terminal); err != nil {
		t.Fatalf("synthetic terminal chunk is not valid Chat Completions JSON: %v", err)
	}
	if terminal.Created == nil || *terminal.Created != 0 {
		t.Fatalf("terminal chunk created = %v; want present upstream timestamp 0", terminal.Created)
	}
}

func TestCopyUpstreamStreamPreservesPresentEmptyEnvelopeStrings(t *testing.T) {
	upstream := "data: {\"id\":\"\",\"object\":\"\",\"created\":0,\"model\":\"\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n"
	sink := &syncBuffer{}
	profile := ResolvedProfile{Agent: "orchestrator", Provider: "vercel", Profile: "deepseek-flash-max", ModelID: "deepseek-flash-max"}
	if _, err := copyUpstreamStream(strings.NewReader(upstream), sink, nil, DefaultTimeouts(), nil, profile); err == nil {
		t.Fatal("stream unexpectedly completed without upstream [DONE]")
	}
	frames := strings.Split(strings.TrimSpace(sink.String()), "\n\n")
	if len(frames) != 2 {
		t.Fatalf("frames = %#v; want content and the synthetic terminal chunk, and no [DONE]", frames)
	}
	var terminal struct {
		ID      *string `json:"id"`
		Object  *string `json:"object"`
		Created *int64  `json:"created"`
		Model   *string `json:"model"`
	}
	payload := strings.TrimPrefix(frames[1], "data: ")
	if err := json.Unmarshal([]byte(payload), &terminal); err != nil {
		t.Fatalf("synthetic terminal chunk is not valid Chat Completions JSON: %v", err)
	}
	if terminal.ID == nil || *terminal.ID != "" || terminal.Object == nil || *terminal.Object != "" || terminal.Model == nil || *terminal.Model != "" {
		t.Fatalf("terminal string envelope fields = %#v; want present empty strings preserved", terminal)
	}
	if terminal.Created == nil || *terminal.Created != 0 {
		t.Fatalf("terminal created = %v; want present timestamp 0", terminal.Created)
	}
}

func TestCopyUpstreamStreamFallsBackForAbsentEnvelopeFields(t *testing.T) {
	upstream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n"
	sink := &syncBuffer{}
	profile := ResolvedProfile{Agent: "orchestrator", Provider: "vercel", Profile: "deepseek-flash-max", ModelID: "resolved-model"}
	if _, err := copyUpstreamStream(strings.NewReader(upstream), sink, nil, DefaultTimeouts(), nil, profile); err == nil {
		t.Fatal("stream unexpectedly completed without upstream [DONE]")
	}
	frames := strings.Split(strings.TrimSpace(sink.String()), "\n\n")
	if len(frames) != 2 {
		t.Fatalf("frames = %#v; want content and the synthetic terminal chunk, and no [DONE]", frames)
	}
	var terminal struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		Model   string `json:"model"`
	}
	payload := strings.TrimPrefix(frames[1], "data: ")
	if err := json.Unmarshal([]byte(payload), &terminal); err != nil {
		t.Fatalf("synthetic terminal chunk is not valid Chat Completions JSON: %v", err)
	}
	if !strings.HasPrefix(terminal.ID, "chatcmpl-") || terminal.Object != "chat.completion.chunk" || terminal.Created <= 0 || terminal.Model != "resolved-model" {
		t.Fatalf("terminal envelope = %#v; want fallback ID/object/time and resolved model", terminal)
	}
}

func TestExecuteStreamFallsBackBeforeFirstContent(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	var firstCalls, secondCalls atomic.Int32
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		firstCalls.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer failing.Close()
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secondCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(sseStream))
	}))
	defer healthy.Close()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", failing.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", healthy.URL, 1)
	router := NewRouter(mustParse(t, doc))
	sink := &syncBuffer{}
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	if err != nil {
		t.Fatalf("pre-content fallback: %v", err)
	}
	if result.Meta.Provider != "openrouter" || !result.Meta.Fallback {
		t.Fatalf("meta = %#v", result.Meta)
	}
	if firstCalls.Load() != 1 || secondCalls.Load() != 1 {
		t.Fatalf("calls = %d/%d", firstCalls.Load(), secondCalls.Load())
	}
	if strings.Contains(sink.String(), "data: [DONE]\n\ndata: [DONE]") {
		t.Fatal("fallback duplicated frames")
	}
}

func TestExecuteStreamNeverSwitchesAfterFirstContent(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	var secondCalls atomic.Int32
	truncating := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n"))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		// Drop the connection without a [DONE] terminator.
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			return
		}
		connection, _, err := hijacker.Hijack()
		if err == nil {
			_ = connection.Close()
		}
	}))
	defer truncating.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secondCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(sseStream))
	}))
	defer second.Close()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", truncating.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", second.URL, 1)
	router := NewRouter(mustParse(t, doc))
	sink := &syncBuffer{}
	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	var partial *PartialStreamError
	if !errors.As(err, &partial) || partial.Written == 0 {
		t.Fatalf("error = %v; want a partial-stream error with delivered bytes", err)
	}
	if secondCalls.Load() != 0 {
		t.Fatal("the router switched providers after content reached the caller")
	}
	if strings.Contains(sink.String(), `"content":"hello"`) {
		t.Fatal("the second provider's stream was replayed")
	}
}

func TestExecuteStreamIdleTimeoutBeforeContent(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	timeouts := DefaultTimeouts()
	timeouts.IdleChunk = 50 * time.Millisecond
	var second atomic.Int32
	hanging := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-r.Context().Done()
	}))
	defer hanging.Close()
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		second.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(sseStream))
	}))
	defer healthy.Close()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", hanging.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", healthy.URL, 1)
	router := NewRouter(mustParse(t, doc), WithTimeouts(timeouts))
	sink := &syncBuffer{}
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	if err != nil {
		t.Fatalf("idle fallback: %v", err)
	}
	if result.Meta.Provider != "openrouter" || second.Load() != 1 {
		t.Fatalf("idle timeout did not fall back: %#v", result.Meta)
	}
}

// TestExecuteStreamKeepAliveDribbleTotalDeadline is the earlier regression gate:
// a provider that emits only SSE keep-alive comments (never content) must not
// extend the call past the total per-call deadline. Keep-alive comments no
// longer reset the idle-chunk watchdog, and the idle watchdog is configured
// longer than the total deadline here, so the total deadline is what stops the
// call.
func TestExecuteStreamKeepAliveDribbleTotalDeadline(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	var calls atomic.Int32
	dribble := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		if flusher != nil {
			flusher.Flush()
		}
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-ticker.C:
				if _, err := w.Write([]byte(": keep-alive\n\n")); err != nil {
					return
				}
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
	}))
	defer dribble.Close()
	timeouts := DefaultTimeouts()
	// The idle watchdog is longer than the total deadline here, and keep-alive
	// comments no longer reset it; the total deadline must stop the call first.
	timeouts.IdleChunk = time.Second
	timeouts.TotalCallDeadline = 80 * time.Millisecond
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", dribble.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", dribble.URL, 1)
	router := NewRouter(mustParse(t, doc), WithTimeouts(timeouts))
	sink := &syncBuffer{}
	started := time.Now()
	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	elapsed := time.Since(started)
	if !errors.Is(err, ErrTotalCallDeadlineExceeded) {
		t.Fatalf("error = %v; want %v", err, ErrTotalCallDeadlineExceeded)
	}
	if elapsed < timeouts.TotalCallDeadline {
		t.Fatalf("returned after %v; want at least the total deadline %v", elapsed, timeouts.TotalCallDeadline)
	}
	if sink.String() != "" {
		t.Fatalf("keep-alive comments reached the caller: %q", sink.String())
	}
	// SUPERSEDED a keep-alive-only stream that reaches the total
	// deadline has committed no content, so the bounded fallback now runs and the
	// second configured profile is tried. Those guarantees are why this test exists for
	// are unchanged and asserted above: the attempt is still bounded by the total
	// deadline, the caller still receives NO keep-alive comment, and the call still
	// ends in ErrTotalCallDeadlineExceeded once the eligible profiles are exhausted.
	if calls.Load() != 2 {
		t.Fatalf("provider calls = %d; want one per eligible profile (2) under #7875", calls.Load())
	}
}

// TestIdleWatchdogNotResetBySSEComments is the earlier acceptance gate: an SSE
// comment line (a keep-alive) must not extend the idle-chunk watchdog. A
// provider that sends only comments is idle and must be cut by the idle
// timeout, not kept alive until the total deadline.
func TestIdleWatchdogNotResetBySSEComments(t *testing.T) {
	reader, writer := io.Pipe()
	defer writer.Close()
	done := make(chan struct{})
	defer close(done)
	go func() {
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		stopAfter := time.After(200 * time.Millisecond)
		for {
			select {
			case <-done:
				return
			case <-stopAfter:
				_ = writer.Close()
				return
			case <-ticker.C:
				if _, err := writer.Write([]byte(": keep-alive\n\n")); err != nil {
					return
				}
			}
		}
	}()
	timeouts := DefaultTimeouts()
	// The heartbeat ceiling must be DISTINCT from the idle window. While a comment
	// is inside the ceiling window it RESETS the idle watchdog (stream.go:164-166),
	// so a ceiling equal to IdleChunk reproduces an idle timeout exactly and the
	// test cannot tell which mechanism fired — it passed through the ceiling and
	// stopped isolating the earlier regression (review finding).
	timeouts.IdleChunk = 30 * time.Millisecond
	timeouts.HeartbeatCeiling = 150 * time.Millisecond
	timeouts.TotalCallDeadline = 2 * time.Second
	sink := &syncBuffer{}
	started := time.Now()
	written, err := copyUpstreamStream(reader, sink, nil, timeouts, nil, ResolvedProfile{})
	elapsed := time.Since(started)
	if err == nil || !strings.Contains(err.Error(), "idle timeout") {
		t.Fatalf("error = %v; want an idle timeout", err)
	}
	if written != 0 {
		t.Fatalf("written = %d; keep-alive comments must not reach the caller", written)
	}
	if elapsed >= timeouts.TotalCallDeadline {
		t.Fatalf("returned after %v; the idle watchdog did not fire before the total deadline", elapsed)
	}
	// Isolation: the ceiling must be granted in full (comments are liveness up to
	// it) and then the watchdog must fire well before the total deadline. If the
	// ceiling were not enforced, comments would reset the idle watchdog forever
	// and the stream would run to TotalCallDeadline instead.
	if elapsed < timeouts.HeartbeatCeiling {
		t.Fatalf("returned after %v; the %v heartbeat ceiling must be granted in full before the watchdog may fire", elapsed, timeouts.HeartbeatCeiling)
	}
	if elapsed > 900*time.Millisecond {
		t.Fatalf("returned after %v; the heartbeat ceiling, not the total deadline, must bound a keep-alive-only stream", elapsed)
	}
}

// TestTotalCallDeadlineRecordsAttemptsAndLastFailure is the earlier acceptance
// gate for a run that retried: when the first choice fails and the next one
// dribbles keep-alives until the total deadline, the returned error must name
// the deadline, carry the attempt count and the last failure classification,
// and the routing log must record both attempts.
func TestTotalCallDeadlineRecordsAttemptsAndLastFailure(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	var failingCalls, dribbleCalls atomic.Int32
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		failingCalls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failing.Close()
	dribble := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dribbleCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		if flusher != nil {
			flusher.Flush()
		}
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-ticker.C:
				if _, err := w.Write([]byte(": keep-alive\n\n")); err != nil {
					return
				}
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
	}))
	defer dribble.Close()
	timeouts := DefaultTimeouts()
	timeouts.IdleChunk = time.Second
	timeouts.TotalCallDeadline = 80 * time.Millisecond
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", failing.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", dribble.URL, 1)
	var events []RoutingEvent
	router := NewRouter(mustParse(t, doc), WithTimeouts(timeouts), WithLogger(func(event RoutingEvent) { events = append(events, event) }))
	sink := &syncBuffer{}
	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	if !errors.Is(err, ErrTotalCallDeadlineExceeded) {
		t.Fatalf("error = %v; want %v", err, ErrTotalCallDeadlineExceeded)
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || !exhausted.Deadline {
		t.Fatalf("error = %v; want a deadline *ExhaustedError", err)
	}
	if len(exhausted.Attempted) != 2 {
		t.Fatalf("attempts = %d; want 2", len(exhausted.Attempted))
	}
	if exhausted.Attempted[0].Category != FailureServer {
		t.Fatalf("first failure = %q; want %q", exhausted.Attempted[0].Category, FailureServer)
	}
	if exhausted.Attempted[1].Category != FailureTimeout {
		t.Fatalf("last failure = %q; want %q", exhausted.Attempted[1].Category, FailureTimeout)
	}
	if failingCalls.Load() != 1 || dribbleCalls.Load() != 1 {
		t.Fatalf("calls = %d/%d; want 1/1", failingCalls.Load(), dribbleCalls.Load())
	}
	if len(events) != 2 {
		t.Fatalf("events = %#v; want 2", events)
	}
	if events[0].Outcome != "fallback" || events[0].Failure != FailureServer {
		t.Fatalf("first event = %#v", events[0])
	}
	if events[1].Outcome != "deadline" || events[1].Failure != FailureTimeout {
		t.Fatalf("last event = %#v", events[1])
	}
}

func TestContentDeltaDetection(t *testing.T) {
	cases := map[string]bool{
		`{"choices":[{"delta":{"role":"assistant"}}]}`:          false,
		`{"choices":[{"delta":{"content":""}}]}`:                false,
		`{"choices":[{"delta":{"content":"x"}}]}`:               true,
		`{"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}`:  true,
		`{"choices":[{"delta":{"reasoning_content":"think"}}]}`: false,
		`{"choices":[{"delta":{"reasoning":"think"}}]}`:         false,
		`{"choices":[{"delta":{},"finish_reason":"stop"}]}`:     false,
		`{"choices":[],"usage":{"total_tokens":1}}`:             false,
		`[DONE]`:   false,
		`not json`: false,
	}
	for payload, want := range cases {
		if got := isContentBearingDelta([]byte(payload)); got != want {
			t.Fatalf("isContentBearingDelta(%s) = %v; want %v", payload, got, want)
		}
	}
}

// TestCopyUpstreamStreamDiscardsFramingOnlyStreams is the earlier R2 MEDIUM 6
// gate at the stream boundary: a stream that emitted ONLY reasoning framing and
// then either `[DONE]` or an abrupt end wrote NOTHING (written == 0, sink empty),
// so ExecuteStream falls back instead of reporting an empty success.
func TestCopyUpstreamStreamDiscardsFramingOnlyStreams(t *testing.T) {
	router := NewRouter(mustParse(t, testConfigJSON))
	reasoning := "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"thinking...\"}}]}\n\n"
	for label, upstream := range map[string]string{
		"reasoning then [DONE]": reasoning + "data: [DONE]\n\n",
		"reasoning then EOF":    reasoning,
		"role then [DONE]":      "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\ndata: [DONE]\n\n",
	} {
		sink := &syncBuffer{}
		written, err := copyUpstreamStream(strings.NewReader(upstream), sink, nil, DefaultTimeouts(), router, ResolvedProfile{})
		if err == nil {
			t.Fatalf("%s: a framing-only stream was reported as success", label)
		}
		if written != 0 || sink.String() != "" {
			t.Fatalf("%s: written = %d, delivered = %q; want nothing delivered", label, written, sink.String())
		}
	}
}

// TestExecuteStreamFallsBackOnFramingOnlyCompletion proves the fallback itself:
// a provider that never produced a content or tool_calls delta is replaced by
// the next provider in the same invocation, and none of its held-back frames
// reach the caller.
func TestExecuteStreamFallsBackOnFramingOnlyCompletion(t *testing.T) {
	for label, upstream := range map[string]string{
		"role and usage frames": "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n" +
			"data: {\"choices\":[],\"usage\":{\"total_tokens\":4242}}\n\n" +
			"data: [DONE]\n\n",
		"a reasoning-only frame": "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"thinking...\"}}]}\n\n" +
			"data: [DONE]\n\n",
	} {
		t.Run(label, func(t *testing.T) {
			t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
			t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
			var firstCalls, secondCalls atomic.Int32
			framing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				firstCalls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(upstream))
				if flusher, ok := w.(http.Flusher); ok {
					flusher.Flush()
				}
			}))
			t.Cleanup(framing.Close)
			healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				secondCalls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(sseStream))
			}))
			t.Cleanup(healthy.Close)
			doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", framing.URL, 1)
			doc = strings.Replace(doc, "https://openrouter.ai/api/v1", healthy.URL, 1)
			router := NewRouter(mustParse(t, doc))
			sink := &syncBuffer{}
			result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
			if err != nil {
				t.Fatalf("a framing-only completion disabled fallback: %v", err)
			}
			if result.Meta.Provider != "openrouter" || !result.Meta.Fallback {
				t.Fatalf("meta = %#v; want a fallback to openrouter", result.Meta)
			}
			if firstCalls.Load() != 1 || secondCalls.Load() != 1 {
				t.Fatalf("calls = %d/%d", firstCalls.Load(), secondCalls.Load())
			}
			if strings.Contains(sink.String(), "thinking...") || strings.Contains(sink.String(), "4242") {
				t.Fatalf("the failed attempt's held-back frames reached the caller:\n%s", sink.String())
			}
			if !strings.Contains(sink.String(), `"content":"hello"`) {
				t.Fatalf("the fallback attempt's stream was not delivered:\n%s", sink.String())
			}
		})
	}
}

// TestExecuteStreamFallsBackOnPreContentBufferOverflow is the earlier R3 MEDIUM 3
// gate: a provider that streams reasoning-only framing past the pre-content
// buffer bound produced NO answer, so the attempt must fail with written == 0
// and fall back — the held-back frames must never be committed.
func TestExecuteStreamFallsBackOnPreContentBufferOverflow(t *testing.T) {
	frame := "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"thinking...\"}}]}\n\n"
	// The limit is configuration, so the fixture is sized from the
	// EFFECTIVE bound rather than a duplicated constant.
	limit := DefaultTimeouts().EffectivePreContentLimit()
	frameCount := int(limit)/len(frame) + 64
	overflowing := strings.Repeat(frame, frameCount)
	if int64(len(overflowing)) <= limit {
		t.Fatalf("fixture is only %d bytes; it must exceed the %d-byte bound", len(overflowing), limit)
	}

	// The boundary itself: nothing is delivered, and the error is pre-content.
	sink := &syncBuffer{}
	written, err := copyUpstreamStream(strings.NewReader(overflowing), sink, nil, DefaultTimeouts(), NewRouter(mustParse(t, testConfigJSON)), ResolvedProfile{})
	if err == nil {
		t.Fatal("a reasoning-only stream past the buffer bound was reported as success")
	}
	if written != 0 || sink.String() != "" {
		t.Fatalf("written = %d, delivered = %d bytes; want nothing delivered", written, len(sink.String()))
	}

	// And the fallback it exists to enable, end to end.
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	var firstCalls, secondCalls atomic.Int32
	overflow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		firstCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(overflowing))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
	}))
	t.Cleanup(overflow.Close)
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secondCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(sseStream))
	}))
	t.Cleanup(healthy.Close)
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", overflow.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", healthy.URL, 1)
	router := NewRouter(mustParse(t, doc))
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err != nil {
		t.Fatalf("pre-content buffer overflow disabled fallback: %v", err)
	}
	if result.Meta.Provider != "openrouter" || !result.Meta.Fallback || firstCalls.Load() != 1 || secondCalls.Load() != 1 {
		t.Fatalf("meta = %#v, calls = %d/%d; want a single fallback to openrouter", result.Meta, firstCalls.Load(), secondCalls.Load())
	}
}

// TestExecuteStreamFallsBackAfterRoleOnlyFrameThenDisconnect is the earlier R1
// MEDIUM 6 gate: a role-only frame is NOT content, so a provider that sends one
// and then drops the connection must still fall back. The held-back frame is
// discarded — the caller must never see the failed attempt's bytes.
func TestExecuteStreamFallsBackAfterRoleOnlyFrameThenDisconnect(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	var firstCalls, secondCalls atomic.Int32
	roleOnlyThenDrop := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		firstCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n"))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		// Abrupt disconnect: no content, no [DONE].
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			return
		}
		connection, _, err := hijacker.Hijack()
		if err == nil {
			_ = connection.Close()
		}
	}))
	defer roleOnlyThenDrop.Close()
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secondCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(sseStream))
	}))
	defer healthy.Close()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", roleOnlyThenDrop.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", healthy.URL, 1)
	router := NewRouter(mustParse(t, doc))
	sink := &syncBuffer{}
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	if err != nil {
		t.Fatalf("a role-only frame disabled fallback: %v", err)
	}
	if result.Meta.Provider != "openrouter" || !result.Meta.Fallback {
		t.Fatalf("meta = %#v; want a fallback to openrouter", result.Meta)
	}
	if firstCalls.Load() != 1 || secondCalls.Load() != 1 {
		t.Fatalf("calls = %d/%d", firstCalls.Load(), secondCalls.Load())
	}
	if got := strings.Count(sink.String(), `"role":"assistant"`); got != 1 {
		t.Fatalf("the failed attempt's held-back frame reached the caller (%d role frames):\n%s", got, sink.String())
	}
	if !strings.Contains(sink.String(), `"content":"hello"`) {
		t.Fatalf("the fallback attempt's stream was not delivered:\n%s", sink.String())
	}
}
