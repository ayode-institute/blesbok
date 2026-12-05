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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// ----------------------------------------------------------------------------
// raise the pre-content hold-back limit to 16 MiB, record the EFFECTIVE
// limit alongside the actual buffered bytes, classify a local overflow as
// response_buffer_overflow (not network), and exempt that one category from
// provider-health cooldown while leaving every other category untouched.
// ----------------------------------------------------------------------------

// overflowReasoningPrefix/Suffix wrap one non-content reasoning delta, so a
// fixture whose delta carries no content is held back until a content delta
// arrives.
const (
	overflowReasoningPrefix = `data: {"choices":[{"index":0,"delta":{"reasoning_content":"`
	overflowReasoningSuffix = "\"}}]}\n\n"
)

// overflowFrameOfSize returns ONE complete SSE frame of exactly total bytes
// whose only delta is reasoning_content. A frame of this shape is non-content,
// so the reader holds back every byte of it.
func overflowFrameOfSize(t *testing.T, total int) string {
	t.Helper()
	padding := total - len(overflowReasoningPrefix) - len(overflowReasoningSuffix)
	if padding < 1 {
		t.Fatalf("cannot build a %d-byte frame below the %d-byte wrapper", total, len(overflowReasoningPrefix)+len(overflowReasoningSuffix))
	}
	return overflowReasoningPrefix + strings.Repeat("r", padding) + overflowReasoningSuffix
}

// overflowContentTrailer is the first CONTENT-bearing delta plus a clean
// terminator, so a stream that reaches it commits everything held back.
const overflowContentTrailer = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"}}]}\n\n" +
	"data: [DONE]\n\n"

// overflowCountingWriter counts delivered bytes without retaining them, which
// keeps the 16 MiB boundary fixtures from costing a second copy.
type overflowCountingWriter struct{ written int }

func (w *overflowCountingWriter) Write(data []byte) (int, error) {
	w.written += len(data)
	return len(data), nil
}

// overflowStreamServer answers every request with body as an event stream.
func overflowStreamServer(t *testing.T, body string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, body)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// overflowRouter builds a router whose providers both answer from the given
// bodies, with an optional small configured hold-back limit.
func overflowRouter(t *testing.T, vercelBody, openrouterBody string, timeouts *Timeouts, options ...RouterOption) *Router {
	t.Helper()
	vercel := overflowStreamServer(t, vercelBody)
	openrouter := overflowStreamServer(t, openrouterBody)
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", vercel.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", openrouter.URL, 1)
	allOptions := []RouterOption{}
	if timeouts != nil {
		allOptions = append(allOptions, WithTimeouts(*timeouts))
	}
	allOptions = append(allOptions, options...)
	return NewRouter(mustParse(t, doc), allOptions...)
}

// overflowSmallLimit keeps the cheap cases cheap: the 16 MiB boundary itself is
// pinned by TestPreContentBoundaryIsExactlySixteenMiB, while classification,
// telemetry and cooldown are configuration-independent properties.
func overflowSmallLimit() Timeouts {
	timeouts := DefaultTimeouts()
	timeouts.PreContentBuffer = 4 << 10
	return timeouts
}

// postOverflowStream sends one streaming orchestrator request to the gateway and
// returns the response together with its body.
func postOverflowStream(t *testing.T, gatewayURL, token string) (*http.Response, []byte) {
	t.Helper()
	payload, _ := json.Marshal(map[string]any{
		"model":    "orchestrator/deepseek-flash-max",
		"stream":   true,
		"messages": []map[string]any{{"role": "user", "content": "hi"}},
	})
	request, err := http.NewRequest(http.MethodPost, gatewayURL+"/v1/chat/completions", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	body, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return response, body
}

// waitForOverflowErrorRecord polls errors.jsonl until one complete parseable
// row exists. The handler flushes the response before recording, so reading on
// the first successful open can observe a file that is still empty.
func waitForOverflowErrorRecord(t *testing.T, dir string) ErrorRecord {
	t.Helper()
	path := filepath.Join(dir, "errors.jsonl")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(path)
		if err == nil {
			firstLine, _, _ := strings.Cut(string(raw), "\n")
			if strings.TrimSpace(firstLine) != "" {
				var record ErrorRecord
				if json.Unmarshal([]byte(firstLine), &record) == nil && record.RequestID != "" {
					return record
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("gateway wrote no parseable errors.jsonl row (dir: %v)", listDir(t, dir))
	return ErrorRecord{}
}

// TestPreContentPreliminaryOutputOverOneMiBCompletes is regression case 1: a
// healthy 200 stream whose preliminary (reasoning-only) output exceeds the OLD
// 1 MiB hold-back bound now completes under the 16 MiB limit instead of being
// aborted.
func TestPreContentPreliminaryOutputOverOneMiBCompletes(t *testing.T) {
	const oldLimit = 1 << 20
	const wantLimit int64 = 16_777_216

	if got := DefaultTimeouts().EffectivePreContentLimit(); got != wantLimit {
		t.Fatalf("default pre-content limit = %d; want %d", got, wantLimit)
	}

	framing := overflowFrameOfSize(t, oldLimit+64<<10)
	stream := framing + overflowContentTrailer
	sink := &syncBuffer{}
	stats := &StreamStats{}
	written, err := copyUpstreamStreamTraced(
		strings.NewReader(stream), sink, nil, DefaultTimeouts(),
		NewRouter(mustParse(t, testConfigJSON)), ResolvedProfile{}, stats,
	)
	if err != nil {
		t.Fatalf("a preliminary output of %d bytes (over the old 1 MiB bound) failed under the 16 MiB limit: %v", len(framing), err)
	}
	if written != len(sink.String()) || written <= oldLimit {
		t.Fatalf("written = %d (delivered %d); want the whole stream delivered", written, len(sink.String()))
	}
	body := sink.String()
	if !strings.Contains(body, `"content":"answer"`) {
		t.Fatalf("the answer never reached the caller:\n%.200s", body)
	}
	if !strings.Contains(body, `"reasoning_content"`) {
		t.Fatal("the held-back preliminary frames were not flushed at the first content delta")
	}
	if stats.PreContentBufferedBytes <= oldLimit {
		t.Fatalf("peak buffered bytes = %d; the fixture must exceed the old %d-byte bound", stats.PreContentBufferedBytes, oldLimit)
	}
	if stats.PreContentLimitBytes != wantLimit {
		t.Fatalf("recorded limit = %d; want the configured %d", stats.PreContentLimitBytes, wantLimit)
	}
}

// TestPreContentBoundaryIsExactlySixteenMiB is regression case 2: EXACTLY the
// configured limit is permitted, and one byte past it produces a pre-content
// overflow that the router classifies as response_buffer_overflow rather than
// network.
func TestPreContentBoundaryIsExactlySixteenMiB(t *testing.T) {
	const wantLimit int64 = 16_777_216

	t.Run("exactly the limit is permitted", func(t *testing.T) {
		framing := overflowFrameOfSize(t, int(wantLimit))
		if int64(len(framing)) != wantLimit {
			t.Fatalf("fixture = %d bytes; want exactly %d", len(framing), wantLimit)
		}
		stream := framing + overflowContentTrailer
		sink := &overflowCountingWriter{}
		stats := &StreamStats{}
		written, err := copyUpstreamStreamTraced(
			strings.NewReader(stream), sink, nil, DefaultTimeouts(),
			NewRouter(mustParse(t, testConfigJSON)), ResolvedProfile{}, stats,
		)
		if err != nil {
			t.Fatalf("a hold-back at exactly the configured limit was rejected: %v", err)
		}
		if written != sink.written {
			t.Fatalf("written = %d; want the %d bytes actually delivered", written, sink.written)
		}
		if int64(sink.written) <= wantLimit {
			t.Fatalf("delivered = %d bytes; want the whole held-back frame plus the answer", sink.written)
		}
		if stats.PreContentBufferedBytes != wantLimit {
			t.Fatalf("peak buffered bytes = %d; want exactly %d", stats.PreContentBufferedBytes, wantLimit)
		}
	})

	t.Run("one byte past the limit is response_buffer_overflow", func(t *testing.T) {
		t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
		t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
		framing := overflowFrameOfSize(t, int(wantLimit)+1)

		// The reader's own boundary: nothing is committed and the typed kind
		// names the hold-back, so the specific cause survives the classification.
		sink := &syncBuffer{}
		stats := &StreamStats{}
		written, err := copyUpstreamStreamTraced(
			strings.NewReader(framing), sink, nil, DefaultTimeouts(),
			NewRouter(mustParse(t, testConfigJSON)), ResolvedProfile{}, stats,
		)
		var streamErr *StreamReadError
		if !errors.As(err, &streamErr) || streamErr.Kind != StreamFailurePreContent {
			t.Fatalf("reader error = %v; want kind %q", err, StreamFailurePreContent)
		}
		if written != 0 || sink.String() != "" {
			t.Fatalf("written = %d, delivered = %d bytes; want nothing delivered", written, len(sink.String()))
		}
		if stats.PreContentBufferedBytes != wantLimit+1 {
			t.Fatalf("observed buffered bytes = %d; want %d", stats.PreContentBufferedBytes, wantLimit+1)
		}
		if stats.PreContentLimitBytes != wantLimit {
			t.Fatalf("observed limit = %d; want %d", stats.PreContentLimitBytes, wantLimit)
		}

		// The router's classification: response_buffer_overflow, never network,
		// while the specific boundary (pre_content_limit) stays on the record.
		recorder, dir := attemptTrace(t)
		router := overflowRouter(t, framing, sseStream, nil, WithAttemptRecorder(recorder.AppendAttemptRecord))
		result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
		if err != nil {
			t.Fatalf("a 16 MiB overflow must still fall back, not fail the call: %v", err)
		}
		records := readAttemptRecords(t, dir)
		if len(records) != 2 {
			t.Fatalf("attempt records = %d; want one per attempt", len(records))
		}
		overflow := records[0]
		if overflow.Failure != FailureResponseBufferOverflow || overflow.Outcome != "fallback" {
			t.Fatalf("failure/outcome = %q/%q; want %q/fallback", overflow.Failure, overflow.Outcome, FailureResponseBufferOverflow)
		}
		if overflow.Error == nil || overflow.Error.Kind != StreamFailurePreContent {
			t.Fatalf("attempt error = %+v; want kind %q", overflow.Error, StreamFailurePreContent)
		}
		if result.Meta.Provider != "openrouter" || !result.Meta.Fallback {
			t.Fatalf("result meta = %+v; want the fallback provider to serve the call", result.Meta)
		}
	})
}

// TestOverflowTelemetryRecordsEffectiveLimitAndBufferedBytes is regression case
// 3: the attempt record carries the limit ACTUALLY IN FORCE (read from
// configuration, not a duplicated constant) and the bytes the hold-back
// observed at termination.
func TestOverflowTelemetryRecordsEffectiveLimitAndBufferedBytes(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	run := func(t *testing.T, timeouts *Timeouts, wantLimit int64) AttemptRecord {
		t.Helper()
		framing := overflowFrameOfSize(t, int(wantLimit)+1024)
		recorder, dir := attemptTrace(t)
		var humanLines []string
		router := overflowRouter(t, framing, sseStream, timeouts,
			WithAttemptRecorder(recorder.AppendAttemptRecord),
			WithLogger(func(event RoutingEvent) { humanLines = append(humanLines, event.LogLine()) }),
		)
		if _, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil); err != nil {
			t.Fatalf("overflow must fall back: %v", err)
		}

		records := readAttemptRecords(t, dir)
		if len(records) != 2 {
			t.Fatalf("attempt records = %d; want one per attempt", len(records))
		}
		record := records[0]
		if record.PreContentLimitBytes != wantLimit {
			t.Fatalf("recorded limit = %d; want the effective %d", record.PreContentLimitBytes, wantLimit)
		}
		if record.PreContentBufferedBytes <= wantLimit {
			t.Fatalf("recorded buffered bytes = %d; want more than the %d-byte limit", record.PreContentBufferedBytes, wantLimit)
		}
		if record.Deadlines.PreContentBufferBytes != wantLimit {
			t.Fatalf("deadlines block reports %d; want the effective %d", record.Deadlines.PreContentBufferBytes, wantLimit)
		}
		if record.Duration == "" {
			t.Fatal("attempt duration was not recorded")
		}
		if duration, err := time.ParseDuration(record.Duration); err != nil || duration <= 0 {
			t.Fatalf("attempt duration %q is not a measured duration: %v", record.Duration, err)
		}
		if len(humanLines) == 0 || !strings.Contains(humanLines[0],
			fmt.Sprintf("pre_content_limit_bytes=%d pre_content_buffered_bytes=%d", wantLimit, record.PreContentBufferedBytes)) {
			t.Fatalf("human attempt line lost the hold-back accounting: %v", humanLines)
		}
		return record
	}

	t.Run("default configuration", func(t *testing.T) {
		run(t, nil, DefaultTimeouts().EffectivePreContentLimit())
	})

	t.Run("configured limit is read from configuration", func(t *testing.T) {
		// A NON-default value proves the record reports the configuration in
		// force instead of a second logging constant.
		timeouts := DefaultTimeouts()
		timeouts.PreContentBuffer = 1 << 20
		run(t, &timeouts, 1<<20)
	})
}

// TestOverflowDoesNotPenalizeProviderHealth is regression case 4: a local
// hold-back overflow must not cool the provider down, so a subsequent request
// still considers it — while every other failure category keeps its cooldown.
func TestOverflowDoesNotPenalizeProviderHealth(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	framing := overflowFrameOfSize(t, (4<<10)+1024)
	timeouts := overflowSmallLimit()
	router := overflowRouter(t, framing, framing, &timeouts)
	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("error = %v; want a two-provider exhaustion", err)
	}
	if len(exhausted.Attempted) != 2 {
		t.Fatalf("attempts = %d; want both providers attempted", len(exhausted.Attempted))
	}
	for _, attempt := range exhausted.Attempted {
		if attempt.Category != FailureResponseBufferOverflow {
			t.Fatalf("attempt category = %q; want %q", attempt.Category, FailureResponseBufferOverflow)
		}
	}
	for _, provider := range []string{"vercel", "openrouter"} {
		if until, cooling := router.CooldownUntil(provider, ""); cooling {
			t.Fatalf("%s is cooling down until %s after a LOCAL buffer overflow", provider, until)
		}
	}
	eligible, skipped, orderErr := router.Order("orchestrator")
	if orderErr != nil {
		t.Fatalf("order: %v", orderErr)
	}
	if len(eligible) != 2 {
		t.Fatalf("eligible = %d, skipped = %+v; the next request must still consider both providers", len(eligible), skipped)
	}

	t.Run("every other category still cools down", func(t *testing.T) {
		profile := ResolvedProfile{Provider: "vercel", Profile: "deepseek-flash-max", ModelID: "deepseek/deepseek-v4.1-flash-1017"}
		for _, category := range []string{FailureNetwork, FailureTimeout, FailureServer} {
			fresh := NewRouter(mustParse(t, testConfigJSON))
			fresh.applyCooldown(profile, AttemptError{Category: category},
				attemptFacts{ParentState: ContextState{State: "active"}})
			if _, cooling := fresh.CooldownUntil("vercel", ""); !cooling {
				t.Fatalf("category %q no longer applies a provider cooldown", category)
			}
		}
		exempt := NewRouter(mustParse(t, testConfigJSON))
		exempt.applyCooldown(profile, AttemptError{Category: FailureResponseBufferOverflow},
			attemptFacts{ParentState: ContextState{State: "active"}})
		if _, cooling := exempt.CooldownUntil("vercel", ""); cooling {
			t.Fatal("the overflow exemption leaked into the cooldown switch")
		}
	})
}

// TestOverflowFallbackAttributionAndCallerError is regression case 5: a
// successful fallback never replays held-back frames or delivered content, a
// terminal overflow keeps its specific cause in the caller-visible error, and a
// MIXED exhaustion keeps each attempt's own cause.
func TestOverflowFallbackAttributionAndCallerError(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	t.Run("overflow falls back without replaying held-back frames", func(t *testing.T) {
		framing := overflowFrameOfSize(t, (4<<10)+1024)
		timeouts := overflowSmallLimit()
		var firstCalls, secondCalls atomic.Int32
		overflow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			firstCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, framing)
		}))
		t.Cleanup(overflow.Close)
		healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			secondCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, sseStream)
		}))
		t.Cleanup(healthy.Close)
		doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", overflow.URL, 1)
		doc = strings.Replace(doc, "https://openrouter.ai/api/v1", healthy.URL, 1)
		router := NewRouter(mustParse(t, doc), WithTimeouts(timeouts))
		sink := &syncBuffer{}
		result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
		if err != nil {
			t.Fatalf("overflow disabled fallback: %v", err)
		}
		if result.Meta.Provider != "openrouter" || !result.Meta.Fallback || firstCalls.Load() != 1 || secondCalls.Load() != 1 {
			t.Fatalf("meta = %+v, calls = %d/%d; want one fallback to openrouter", result.Meta, firstCalls.Load(), secondCalls.Load())
		}
		body := sink.String()
		if strings.Contains(body, "reasoning_content") {
			t.Fatalf("the failed attempt's held-back frames reached the caller:\n%.200s", body)
		}
		if strings.Count(body, `"content":"hello"`) != 1 {
			t.Fatalf("the fallback stream was delivered %d times; want exactly once", strings.Count(body, `"content":"hello"`))
		}
	})

	t.Run("terminal overflow preserves its cause in the caller-visible error", func(t *testing.T) {
		const token = "test-token-0123456789abcdef"
		framing := overflowFrameOfSize(t, (4<<10)+1024)
		timeouts := overflowSmallLimit()
		router := overflowRouter(t, framing, framing, &timeouts)
		server, err := NewServer(router.cfg, router, token)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		dir := t.TempDir()
		server.SetTrace(&PayloadRecorder{Dir: dir})
		gateway := httptest.NewServer(server.Handler())
		t.Cleanup(gateway.Close)

		response, body := postOverflowStream(t, gateway.URL, token)
		if response.StatusCode != http.StatusBadGateway {
			t.Fatalf("status = %d; want 502", response.StatusCode)
		}
		if got := response.Header.Get("X-ModelRouter-Last-Failure"); got != FailureResponseBufferOverflow {
			t.Fatalf("last-failure header = %q; want %q", got, FailureResponseBufferOverflow)
		}
		var envelope struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(body, &envelope); err != nil {
			t.Fatalf("error body is not JSON: %v (%s)", err, body)
		}
		if envelope.Error.Code != "all_providers_failed" {
			t.Fatalf("code = %q; want the unchanged all_providers_failed", envelope.Error.Code)
		}
		if !strings.Contains(envelope.Error.Message, FailureResponseBufferOverflow) {
			t.Fatalf("caller-visible message lost the specific cause: %q", envelope.Error.Message)
		}
		if !strings.Contains(envelope.Error.Message, "pre-content buffer limit") {
			t.Fatalf("caller-visible message lost the boundary's own detail: %q", envelope.Error.Message)
		}

		record := waitForOverflowErrorRecord(t, dir)
		if record.Category != FailureResponseBufferOverflow {
			t.Fatalf("error row category = %q; want %q", record.Category, FailureResponseBufferOverflow)
		}
		if record.FailureKind != StreamFailurePreContent {
			t.Fatalf("error row failure_kind = %q; want %q", record.FailureKind, StreamFailurePreContent)
		}
		if len(record.AttemptMessages) != 2 {
			t.Fatalf("attempt messages = %v; want one per attempt", record.AttemptMessages)
		}
	})

	t.Run("mixed causes keep each attempt's own cause", func(t *testing.T) {
		framing := overflowFrameOfSize(t, (4<<10)+1024)
		timeouts := overflowSmallLimit()
		failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		t.Cleanup(failing.Close)
		overflow := overflowStreamServer(t, framing)
		doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", overflow.URL, 1)
		doc = strings.Replace(doc, "https://openrouter.ai/api/v1", failing.URL, 1)
		recorder, dir := attemptTrace(t)
		router := NewRouter(mustParse(t, doc),
			WithTimeouts(timeouts),
			WithAttemptRecorder(recorder.AppendAttemptRecord),
		)
		_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
		var exhausted *ExhaustedError
		if !errors.As(err, &exhausted) {
			t.Fatalf("error = %v; want an exhaustion", err)
		}
		if len(exhausted.Attempted) != 2 {
			t.Fatalf("attempts = %d; want 2", len(exhausted.Attempted))
		}
		if exhausted.Attempted[0].Category != FailureResponseBufferOverflow {
			t.Fatalf("first attempt category = %q; want %q", exhausted.Attempted[0].Category, FailureResponseBufferOverflow)
		}
		if exhausted.Attempted[1].Category != FailureServer {
			t.Fatalf("second attempt category = %q; want %q", exhausted.Attempted[1].Category, FailureServer)
		}
		// Each attempt keeps its own cause: the mixed outcome is NOT collapsed
		// into "overflow" and the caller can read both.
		if message := err.Error(); !strings.Contains(message, FailureResponseBufferOverflow) || !strings.Contains(message, FailureServer) {
			t.Fatalf("exhaustion message collapsed the causes: %q", message)
		}
		record := BuildErrorRecord(err, "mixed-key", http.StatusBadGateway, time.Minute, StatsFromError(err))
		if record.Category != FailureServer || record.FailureAttempt != 2 || record.FailureKind != "http_status" {
			t.Fatalf("error row = %+v; want the LAST attempt's own cause", record)
		}
		if len(record.AttemptMessages) != 2 {
			t.Fatalf("attempt messages = %v; want one per attempt", record.AttemptMessages)
		}
		if !strings.Contains(record.AttemptMessages[0], "pre-content buffer limit") {
			t.Fatalf("first attempt message = %q; want the overflow boundary named", record.AttemptMessages[0])
		}
		if !strings.Contains(record.AttemptMessages[1], "provider service error") {
			t.Fatalf("second attempt message = %q; want the provider's own failure named", record.AttemptMessages[1])
		}
		records := readAttemptRecords(t, dir)
		if len(records) != 2 || records[0].Failure != FailureResponseBufferOverflow || records[1].Failure != FailureServer {
			t.Fatalf("attempt records = %+v; want each attempt's own category", records)
		}
	})

	t.Run("no replay after content", func(t *testing.T) {
		var firstCalls, secondCalls atomic.Int32
		committing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			firstCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"delivered-once\"}}]}\n\n")
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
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
		}))
		t.Cleanup(committing.Close)
		healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			secondCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, sseStream)
		}))
		t.Cleanup(healthy.Close)
		doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", committing.URL, 1)
		doc = strings.Replace(doc, "https://openrouter.ai/api/v1", healthy.URL, 1)
		router := NewRouter(mustParse(t, doc))
		sink := &syncBuffer{}
		_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
		var partial *PartialStreamError
		if !errors.As(err, &partial) {
			t.Fatalf("error = %v; want *PartialStreamError after committed output", err)
		}
		if partial.Attempt.Category != FailurePartial {
			t.Fatalf("partial attempt category = %q; want %q", partial.Attempt.Category, FailurePartial)
		}
		if secondCalls.Load() != 0 {
			t.Fatal("the router switched provider after content was delivered")
		}
		if firstCalls.Load() != 1 {
			t.Fatalf("first provider calls = %d; want 1", firstCalls.Load())
		}
		if count := strings.Count(sink.String(), "delivered-once"); count != 1 {
			t.Fatalf("committed content appeared %d times; replay is forbidden", count)
		}
	})
}
