// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// a response-established socket
// read error before any content is a no-content provider outcome, not a generic
// read_failure. The measured wedge received megabytes of framing and
// reasoning, then a socket error with zero content deltas, and was reported as
// read_failure/network. These tests pin the renamed outcome, the preserved
// underlying cause, and the structural control that a failure BEFORE response
// headers keeps its transport category.
//
// Dispatcher directive 3192 extends the same tests: the outcome carries an
// explicit CAUSE (`transport` for a genuine socket failure, `timer` for our own
// contentless bound), and a transport-caused attempt keeps the provider's
// existing 30-second network cooldown instead of being treated as a healthy
// stream that merely produced nothing.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// framedThenErrorBody yields complete SSE lines and then a caller-supplied
// error, so the reader sees exactly the "bytes, no content, then socket error"
// shape the measured wedge produced.
type framedThenErrorBody struct {
	frames []string
	err    error
	index  int
}

func (b *framedThenErrorBody) Read(p []byte) (int, error) {
	if b.index < len(b.frames) {
		frame := b.frames[b.index]
		b.index++
		return copy(p, frame), nil
	}
	return 0, b.err
}

func (b *framedThenErrorBody) Close() error { return nil }

func framingThenErrorFrames() []string {
	return []string{
		": keep-alive\n",
		"\n",
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"still thinking\"}}]}\n",
		"\n",
	}
}

// TestResponseEstablishedPreContentSocketFailureIsNamed proves the reader names
// the no-content outcome for a connection reset after framing, keeps the exact
// cause, and does not wait for the contentless timer (the bound is an hour, so a
// timer-based explanation cannot pass). MUTATION KILLED: removing the
// response-established branch returns StreamFailureRead and fails the kind
// assertion.
func TestResponseEstablishedPreContentSocketFailureIsNamed(t *testing.T) {
	reset := &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	body := &framedThenErrorBody{frames: framingThenErrorFrames(), err: reset}
	timeouts := Timeouts{
		IdleChunk:         time.Hour,
		HeartbeatCeiling:  time.Hour,
		TotalCallDeadline: time.Hour,
		NoContentProgress: time.Hour,
	}
	stats := &StreamStats{}
	written, err := copyUpstreamStreamTraced(body, io.Discard, nil, timeouts, nil, ResolvedProfile{}, stats)
	if written != 0 {
		t.Fatalf("written = %d; a pre-content socket failure delivered no content", written)
	}
	var streamErr *StreamReadError
	if !errors.As(err, &streamErr) {
		t.Fatalf("error = %T (%v); want *StreamReadError", err, err)
	}
	if streamErr.Kind != StreamFailureNoContentFromProvider {
		t.Fatalf("kind = %q; want %q (the response-established pre-content branch)", streamErr.Kind, StreamFailureNoContentFromProvider)
	}
	if streamErr.NoContentCause != NoContentCauseTransport {
		t.Fatalf("cause = %q; a socket failure on an established stream is %q", streamErr.NoContentCause, NoContentCauseTransport)
	}
	if !errors.Is(streamErr.Cause, syscall.ECONNRESET) {
		t.Fatalf("cause = %v; the underlying connection reset must be preserved", streamErr.Cause)
	}
	if got := streamErr.Diagnostic().Type; got != "connection_reset" {
		t.Fatalf("diagnostic type = %q; want connection_reset", got)
	}
	if !strings.Contains(streamErr.RecordedText(), syscall.ECONNRESET.Error()) {
		t.Fatalf("recorded text = %q; the underlying cause must be recorded", streamErr.RecordedText())
	}
	if stats.BytesReceived <= 0 || stats.ContentDeltas != 0 {
		t.Fatalf("stats = %+v; the stream delivered framing and zero content deltas", stats)
	}
}

// TestResponseEstablishedPreContentUnexpectedEOFIsNamed covers the close shape a
// real httptest/HTTP connection produces (an unterminated chunked body).
func TestResponseEstablishedPreContentUnexpectedEOFIsNamed(t *testing.T) {
	body := &framedThenErrorBody{frames: framingThenErrorFrames(), err: io.ErrUnexpectedEOF}
	timeouts := Timeouts{
		IdleChunk:         time.Hour,
		HeartbeatCeiling:  time.Hour,
		TotalCallDeadline: time.Hour,
		NoContentProgress: time.Hour,
	}
	_, err := copyUpstreamStream(body, io.Discard, nil, timeouts, nil, ResolvedProfile{})
	var streamErr *StreamReadError
	if !errors.As(err, &streamErr) || streamErr.Kind != StreamFailureNoContentFromProvider {
		t.Fatalf("error = %v; want %q", err, StreamFailureNoContentFromProvider)
	}
	if streamErr.NoContentCause != NoContentCauseTransport {
		t.Fatalf("cause = %q; an unterminated body is a transport failure, want %q", streamErr.NoContentCause, NoContentCauseTransport)
	}
	if got := streamErr.Diagnostic().Type; got != "unexpected_eof" {
		t.Fatalf("diagnostic type = %q; want unexpected_eof", got)
	}
}

// TestContextTerminationBeforeContentStaysReadFailure is the cancellation
// control: a canceled read is not a provider no-content observation, so the
// cancellation-attribution logic keeps seeing read_failure.
func TestContextTerminationBeforeContentStaysReadFailure(t *testing.T) {
	body := &framedThenErrorBody{frames: framingThenErrorFrames(), err: context.Canceled}
	timeouts := Timeouts{
		IdleChunk:         time.Hour,
		HeartbeatCeiling:  time.Hour,
		TotalCallDeadline: time.Hour,
		NoContentProgress: time.Hour,
	}
	_, err := copyUpstreamStream(body, io.Discard, nil, timeouts, nil, ResolvedProfile{})
	var streamErr *StreamReadError
	if !errors.As(err, &streamErr) || streamErr.Kind != StreamFailureRead {
		t.Fatalf("error = %v; a canceled read must keep %q", err, StreamFailureRead)
	}
	if !errors.Is(streamErr.Cause, context.Canceled) {
		t.Fatalf("cause = %v; the cancellation must be preserved", streamErr.Cause)
	}
}

// framedThenAbortServer emits SSE framing and then aborts the connection with
// no terminating chunk, which the client observes as an unexpected EOF.
func framedThenAbortServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = fmt.Fprint(w, ": keep-alive\n\n")
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"still thinking\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(server.Close)
	return server
}

// TestSocketErrorAfterFramingReachesTheNamedCategoryAndWireCode drives the
// reader through the router to the caller-visible result. MUTATION KILLED:
// removing the reader branch records FailureNetwork and returns the generic
// all_providers_failed wire code.
func TestSocketErrorAfterFramingReachesTheNamedCategoryAndWireCode(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	server := framedThenAbortServer(t)

	timeouts := DefaultTimeouts()
	// Prove the contentless timer did not end this: the server aborts at once.
	timeouts.NoContentProgress = time.Hour
	timeouts.IdleChunk = 10 * time.Second
	timeouts.HeartbeatCeiling = 10 * time.Second
	timeouts.TotalCallDeadline = 10 * time.Second
	var records []AttemptRecord
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)),
		WithTimeouts(timeouts),
		WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
	)

	started := time.Now()
	sink := &syncBuffer{}
	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	if err == nil {
		t.Fatal("a pre-content socket failure was reported as success")
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("the socket failure took %s; the named outcome must not wait for the 15m bound", elapsed)
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 1 {
		t.Fatalf("error = %v; want one named attempt", err)
	}
	attempt := exhausted.Attempted[0]
	if attempt.Category != FailureNoContentFromProvider {
		t.Fatalf("category = %q; want %q (never %q)", attempt.Category, FailureNoContentFromProvider, FailureNetwork)
	}
	if kind := attempt.failureKind(); kind != StreamFailureNoContentFromProvider {
		t.Fatalf("failure kind = %q; want %q", kind, StreamFailureNoContentFromProvider)
	}
	// Directive 3192: the CAUSE is explicit and is transport, and the record
	// states it.
	if attempt.NoContentCause != NoContentCauseTransport {
		t.Fatalf("cause = %q; want %q", attempt.NoContentCause, NoContentCauseTransport)
	}
	if recorded := StreamDiagnostic(attempt.cause); recorded == nil || recorded.Type != "unexpected_eof" {
		t.Fatalf("cause diagnostic = %+v; want the preserved unexpected_eof", recorded)
	}
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want exactly one", len(records))
	}
	if records[0].BytesReceived <= 0 || records[0].ContentDeltas != 0 {
		t.Fatalf("record = %+v; want bytes_received>0 and content_deltas==0", records[0])
	}
	if records[0].NoContentCause != NoContentCauseTransport {
		t.Fatalf("record no_content_cause = %q; want %q", records[0].NoContentCause, NoContentCauseTransport)
	}
	// Directive 3192: an established stream that reset is a provider-health
	// fact, so the existing 30-second network cooldown applies.
	assertProviderNetworkCooldown(t, router, "vercel")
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
}

// TestFailureBeforeResponseHeadersIsNotNoContent is the structural control: a
// server that aborts before writing response headers never reaches the stream
// reader, so it is never renamed to the no-content kind. The H1 branch must not
// reclassify DNS/dial/TLS/first-byte failures, and the existing pre-header
// classification keeps its own cause.
func TestFailureBeforeResponseHeadersIsNotNoContent(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(server.Close)

	timeouts := DefaultTimeouts()
	timeouts.NoContentProgress = time.Hour
	timeouts.IdleChunk = 10 * time.Second
	timeouts.HeartbeatCeiling = 10 * time.Second
	timeouts.TotalCallDeadline = 10 * time.Second
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)), WithTimeouts(timeouts))

	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err == nil {
		t.Fatal("a pre-header abort was reported as success")
	}
	if calls.Load() != 1 {
		t.Fatalf("provider calls = %d; want exactly one", calls.Load())
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 1 {
		t.Fatalf("error = %v; want one transport attempt", err)
	}
	attempt := exhausted.Attempted[0]
	if attempt.Category == FailureNoContentFromProvider {
		t.Fatalf("a pre-header failure was renamed to %q: %+v", FailureNoContentFromProvider, attempt)
	}
	if attempt.NoContentCause != "" {
		t.Fatalf("cause = %q; a pre-header failure has no no-content cause", attempt.NoContentCause)
	}
	if attempt.Category != FailureNetwork && attempt.Category != FailureTimeout {
		t.Fatalf("category = %q; a pre-header failure keeps its own pre-header class (%q or %q)", attempt.Category, FailureNetwork, FailureTimeout)
	}
	if kind := attempt.failureKind(); kind == StreamFailureNoContentFromProvider {
		t.Fatalf("failure kind = %q; a pre-header failure must not be renamed", kind)
	}
	if StreamDiagnostic(attempt.cause) != nil {
		t.Fatalf("pre-header failure carried a stream diagnostic: %+v", StreamDiagnostic(attempt.cause))
	}
	// The existing cooldown is PRESERVED: a failure before the response headers is
	// the pre-header network class it always was (Directive 3192's control).
	assertProviderNetworkCooldown(t, router, "vercel")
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
	if wire.Error.Code == FailureNoContentFromProvider {
		t.Fatalf("pre-header failure was misclassified as %q", FailureNoContentFromProvider)
	}
}

// TestZeroBytePostHeaderSocketFailureIsNoContentFromProvider pins the corrected
// boundary of the H1 classification. Directive 3171's rule is a
// response-established socket read error before any content; its control is a
// failure BEFORE response headers, not an empty body after 2xx headers. A
// connection whose headers arrived and which then reset before delivering a
// single body byte is therefore the SAME provider no-content observation, and
// the underlying error is still carried untouched.
// MUTATION KILLED: restoring the delivered-bytes condition (`responseBytes > 0`)
// renames this case back to read_failure and fails the kind assertion.
func TestZeroBytePostHeaderSocketFailureIsNoContentFromProvider(t *testing.T) {
	reset := &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	body := &framedThenErrorBody{err: reset}
	timeouts := Timeouts{
		IdleChunk:         time.Hour,
		HeartbeatCeiling:  time.Hour,
		TotalCallDeadline: time.Hour,
		NoContentProgress: time.Hour,
	}
	stats := &StreamStats{}
	written, err := copyUpstreamStreamTraced(body, io.Discard, nil, timeouts, nil, ResolvedProfile{}, stats)
	if written != 0 {
		t.Fatalf("written = %d; no content was committed", written)
	}
	var streamErr *StreamReadError
	if !errors.As(err, &streamErr) {
		t.Fatalf("error = %T (%v); want *StreamReadError", err, err)
	}
	if streamErr.Kind != StreamFailureNoContentFromProvider {
		t.Fatalf("kind = %q; a zero-byte post-header socket failure is a pre-content provider outcome, want %q", streamErr.Kind, StreamFailureNoContentFromProvider)
	}
	if streamErr.NoContentCause != NoContentCauseTransport {
		t.Fatalf("cause = %q; the socket failed on an established stream, want %q", streamErr.NoContentCause, NoContentCauseTransport)
	}
	if !errors.Is(streamErr.Cause, syscall.ECONNRESET) {
		t.Fatalf("cause = %v; the connection reset must be preserved", streamErr.Cause)
	}
	if got := streamErr.Diagnostic().Type; got != "connection_reset" {
		t.Fatalf("diagnostic type = %q; want connection_reset", got)
	}
	if !strings.Contains(streamErr.RecordedText(), syscall.ECONNRESET.Error()) {
		t.Fatalf("recorded text = %q; the underlying cause must be recorded", streamErr.RecordedText())
	}
	if stats.BytesReceived != 0 || stats.ContentDeltas != 0 {
		t.Fatalf("stats = %+v; this case delivers zero body bytes and zero content", stats)
	}
}

// TestZeroBytePostHeaderSocketFailureReachesTheNamedCategoryAndWireCode is the
// behavioural companion: a real HTTP server that commits 2xx headers and then
// aborts with no body byte must reach the caller as the named no-content
// category and 502 wire code, with the socket cause preserved, an explicit
// `transport` cause, and the provider's 30-second network cooldown armed
// (Dispatcher directive 3192). MUTATION KILLED: restoring the delivered-bytes
// condition records FailureNetwork and returns the generic all_providers_failed
// wire code; dropping the cause records no cause and arms no cooldown.
func TestZeroBytePostHeaderSocketFailureReachesTheNamedCategoryAndWireCode(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(server.Close)

	timeouts := DefaultTimeouts()
	// Prove the contentless timer did not end this: the server aborts at once.
	timeouts.NoContentProgress = time.Hour
	timeouts.IdleChunk = 10 * time.Second
	timeouts.HeartbeatCeiling = 10 * time.Second
	timeouts.TotalCallDeadline = 10 * time.Second
	var records []AttemptRecord
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)),
		WithTimeouts(timeouts),
		WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
	)

	started := time.Now()
	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err == nil {
		t.Fatal("a zero-byte post-header socket failure was reported as success")
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("the socket failure took %s; the named outcome must not wait for the 15m bound", elapsed)
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 1 {
		t.Fatalf("error = %v; want one named attempt", err)
	}
	attempt := exhausted.Attempted[0]
	if attempt.Category != FailureNoContentFromProvider {
		t.Fatalf("category = %q; want %q (never %q)", attempt.Category, FailureNoContentFromProvider, FailureNetwork)
	}
	if kind := attempt.failureKind(); kind != StreamFailureNoContentFromProvider {
		t.Fatalf("failure kind = %q; want %q", kind, StreamFailureNoContentFromProvider)
	}
	if attempt.NoContentCause != NoContentCauseTransport {
		t.Fatalf("cause = %q; want %q", attempt.NoContentCause, NoContentCauseTransport)
	}
	if recorded := StreamDiagnostic(attempt.cause); recorded == nil || recorded.Type != "unexpected_eof" {
		t.Fatalf("cause diagnostic = %+v; want the preserved unexpected_eof", recorded)
	}
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want exactly one", len(records))
	}
	if records[0].BytesReceived != 0 || records[0].ContentDeltas != 0 {
		t.Fatalf("record = %+v; want bytes_received==0 and content_deltas==0", records[0])
	}
	if records[0].NoContentCause != NoContentCauseTransport {
		t.Fatalf("record no_content_cause = %q; want %q", records[0].NoContentCause, NoContentCauseTransport)
	}
	// Directive 3192: a zero-byte body after accepted 2xx headers is still an
	// established stream, so the transport cause and the network cooldown apply.
	assertProviderNetworkCooldown(t, router, "vercel")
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
}
