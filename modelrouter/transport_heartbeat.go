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
	"sync"
	"time"
)

// DefaultTransportHeartbeatInterval is how often the gateway emits an SSE
// COMMENT frame to the CALLER while it is holding back a provider's pre-content
// framing.
//
// It is an EMISSION interval, not a deadline: it bounds nothing, cancels
// nothing, and replaces no existing budget. Every Timeouts field — dial, first
// byte, idle chunk, heartbeat ceiling, total call deadline — keeps its current
// value, and the consumer's own budgets are untouched.
//
// One second because the measured consumer is OpenCode v2.0.26, whose HTTP
// transport applies a chunk-inactivity window to a streaming response.
// measured that comments are accepted while awaiting model output and that
// `500 ms × 5 s` of heartbeats produced a successful answer with ZERO heartbeat
// text in it. A one-second cadence is comfortably inside that window while
// costing 15 bytes per second.
const DefaultTransportHeartbeatInterval = time.Second

// transportHeartbeatFrame is the exact SSE comment the gateway emits. It is a
// COMMENT (`:`-prefixed), never a `data:` frame: the SSE decoder used by the
// consumer's stream parser emits events only for data payloads, so a comment
// cannot be decoded as a chunk, cannot be mistaken for content, and cannot
// reach the answer text.
const transportHeartbeatFrame = ": keep-alive\n\n"

// TransportCommit is the pair of commitment instants the heartbeat design keeps
// DISTINCT: the moment the HTTP response was committed to the
// caller, and the moment PROVIDER CONTENT was committed. "Response headers
// committed" is not "provider content committed" — heartbeats create the former
// and must never create the latter.
type TransportCommit struct {
	// HeadersCommitted reports whether any byte of the SSE response reached the
	// caller, which is the point after which a status line can no longer be
	// corrected and a failure must be signalled IN-STREAM.
	HeadersCommitted bool `json:"headers_committed"`
	// ContentCommitted reports whether a content or tool_calls delta was
	// delivered. This — not HeadersCommitted — is the fallback boundary and the
	// no-replay boundary.
	ContentCommitted bool `json:"content_committed"`
	// Heartbeats is how many comment frames the gateway emitted to the caller.
	Heartbeats int `json:"transport_heartbeats"`
	// HeadersCommittedAt/ContentCommittedAt are the instants those two
	// commitments happened. BufferingDuration is the gap between them: how long
	// the caller was held open with heartbeats before the answer began.
	HeadersCommittedAt time.Time     `json:"-"`
	ContentCommittedAt time.Time     `json:"-"`
	BufferingDuration  time.Duration `json:"buffering_duration"`
}

// errStreamDelivery marks failed downstream delivery while preserving its cause.
var errStreamDelivery = errors.New("downstream stream delivery failed")

// streamEgress is the ONE downstream write boundary of a streaming call. It
// exists because two goroutines now write to the caller — the provider stream
// reader (content) and the transport-heartbeat ticker (comments) — and the
// caller's ResponseWriter is not safe for concurrent use.
//
// It also owns the distinction the design turns on: a heartbeat commits the
// RESPONSE but never content, so it must not move the fallback boundary, must
// not count as output for the no-replay rule, and must stop the instant content
// is committed or the call ends.
type streamEgress struct {
	mu       sync.Mutex
	w        io.Writer
	flush    func()
	commit   TransportCommit
	closed   bool
	writeErr error
	// Installed before any writer starts; cancellation ends provider work as
	// soon as downstream delivery fails, including in the heartbeat worker.
	onWriteError func(error)
	// withheldSuppression records that the no-replay declaration could not ride
	// the response headers because a HEARTBEAT committed them before any content
	// existed. It is the egress's own observation: the first
	// byte written to the caller closes the header channel FOREVER, and a
	// heartbeat is such a byte while content is not the thing it carried.
	withheldSuppression bool
}

func newStreamEgress(w io.Writer, flush func()) *streamEgress {
	return &streamEgress{w: w, flush: flush}
}

// Write is the CONTENT path: the provider stream reader hands it bytes it has
// already decided are content-bearing (the held-back framing flushed at the
// first content delta, then the rest of the stream). It returns the number of
// bytes the caller accepted, so a short or failed write stays visible.
func (e *streamEgress) Write(data []byte) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.writeLocked(data)
}

func (e *streamEgress) writeLocked(data []byte) (n int, err error) {
	// HTTP normally recovers this sentinel in the handler goroutine. Heartbeat
	// writes also run in a worker, so contain the same response-abort contract
	// here without swallowing programming panics or reporting delivered frames.
	// ExecuteStream carries the sticky abort to the HTTP handler after joining
	// the heartbeat worker; containment must never turn an abort into success.
	defer func() {
		if value := recover(); value != nil {
			if value != http.ErrAbortHandler {
				panic(value)
			}
			// A flush can abort after Write already returned a concrete error.
			// Preserve that cause and the HTTP abort signal for the handler.
			hadWriteError := e.writeErr != nil
			err = errors.Join(e.writeErr, http.ErrAbortHandler)
			e.writeErr = err
			if !hadWriteError && e.onWriteError != nil {
				e.onWriteError(err)
			}
		}
	}()
	if e.writeErr != nil {
		return 0, e.writeErr
	}
	if e.closed {
		return 0, io.ErrClosedPipe
	}
	n, err = e.w.Write(data)
	if err == nil && n < len(data) {
		err = io.ErrShortWrite
	}
	now := time.Now()
	if n > 0 && !e.commit.HeadersCommitted {
		e.commit.HeadersCommitted = true
		e.commit.HeadersCommittedAt = now
	}
	if err != nil && e.writeErr == nil {
		e.writeErr = err
		if e.onWriteError != nil {
			e.onWriteError(err)
		}
	}
	if e.flush != nil {
		e.flush()
	}
	return n, err
}

// WriteError is read after heartbeat emission has stopped. It preserves a
// failed asynchronous flush across later terminal-frame and content writes.
func (e *streamEgress) WriteError() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.writeErr
}

// contentCommitObserver is implemented by a downstream sink that must know the
// instant the caller's ANSWER begins. Retry suppression is only true from that
// instant: before content the caller has been handed
// nothing, so a replay can still produce the whole answer and must not be
// forbidden; the header that says so can only be written once, when the response
// is committed.
type contentCommitObserver interface {
	observeContentCommitted()
}

// MarkContentCommitted closes the pre-content window. It is called at the exact
// instant the reader decides a content/tool_calls delta has been delivered,
// BEFORE that delta is written, so no heartbeat can slip in between the decision
// and the write.
func (e *streamEgress) MarkContentCommitted() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.commit.ContentCommitted {
		return
	}
	e.commit.ContentCommitted = true
	e.commit.ContentCommittedAt = time.Now()
	// The header channel closes at the FIRST byte the caller receives, and a
	// heartbeat is such a byte while carrying no content. If one already went
	// out, `X-Should-Retry: false` can never be declared for this call, so the
	// no-replay declaration has to travel in-band when the stream breaks. Content committing FIRST is the other direction: the header
	// can still be decided from it, and the response will carry the declaration.
	e.withheldSuppression = e.commit.HeadersCommitted
	// The sink is told BEFORE the first content byte reaches it, which is the
	// only ordering in which a response header can still be decided from this
	// fact.
	if observer, ok := e.w.(contentCommitObserver); ok {
		observer.observeContentCommitted()
	}
}

// suppressionWithheld reports that this call's retry suppression must be
// delivered IN-BAND: the response headers were already committed by a heartbeat
// before content existed, so no header can be added now.
// The stream therefore ends with the 4xx terminal frame rather than `[DONE]`.
func (e *streamEgress) suppressionWithheld() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.withheldSuppression
}

// WriteHeartbeat emits one comment frame, or reports false when the pre-content
// window has already closed (content committed, or the call ended). It never
// counts toward delivered content.
func (e *streamEgress) WriteHeartbeat() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed || e.commit.ContentCommitted || e.writeErr != nil {
		return false
	}
	if _, err := e.writeLocked([]byte(transportHeartbeatFrame)); err != nil {
		return false
	}
	e.commit.Heartbeats++
	return true
}

// WriteTerminalError writes the in-stream terminal frame pair
// (`data: {"error":…}` then `data: [DONE]`) that makes a post-commit failure a
// representable outcome for the consumer. It is only legal while no CONTENT has
// been committed: the `[DONE]` terminator is the parser's SUCCESS signal, so
// writing it after content would present a truncated answer as a complete
// stream. A post-content failure still needs a terminal classification for the
// caller (see writePartialStreamTerminalFrame), but it is expressed as the error
// frame ALONE.
func (e *streamEgress) WriteTerminalError(payload []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed || e.commit.ContentCommitted {
		return nil
	}
	if _, err := e.writeLocked([]byte("data: ")); err != nil {
		return err
	}
	if _, err := e.writeLocked(payload); err != nil {
		return err
	}
	if _, err := e.writeLocked([]byte("\n\n")); err != nil {
		return err
	}
	_, err := e.writeLocked([]byte("data: [DONE]\n\n"))
	return err
}

// Close ends the emission window. Callers must stop the ticker BEFORE closing so
// no write can be in flight when the HTTP handler returns.
func (e *streamEgress) Close() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closed = true
}

// CommitState returns the current commitment snapshot. It is what the attempt
// and call records render, so headers-committed and content-committed stay
// separately observable.
func (e *streamEgress) CommitState() TransportCommit {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.commit.HeadersCommitted && e.commit.ContentCommitted {
		e.commit.BufferingDuration = e.commit.ContentCommittedAt.Sub(e.commit.HeadersCommittedAt)
	}
	return e.commit
}

// terminalStreamErrorFrame is the wire shape of the terminal in-stream failure.
type terminalStreamErrorFrame struct {
	Error struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    int    `json:"code"`
	} `json:"error"`
	// Resume names the recorded call this frame terminates, so a consumer that
	// already parses this frame can ASK FOR THE SAME BODY BACK and replay it
	// instead of paying for the whole turn again. It is present only when the
	// gateway has a resume root and a recorded run to resolve against; a consumer
	// must treat its absence as "this call is not resumable", never as an error.
	Resume *streamResumeReference `json:"resume,omitempty"`
}

// streamResumeReference is the pair POST /v1/resume accepts. `run` is relative to
// the gateway's resume root, and `req_id` names one recorded call inside it.
type streamResumeReference struct {
	Run   string `json:"run"`
	ReqID string `json:"req_id"`
}

// terminalStreamErrorPayload is the exact JSON body of the terminal frame. It is
// separated from emission so a test can assert the shape the consumer's parser
// sees without re-deriving it from string literals.
//
// The SHAPE is not invented here: it is the OpenAI-compatible error envelope that
// OpenCode v2.0.26's own stream parser decodes as an error event
// (`packages/ai/src/protocols/openai-chat.ts`, `if (event.error)`), which it then
// classifies. The numeric `code` is deliberately in the 4xx band, which
// `classifyProviderFailure` maps to a deterministic (non-retryable) rejection, so
// `isRetryable` returns false and the caller's turn ENDS instead of replaying the
// whole request. That in-band classification is the ONLY terminal signal this
// frame can rely on: it is written while no content has been committed, so the
// response cannot also claim `X-Should-Retry: false`, which is scoped to the
// no-replay boundary (see deferredStreamWriter.commitStatus).
// Both facts, the parser source they come from, and the measured experiment that
// established them are recorded.
func terminalStreamErrorPayload(message string) ([]byte, error) {
	if message == "" {
		message = "all model providers failed"
	}
	var frame terminalStreamErrorFrame
	frame.Error.Message = message
	frame.Error.Type = "all_providers_failed"
	frame.Error.Code = 422
	return json.Marshal(frame)
}

// writeTerminalStreamError renders and emits the terminal in-stream failure.
func writeTerminalStreamError(egress *streamEgress, message string) error {
	payload, err := terminalStreamErrorPayload(message)
	if err != nil {
		return err
	}
	return egress.WriteTerminalError(payload)
}

// partialStreamTerminalFrame is the wire shape that ends a stream which broke
// AFTER provider content had already reached the caller — the shape the
// review's "heartbeat-first partial streams lose retry suppression" finding is
// about.
// Retry suppression has to reach the caller through SOME channel. A response
// header can be written only once, and when a HEARTBEAT committed the headers
// there was no content yet, so `X-Should-Retry: false` could not be declared
// (see deferredStreamWriter.commitStatus). Without this frame such a stream was
// closed with no terminal signal at all, which left the truncation to the
// consumer's ordinary retry classification: measured an abrupt
// close was retried ten times (~85 s) and a caller replay of an ALREADY
// PARTIALLY DELIVERED answer is precisely what the no-replay rule forbids.
// The client-side classification is the same one the pre-content frame relies
// on: OpenCode v2.0.26 decodes `data: {"error":…}` as an error event and
// `classifyProviderFailure` maps a 4xx code to a deterministic, NON-retryable
// rejection.
// Two constraints on the shape, both deliberate:
// - `data: [DONE]` is NOT written. After content it is the parser's SUCCESS
// terminator, and appending it would present the truncated answer as a
// complete stream — the synthesised success this whole branch exists to
// forbid.
// - No delivered byte is rewritten or replayed. The frame says only that the
// answer is incomplete, which is what the consumer would otherwise have to
// infer from a broken connection.
func partialStreamTerminalFrame(message string, resume *streamResumeReference) ([]byte, error) {
	if message == "" {
		message = "the provider stream ended before the answer was complete"
	}
	var frame terminalStreamErrorFrame
	frame.Error.Message = message
	frame.Error.Type = FailurePartial
	frame.Error.Code = 422
	frame.Resume = resume
	payload, err := json.Marshal(frame)
	if err != nil {
		return nil, err
	}
	frameBytes := make([]byte, 0, len(payload)+8)
	frameBytes = append(frameBytes, "data: "...)
	frameBytes = append(frameBytes, payload...)
	return append(frameBytes, '\n', '\n'), nil
}

// writePartialStreamTerminalFrame emits that frame to a response whose content
// was already committed. It runs after ExecuteStream has returned, by which
// point its deferred Close has shut the egress and stopped heartbeat emission, so
// the response sink is no longer written concurrently and the frame cannot
// interleave with anything.
func writePartialStreamTerminalFrame(w io.Writer, message string, resume *streamResumeReference) error {
	frame, err := partialStreamTerminalFrame(message, resume)
	if err != nil {
		return err
	}
	_, err = w.Write(frame)
	return err
}

// contentCommittedFailure reports whether err ended a stream AFTER provider
// content reached the caller — the no-replay case. Both post-content carriers
// answer it: a *PartialStreamError (the stream broke) and an *ExhaustedError
// whose commitment snapshot has content committed (the total-call deadline
// expired mid-answer).
func contentCommittedFailure(err error) bool {
	return failureCommit(err).ContentCommitted
}

// PostCommitTerminalError carries a TERMINAL attempt failure that happened after
// the caller's response was already committed by transport heartbeats.
// A bare *AttemptError cannot express that state: it holds no commitment facts,
// so the HTTP layer recorded the call as partial_stream and wrote no in-band
// frame, and the caller received HTTP 200 plus heartbeats that simply stopped.
// The terminal-frame writer (signalPostCommitFailure) is the ONLY in-band
// channel once the status line is gone, so every post-commit terminal return
// has to carry the commitment and the attempt it ended on.
type PostCommitTerminalError struct {
	Attempt AttemptError
	Commit  TransportCommit
}

// Error renders the attempt failure this carrier wraps.
func (e *PostCommitTerminalError) Error() string { return e.Attempt.Error() }

// Unwrap exposes the attempt beneath the carrier, so every existing
// classification (status mapping, recorded message, category naming) keeps
// working unchanged.
func (e *PostCommitTerminalError) Unwrap() error { return &e.Attempt }

// OutcomeStreamErrorFrame is the call-record outcome for a stream that was
// exhausted AFTER its HTTP response had been committed but BEFORE any provider
// content was committed. The caller received 200 plus the terminal error frame,
// which is neither a partial answer nor a success.
const OutcomeStreamErrorFrame = "stream_error_frame"

// postCommitNoContentFailure reports whether err ended a stream after the
// caller already held response bytes and before any answer reached it: the case
// where a status line could no longer be written and the failure had to be
// signalled IN-STREAM.
func postCommitNoContentFailure(err error) bool {
	commit := failureCommit(err)
	return commit.HeadersCommitted && !commit.ContentCommitted
}

// failureCommit renders the commitment facts a POST-COMMIT failure recorded, so
// the call record can say whether the caller had been given a response (and
// whether it had been given content) when the failure happened.
//
// The facts are READ FROM THE ERROR, never re-derived: a partial stream used to
// be rendered as a bare "both commitments happened", which silently discarded
// the heartbeat count and the buffering window the broken stream had actually
// measured. Those measurements are the whole evidence for
// how long the caller was held open, so the carrier wins.
func failureCommit(err error) TransportCommit {
	var exhausted *ExhaustedError
	if errors.As(err, &exhausted) {
		return exhausted.Commit
	}
	// A terminal attempt failure that happened after commitment carries the
	// snapshot too; without this it read as a
	// never-committed call and the record misstated the wire.
	var terminal *PostCommitTerminalError
	if errors.As(err, &terminal) {
		return terminal.Commit
	}
	var partial *PartialStreamError
	if errors.As(err, &partial) {
		commit := partial.Commit
		// A partial stream reached the caller as content BY DEFINITION — the
		// error exists only because output was already delivered — so both
		// commitments are true even for a carrier that holds no measurements.
		// The structural floor keeps the record honest without overwriting the
		// heartbeat and buffering measurements when they were carried.
		commit.HeadersCommitted = true
		commit.ContentCommitted = true
		return commit
	}
	return TransportCommit{}
}

// bufferDurationText renders the pre-content window as a duration string, empty
// when the call never buffered between the two commitments.
func bufferDurationText(commit TransportCommit) string {
	if !commit.HeadersCommitted || !commit.ContentCommitted {
		return ""
	}
	duration := commit.ContentCommittedAt.Sub(commit.HeadersCommittedAt)
	if duration <= 0 {
		return ""
	}
	return duration.String()
}

// startTransportHeartbeats runs the emission ticker for one streaming call. It
// starts only after a provider has ACCEPTED (returned 2xx response headers), so
// the pre-acceptance window keeps its existing, status-bearing failure outcome,
// and it stops the moment content is committed, the caller goes away, or the
// call ends.
func (r *Router) startTransportHeartbeats(ctx context.Context, egress *streamEgress) func() {
	interval := r.heartbeatInterval
	if interval <= 0 {
		return func() {}
	}
	done := make(chan struct{})
	var once sync.Once
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-ticker.C:
				if !egress.WriteHeartbeat() {
					return
				}
			}
		}
	}()
	return func() {
		once.Do(func() { close(done) })
		// Wait for the ticker goroutine to leave, so no write can be in flight
		// once the HTTP handler returns (a ResponseWriter must not be used after
		// that). The window is one 15-byte write.
		wg.Wait()
	}
}
