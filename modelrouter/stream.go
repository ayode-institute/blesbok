// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// lockedRand is a concurrency-safe permutation source, so `random` selection
// is uniform per invocation without a shared unsynchronized rand.Rand.
type lockedRand struct {
	mu   sync.Mutex
	rand *rand.Rand
}

func newLockedRand(seed int64) *lockedRand {
	return &lockedRand{rand: rand.New(rand.NewSource(seed))} //nolint:gosec // selection jitter, not crypto
}

func (l *lockedRand) shuffle(length int, swap func(i, j int)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.rand.Shuffle(length, swap)
}

// sseFrame is one downstream frame this package emits. Upstream payloads are
// forwarded verbatim (both providers speak Chat Completions, so a rewritten
// frame would only lose fields), and only synthetic termination frames are ours.
type sseFrame struct {
	data []byte
}

// writeSSEFrame writes one `data:` frame and flushes, so a caller observes
// each delta as soon as it arrives.
func writeSSEFrame(w io.Writer, flush func(), payload []byte) (int, error) {
	var buffer bytes.Buffer
	buffer.WriteString("data: ")
	buffer.Write(payload)
	buffer.WriteString("\n\n")
	written, err := w.Write(buffer.Bytes())
	if flush != nil {
		flush()
	}
	return written, err
}

// ErrEmptyCompletion names a stream that terminated cleanly — a proper [DONE]
// after a successful transport — but never delivered a single content or
// tool_calls delta. The transport is not at fault: the attempt ran to
// completion and produced no answer. It is distinct from a truncation (no
// [DONE]) and from a transport error, and the distinction is what lets the
// router refuse to pay for the same empty answer twice.
var ErrEmptyCompletion = errors.New("upstream stream completed without content or tool_calls delta")

// Stream-failure kinds. They name WHICH boundary of the reader failed, which is
// the distinction the reader used to erase: a watchdog expiry, a clean-looking
// EOF with no [DONE], and a raw transport read error have different owners and
// different remediations, and every one of them used to reach the caller as the
// same anonymous "network" failure. They are the closed set
// recorded in the per-attempt diagnostic artifact.
const (
	// StreamFailureRead is a genuine transport read failure: a read timeout, a
	// connection reset, an EOF in the middle of a frame, or a TLS fault. The
	// underlying error is carried on StreamReadError.Cause.
	StreamFailureRead = "read_failure"
	// StreamFailureIdleWatchdog is the idle-chunk watchdog: the upstream sent
	// nothing at all within the configured idle window, so the reader itself
	// closed the body.
	StreamFailureIdleWatchdog = "idle_watchdog"
	// StreamFailureMissingDone is a stream that ended (EOF) without the [DONE]
	// terminator.
	StreamFailureMissingDone = "missing_done"
	// StreamFailurePreContent is the hold-back buffer overflowing with no
	// content or tool_calls delta to commit.
	StreamFailurePreContent = "pre_content_limit"
	// StreamFailureResponseLimit is the whole-response byte boundary.
	// It applies before and after content commitment, independent of progress.
	StreamFailureResponseLimit = "response_body_limit"
	// StreamFailureNoContentFromProvider is an established stream that
	// delivered bytes — heartbeats, role/usage framing, reasoning — but no
	// content or tool_calls delta within the configured NoContentProgress
	// bound. It is distinct from a transport read failure: the provider is
	// reachable and streaming, the model simply never emitted an answer
	//. The kind is shared by two CAUSES with opposite
	// provider-health consequences — our own bound expiring (NoContentCauseTimer)
	// and a genuine socket failure on the established stream
	// (NoContentCauseTransport) — so the cause, never the kind alone, decides the
	// cooldown.
	StreamFailureNoContentFromProvider = "no_content_from_provider"
)

// Closed set of CAUSES for a no_content_from_provider outcome.
// The KIND says that an established 2xx stream produced no content; it does not
// say WHY, and the two ways that happens have OPPOSITE provider-health
// consequences. A socket that failed on an otherwise established stream is
// evidence the provider's transport is unwell, so it keeps the network cooldown.
// Our own contentless bound closing a perfectly healthy stream is evidence of
// nothing about the provider, so it must never penalise it. The distinction used
// to be invisible in the record — both outcomes carried the same kind — which is
// why the cooldown decision could not read it and had to treat every contentless
// stream as exempt, leaving a genuinely reset connection uncooled.
// The set is CLOSED and is recorded on the attempt record as
// `no_content_cause`; `applyCooldown` branches on that recorded fact and never on
// error-message text.
const (
	// NoContentCauseTransport is a genuine socket failure observed after the 2xx
	// response headers were accepted and before any content was committed: a
	// connection reset, an unexpected EOF, a network read timeout, a TLS fault.
	// The underlying error is preserved on StreamReadError.Cause and its
	// classified type on the diagnostic, so the record still says
	// connection_reset / unexpected_eof / net_timeout.
	NoContentCauseTransport = "transport"
	// NoContentCauseTimer is our own NoContentProgress bound expiring: the reader
	// closed the body itself, so the read error that follows is the CONSEQUENCE
	// of our close, not a provider fault.
	NoContentCauseTimer = "timer"
)

// StreamReadError is one stream-reader failure TOGETHER WITH the original
// wrapped read error. It exists because the reader used to replace that error
// with a generic string before any writer could see it, so no artifact could
// ever say whether an attempt died of an i/o timeout, a reset, a TLS fault or
// the watchdog.
//
// Error() deliberately stays the generic text every caller and every existing
// log line already carries: the transport detail belongs in the diagnostic
// record, not in a response body that may quote the local socket's addresses.
// The detail is never dropped — it is available on the type, through
// Diagnostic(), through RecordedText(), and through Unwrap for errors.Is and
// errors.As.
type StreamReadError struct {
	// Kind is one of the StreamFailure* constants.
	Kind string
	// NoContentCause names WHY a StreamFailureNoContentFromProvider outcome
	// happened, from the closed set above. It is EMPTY for every other kind, so
	// an empty value never has to be guessed at: a record with
	// kind=no_content_from_provider and no cause is a defect, not a timer expiry.
	// It is set at the boundary that decided the outcome (the reader), carried on
	// the attempt record as `no_content_cause`, and read by the cooldown decision
	NoContentCause string
	// Cause is the underlying read error as the transport produced it. It is
	// nil when there is no underlying error (an idle watchdog expiry with a
	// clean close, for example).
	Cause error
}

// Error names the kind of stream failure that ended the attempt.
func (e *StreamReadError) Error() string {
	switch e.Kind {
	case StreamFailureIdleWatchdog:
		return "upstream stream idle timeout"
	case StreamFailureMissingDone:
		return "upstream stream ended before [DONE]"
	case StreamFailureResponseLimit:
		return "upstream stream exceeded response body byte limit"
	case StreamFailurePreContent:
		return "upstream stream exceeded pre-content buffer limit without content or tool_calls delta"
	case StreamFailureNoContentFromProvider:
		return "upstream stream delivered no content or tool_calls delta within the bounded interval"
	default:
		return "upstream stream read failed"
	}
}

// Unwrap exposes the underlying read error so errors.Is/errors.As keep working
// through the reader boundary.
func (e *StreamReadError) Unwrap() error { return e.Cause }

// RecordedText is the detail-bearing form of this failure for TRACE RECORDS.
//
// It is deliberately separate from Error(): the caller-facing text stays the
// generic shape above, while a record has to say HOW the read failed
// , so the original wrapped cause is appended here and only here. That
// is the one resolution that keeps BOTH contracts — a provider-error row can
// tell an i/o timeout from a connection reset, and a response body a caller may
// forward still never quotes a local socket address.
//
// It never duplicates a cause already present in Error(), so a later change to
// Error() cannot silently double the recorded text.
func (e *StreamReadError) RecordedText() string {
	if e == nil {
		return ""
	}
	text := e.Error()
	if e.Cause == nil {
		return text
	}
	causeText := e.Cause.Error()
	if causeText == "" || strings.Contains(text, causeText) {
		return text
	}
	return text + ": " + causeText
}

// Diagnostic renders this failure as the sanitized, structured form a
// per-attempt record carries.
func (e *StreamReadError) Diagnostic() *RecordedError {
	return &RecordedError{
		Kind:    e.Kind,
		Type:    ClassifyReadError(e.Cause),
		Message: recordedFailureDetail(errorText(e.Cause)),
		Timeout: IsTimeoutError(e.Cause),
	}
}

// StreamDiagnostic returns the structured form of a stream-read failure, or nil
// when err did not come from the stream reader. It is the one place a caller
// asks "did the reader already classify this?", so no other site re-derives the
// kind from a string.
func StreamDiagnostic(err error) *RecordedError {
	var streamErr *StreamReadError
	if errors.As(err, &streamErr) {
		return streamErr.Diagnostic()
	}
	return nil
}

// StreamNoContentCause returns the RECORDED cause of a no-content stream outcome,
// or "" when err is not a no-content stream failure.
// It exists so the cooldown decision reads the same fact the record publishes,
// exactly as StreamDiagnostic does for the kind: the router asks
// the reader what happened instead of re-deriving it from an error message, and
// the value it decides on is the value the attempt row carries.
func StreamNoContentCause(err error) string {
	var streamErr *StreamReadError
	if errors.As(err, &streamErr) {
		return streamErr.NoContentCause
	}
	return ""
}

// isContextTermination reports whether a stream read error is the caller's or
// our own context ending rather than a transport fault. It is used by the
// response-established pre-content classification:
// a canceled/deadline read keeps read_failure so the cancellation-attribution
// logic can still name the caller as the terminating cause; only a genuine
// transport error on an established stream is renamed to the no-content kind.
func isContextTermination(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// copyUpstreamStream forwards an upstream SSE body to w. It returns the number
// of bytes written BEFORE any failure, which is exactly what decides the
// fallback boundary: 0 means nothing reached the caller, so another provider
// may be tried; >0 means the caller has already seen output, so the partial
// stream error is returned instead.
//
// "Output" means a CONTENT or TOOL-CALLS delta, not merely bytes and not merely
// reasoning: everything before the first one (SSE comments such as
// `: keep-alive`, blank lines, a role-only opening chunk, usage-only frames, a
// reasoning-only frame) is held in preContentBuffer and only reaches w at that
// first content-bearing delta. A
// provider that sends a role-only frame and then fails therefore still counts
// as a pre-content failure and falls back cleanly, and a provider whose stream
// completes with [DONE] but produced NO content and NO tool call is treated as
// a failed attempt too — never as a successful, empty answer. The same holds
// when the held-back framing exceeds the CONFIGURED pre-content limit
// (Timeouts.PreContentBuffer, default 16 MiB) without ever producing content or
// tool_calls: that attempt fails with written == 0.
// The limit is configuration rather than a reader constant so the attempt record
// reports the bound actually in force, and the failure is classified
// response_buffer_overflow instead of network because the boundary is ours
func copyUpstreamStream(body io.Reader, w io.Writer, flush func(), timeouts Timeouts, router *Router, profile ResolvedProfile) (int, error) {
	return copyUpstreamStreamTraced(body, w, flush, timeouts, router, profile, nil)
}

// contentCommitGate serialises the FIRST content commit against the
// contentless-bound timer, so the timer can never close a stream that has
// already committed.
//
// The previous form closed the body from the timer goroutine without
// re-checking whether content had committed. Go picks uniformly among ready
// select cases, so a timer that fired in the same instant as the first content
// delta could take the expiry branch: the body was closed AFTER commitment, the
// next read failed with written > 0, and the caller received a truncated answer
// classified read_failure. Both sides now take the same mutex, and expiry is
// decided under it.
type contentCommitGate struct {
	mu        sync.Mutex
	committed bool
	// expired is the PUBLISHED expiration fact, and its ordering against the
	// body close is load-bearing. The reader can only
	// learn that this bound fired through the read error the close produces, so
	// the flag must already be visible when that error returns: it is stored
	// BEFORE closeBody is called. The previous form closed the body first and
	// stored the flag afterwards, which let a reader that woke on the close
	// observe the error while the flag was still false, classify a contentless
	// timeout as StreamFailureRead, and hand the router a FailureNetwork that
	// cooled a healthy provider down for 30 seconds.
	expired      atomic.Bool
	lastProgress time.Time
}

// commit records the first content-bearing delta. Once it returns, expireInactive will
// never close the body.
func (g *contentCommitGate) commit() {
	g.mu.Lock()
	g.committed = true
	g.mu.Unlock()
}

// hasExpired reports whether this bound fired and closed the body. The reader
// asks this instead of owning a separate flag, so the fact cannot be published
// out of order with the close.
func (g *contentCommitGate) hasExpired() bool { return g.expired.Load() }

// copyUpstreamStreamTraced is copyUpstreamStream with an optional stats sink.
// The sink records what the stream actually delivered without changing any exit
// path: every existing return keeps its meaning, so the fallback boundary is
// untouched.
func copyUpstreamStreamTraced(body io.Reader, w io.Writer, flush func(), timeouts Timeouts, router *Router, profile ResolvedProfile, stats *StreamStats) (int, error) {
	return copyUpstreamStreamWithEgress(context.Background(), body, w, flush, timeouts, router, profile, stats, nil)
}

// copyUpstreamStreamWithEgress is copyUpstreamStreamTraced with the call's
// downstream egress. The egress is what serialises this reader's writes against
// the transport-heartbeat ticker and what records the CONTENT commitment
// separately from the header commitment heartbeats create. A nil
// egress keeps the previous behaviour exactly: `w` is written directly.
func copyUpstreamStreamWithEgress(ctx context.Context, body io.Reader, w io.Writer, flush func(), timeouts Timeouts, router *Router, profile ResolvedProfile, stats *StreamStats, egress *streamEgress) (int, error) {
	// The EFFECTIVE bound, read from configuration. Resolving it once here (via
	// the same helper NewRouter uses) is what lets the record state the limit in
	// force rather than a second constant that could drift from it.
	preContentLimit := timeouts.EffectivePreContentLimit()
	if stats != nil {
		stats.Terminal = "none"
		stats.PreContentLimitBytes = preContentLimit
	}
	written := 0
	contentCommitted := false
	var responseID, responseObject, responseModel string
	var responseCreated int64
	hasResponseID, hasResponseObject, hasResponseModel := false, false, false
	hasResponseCreated := false
	var preContentBuffer bytes.Buffer
	flushHeldBack := func() (int, error) {
		if preContentBuffer.Len() == 0 {
			return 0, nil
		}
		n, writeErr := w.Write(preContentBuffer.Bytes())
		preContentBuffer.Reset()
		if flush != nil {
			flush()
		}
		return n, writeErr
	}
	streamLimit := timeouts.EffectiveStreamBodyLimit()
	// Bound a buffering audit decorator before its first read. The outer reader
	// independently bounds undecorated transports and oversized unterminated lines.
	if bounded, ok := body.(interface{ SetReadLimit(int64) }); ok {
		bounded.SetReadLimit(streamLimit)
	}
	idle := newStreamReadIdle(body, timeouts.IdleChunk)
	defer idle.close()
	idleExpired := &idle.expired
	readBody := body
	// An audited transport reports the actual network read boundary, excluding
	// its checked persistence work before exposing captured bytes.
	if observed, ok := body.(interface{ SetReadWaitObserver(func(bool)) }); ok {
		observed.SetReadWaitObserver(idle.observe)
	} else {
		readBody = streamReadWaitReader{Reader: body, observe: idle.observe}
	}
	reader := bufio.NewReaderSize(io.LimitReader(readBody, streamLimit+1), 64<<10)
	var received int64
	// Pre-content inactivity is separate from transport idle. Only distinct
	// reasoning text extends this window; content or tool calls commit the
	// stream and stop it. Parent cancellation and explicit hard caps still win.
	noContent := time.NewTimer(timeouts.EffectiveNoContentProgress())
	defer noContent.Stop()
	contentStarted := make(chan struct{})
	stopNoContent := make(chan struct{})
	defer close(stopNoContent)
	var contentGate contentCommitGate
	contentGate.recordProgress()
	go func() {
		for {
			select {
			case <-noContent.C:
				remaining := contentGate.expireInactive(timeouts.EffectiveNoContentProgress(), func() {
					if closer, ok := body.(io.Closer); ok {
						_ = closer.Close()
					}
				})
				if remaining <= 0 {
					return
				}
				noContent.Reset(remaining)
			case <-contentStarted:
				return
			case <-stopNoContent:
				return
			}
		}
	}()
	stopNoContentTimer := func() {
		// Commit BEFORE stopping the timer: a timer that is already ready must
		// find the gate committed and leave the body alone.
		contentGate.commit()
		noContent.Stop()
		close(contentStarted)
	}
	progress := newModelProgress()
	sawDone := false
	var heartbeatOnlySince time.Time
	// One FRAME is one blank-line-terminated SSE event, which is the unit the
	// audit's streams row already counts: `data:` may arrive split across several
	// lines, so a counter that advanced per line would report frames the provider
	// never sent and would classify one JSON document several times. The payload is
	// therefore accumulated here and classified ONCE, at the terminator.
	var frameOrdinal int
	var eventBuffer []byte
	pendingEvent := false
	frameRequestID := RequestIDFromContext(ctx)
	dispatchEvent := func(force bool) {
		if !force && !pendingEvent {
			return
		}
		frameOrdinal++
		payload := eventBuffer
		pendingEvent = false
		eventBuffer = nil
		if stats == nil || stats.Delta == nil {
			return
		}
		counts, err := ClassifyDelta(payload)
		if err != nil {
			// An unreadable frame is still a frame: the identity gate has already
			// been handed the ordinal, and a classifier error must not make the
			// stream look like it delivered nothing.
			return
		}
		stats.Delta(FrameIdentity{RequestID: frameRequestID, Ordinal: frameOrdinal}, counts)
	}
	for {
		line, err := reader.ReadBytes('\n')
		if idleExpired.Load() {
			// Buffered data cannot turn an expired watchdog into success.
			if stats != nil {
				stats.BytesReceived += len(line)
			}
			line = nil
			if err == nil {
				// A read may return buffered bytes and nil after the watchdog closes
				// the body. Preserve a simultaneous caller cancellation when one is
				// observable; otherwise identify the watchdog's own deadline. A
				// synthetic pipe error would erase both causes from diagnostics.
				err = ctx.Err()
				if err == nil {
					err = context.DeadlineExceeded
				}
			}
		}
		if len(line) > 0 {
			// BytesReceived is what the upstream actually delivered, measured at
			// the reader boundary. It is the only byte count that separates "the
			// provider sent nothing" from "the provider sent a lot and we
			// discarded it".
			if stats != nil {
				stats.BytesReceived += len(line)
			}
			received += int64(len(line))
			if received > streamLimit {
				if stats != nil {
					stats.Terminal = "response_limit"
				}
				return written, &StreamReadError{Kind: StreamFailureResponseLimit}
			}
			trimmed := bytes.TrimSpace(line)
			// SSE comments (`: keep-alive`) and blank separator lines are not
			// data. They are LIVENESS, not progress: they may hold the attempt
			// open only up to HeartbeatCeiling, after which the watchdog fires as
			// it always has. The protection is preserved — a provider
			// dribbling only keep-alives can never hold the connection longer
			// than that ceiling — while a provider that heartbeats while the
			// model reasons is no longer killed mid-generation.
			if len(trimmed) > 0 {
				if bytes.HasPrefix(trimmed, []byte(":")) {
					if stats != nil {
						stats.Heartbeats++
					}
					if heartbeatOnlySince.IsZero() {
						heartbeatOnlySince = time.Now()
						// Preserve the former maximum: resets stop at the ceiling,
						// with at most one final idle interval remaining.
						idle.setHeartbeatDeadline(heartbeatOnlySince.Add(timeouts.HeartbeatCeiling).Add(timeouts.IdleChunk))
					}
					if time.Now().Before(heartbeatOnlySince.Add(timeouts.HeartbeatCeiling)) {
						idle.reset(timeouts.IdleChunk)
					}
				} else {
					heartbeatOnlySince = time.Time{}
					idle.setHeartbeatDeadline(time.Time{})
					idle.reset(timeouts.IdleChunk)
				}
			}
			var payload []byte
			isData := !sawDone && bytes.HasPrefix(line, []byte("data:"))
			if isData {
				payload = bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
				if !bytes.Equal(payload, []byte("[DONE]")) {
					var envelope struct {
						ID      *string `json:"id"`
						Object  *string `json:"object"`
						Created *int64  `json:"created"`
						Model   *string `json:"model"`
					}
					if json.Unmarshal(payload, &envelope) == nil {
						if !hasResponseID && envelope.ID != nil {
							responseID = *envelope.ID
							hasResponseID = true
						}
						if !hasResponseObject && envelope.Object != nil {
							responseObject = *envelope.Object
							hasResponseObject = true
						}
						if !hasResponseCreated && envelope.Created != nil {
							responseCreated = *envelope.Created
							hasResponseCreated = true
						}
						if !hasResponseModel && envelope.Model != nil {
							responseModel = *envelope.Model
							hasResponseModel = true
						}
					}
				}
			}
			if bytes.Equal(trimmed, []byte("data: [DONE]")) {
				sawDone = true
				if stats != nil {
					stats.Terminal = "done"
				}
			}
			// Frame accounting. A blank line TERMINATES an event, so that is the one
			// place an ordinal is assigned; every non-blank line belongs to the event
			// it precedes. A comment-only event is a frame with no payload, which is
			// exactly the keep-alive case the liveness rule has to see.
			if len(trimmed) == 0 {
				dispatchEvent(true)
			} else {
				pendingEvent = true
				if isData {
					if len(eventBuffer) > 0 {
						eventBuffer = append(eventBuffer, '\n')
					}
					eventBuffer = append(eventBuffer, payload...)
				}
			}
			if progress.observe(payload) {
				contentGate.recordProgress()
				if stats != nil && stats.progress != nil {
					stats.progress(progress.last[:])
				}
			}
			recordStreamFinish(stats, payload)
			recordStreamUsage(stats, payload)
			// Count EVERY content-bearing delta, not just the committing one:
			// a counter that can never exceed 1 cannot show how much content
			// arrived, only whether any did.
			contentBearing := isData && isContentBearingDelta(payload)
			if contentBearing && stats != nil {
				stats.ContentDeltas++
			}
			if !contentCommitted && contentBearing {
				// The first CONTENT/tool-call delta is the point of no return:
				// everything held back so far now reaches the caller. A clean
				// [DONE] is NOT a commit trigger — a stream that only ever sent
				// role/usage/reasoning framing produced no answer at all, so it
				// must still fall back.
				//
				// It is also the ONLY event that ends the contentless-stream
				// window: the bound exists to name a stream that
				// never produces content, so from here the ordinary idle
				// watchdog governs any later stall.
				stopNoContentTimer()
				contentCommitted = true
				// Close the transport-heartbeat window BEFORE the first content
				// byte is written, so no comment can be emitted after content has
				// begun. A heartbeat is response commitment, never
				// content commitment, and this is the line that keeps the two
				// apart for the fallback and no-replay boundaries.
				if egress != nil {
					egress.MarkContentCommitted()
				}
				n, writeErr := flushHeldBack()
				written += n
				if writeErr != nil {
					return written, writeErr
				}
			}
			if contentCommitted {
				n, writeErr := w.Write(line)
				written += n
				if flush != nil {
					flush()
				}
				if writeErr != nil {
					return written, writeErr
				}
				if sawDone {
					// The [DONE] event's own terminator is never read (this return is
					// the success path), so its frame is dispatched here: the audit's
					// streams row counts the block, and the ordinal this attempt
					// publishes must be the same ordinal.
					dispatchEvent(false)
					return written, nil
				}
			} else if sawDone {
				// `[DONE]` with ZERO content and ZERO tool_calls deltas: the
				// attempt failed even though the transport completed cleanly.
				// The held-back frames are DISCARDED, so written stays 0 and the
				// router tries the next provider/profile instead of handing the
				// caller an empty "successful" answer.
				return written, ErrEmptyCompletion
			} else {
				preContentBuffer.Write(line)
				// The hold-back accounting is a MEASUREMENT, taken at the same
				// point the boundary is enforced: the peak number of bytes the
				// buffer ever held, which for an attempt that dies on the boundary
				// is exactly the count resident at termination.
				if stats != nil {
					if buffered := int64(preContentBuffer.Len()); buffered > stats.PreContentBufferedBytes {
						stats.PreContentBufferedBytes = buffered
					}
				}
				if int64(preContentBuffer.Len()) > preContentLimit {
					// No content or tool_calls delta ever arrived, so nothing
					// may be committed: discard and fail PRE-CONTENT (written
					// stays 0) so the router falls back (
					// MEDIUM 3). The reader names the BOUNDARY; the classification
					// (response_buffer_overflow rather than network) belongs to the
					// router, which owns the provider-health consequence
					preContentBuffer.Reset()
					return written, &StreamReadError{Kind: StreamFailurePreContent}
				}
			}
		}
		if err != nil {
			// An event the transport cut off before its terminator is still a frame:
			// the audit counts the block it read, so this side counts it too.
			dispatchEvent(false)
			if errors.Is(err, io.EOF) {
				if !sawDone {
					if stats != nil {
						stats.Terminal = "truncated"
					}
					// Truncated upstream: after committed output, identify the
					// incomplete answer before terminating the stream. With
					// nothing committed the held-back bytes are DISCARDED, so
					// written stays 0 and the router falls back instead of
					// reporting a partial stream.
					if written > 0 {
						upstreamBytesWritten := written
						// The byte counts are also recorded on the attempt itself,
						// so the machine-readable record carries everything the
						// synthetic-truncation log line carries.
						if stats != nil {
							stats.UpstreamBytesWritten = upstreamBytesWritten
						}
						created := responseCreated
						id := responseID
						if !hasResponseCreated || !hasResponseID {
							now := time.Now()
							if !hasResponseCreated {
								created = now.Unix()
							}
							if !hasResponseID {
								id = "chatcmpl-" + now.Format("20060102150405.000000")
							}
						}
						object := responseObject
						if !hasResponseObject {
							object = "chat.completion.chunk"
						}
						model := responseModel
						if !hasResponseModel {
							model = profile.ModelID
						}
						terminal := map[string]any{
							"id":      id,
							"object":  object,
							"created": created,
							"model":   model,
							"choices": []any{
								map[string]any{
									"index":         0,
									"delta":         map[string]any{},
									"finish_reason": "length",
								},
							},
						}
						finishReason, marshalErr := json.Marshal(terminal)
						if marshalErr != nil {
							return written, marshalErr
						}
						finishWritten, finishErr := writeSSEFrame(w, flush, finishReason)
						written += finishWritten
						// `data: [DONE]` is the parser's SUCCESS terminator. When the
						// no-replay declaration could not ride the response headers
						// (a HEARTBEAT committed them before any content existed, so
						// `X-Should-Retry: false` could never be declared), this
						// stream is ended by the in-band 4xx terminal frame the HTTP
						// handler appends instead. Writing [DONE]
						// here would place a success terminator BEFORE that frame:
						// it would present a truncated answer as a complete stream,
						// and on the consumer's own parser a terminator swallows the
						// classification that follows it. The finish_reason chunk
						// above is kept either way — it is how the incomplete answer
						// is still identified.
						// The in-band terminal frame is now the carrier for EVERY
						// content-committed partial stream, because it is the only signal
						// that travels WITH the message: the response header never reaches
						// a consumer's message record, so a retry gate reading messages
						// could not see a header-declared suppression at all. `[DONE]` is
						// therefore always withheld here — it is the parser's SUCCESS
						// terminator, and writing it would present a truncated answer as
						// complete and swallow the classification that follows.
						// `[DONE]` is NEVER written for a truncated answer. It is the parser's
						// success terminator: writing it would present the truncated stream as
						// complete, and on the consumer's parser it swallows the in-band frame
						// that follows. The `finish_reason: "length"` chunk above is what
						// identifies the incomplete answer, and the frame the HTTP handler
						// appends is what classifies it.
						_ = finishErr
						if router != nil {
							router.logSyntheticTruncation(profile, upstreamBytesWritten, written)
						}
					}
					// The transport ended without [DONE]. If the watchdog closed
					// the body itself, that is the OWNER of the failure, so the
					// record says "our watchdog" rather than blaming the
					// provider's stream shape. The byte accounting and
					// synthetic truncation frame above are unaffected; [DONE] stays
					// suppressed because it would falsely mark this failure as success.
					kind := StreamFailureMissingDone
					noContentCause := ""
					if idleExpired.Load() {
						kind = StreamFailureIdleWatchdog
					} else if contentGate.hasExpired() && written == 0 {
						// Our OWN contentless bound produced this EOF by closing
						// the body, so the cause is the timer, not the peer
						kind = StreamFailureNoContentFromProvider
						noContentCause = NoContentCauseTimer
					}
					return written, &StreamReadError{Kind: kind, NoContentCause: noContentCause, Cause: err}
				}
				return written, nil
			}
			if idleExpired.Load() {
				// The watchdog closed the body, so the read error is its
				// CONSEQUENCE, not the cause. Both are recorded: the kind names
				// the owner, and the cause is the evidence that the close
				// actually propagated.
				return written, &StreamReadError{Kind: StreamFailureIdleWatchdog, Cause: err}
			}
			if contentGate.hasExpired() && written == 0 {
				// The CONTENTLESS bound closed the body. Same ownership rule as
				// the watchdog: the kind names our boundary, the CAUSE names the
				// timer as the party that ended the attempt, and the propagated
				// close error is carried as evidence (;
				// Dispatcher directive 3192). This read is correct only because
				// expire publishes the fact BEFORE it closes the body.
				return written, &StreamReadError{Kind: StreamFailureNoContentFromProvider, NoContentCause: NoContentCauseTimer, Cause: err}
			}
			// the response is
			// ESTABLISHED here, because this reader only runs after a 2xx
			// response was accepted, and NO content has committed. Any socket
			// read error in this window is a no-content provider outcome, not a
			// generic transport failure: the measured wedge received
			// megabytes of framing/reasoning and then a socket error with zero
			// content deltas, and used to be reported as read_failure/network.
			// Name the outcome while keeping the exact underlying error on Cause
			// (and its classified type on the diagnostic), so the record still
			// says connection_reset/unexpected_eof/net_timeout. ZERO DELIVERED
			// BYTES does NOT change this: Directive 3171's control is a failure
			// BEFORE the response headers, not an empty body after them, so a
			// reset immediately after 2xx headers is the same provider
			// no-content observation.
			//
			// The exclusions are structural, not byte-counted: a failure BEFORE
			// response headers (DNS, dial, TLS, first-byte timeout) never
			// reaches this reader and keeps its own pre-header classification
			// (`FailureNetwork`, or `FailureTimeout`/`first_byte_timeout` when
			// the first-byte budget owns it); the local pre-content buffer-limit
			// error returns StreamFailurePreContent above; and a caller
			// cancellation or our own context deadline keeps read_failure
			// because it is not a provider no-content observation. A
			// non-socket decode/parse error never reaches this branch at all —
			// JSON decoding here is best-effort and does not produce this read
			// error. This changes the NAME of a response-established pre-content
			// failure, not the time the measured call took.
			//
			// The CAUSE is TRANSPORT:
			// the timer did NOT end this attempt (both timer branches above
			// returned first), so a socket genuinely failed on an established
			// stream. The cooldown decision reads this recorded fact and keeps
			// the provider's network cooldown; it never inspects this text.
			if !contentCommitted && !isContextTermination(err) {
				return written, &StreamReadError{Kind: StreamFailureNoContentFromProvider, NoContentCause: NoContentCauseTransport, Cause: err}
			}
			// The underlying read error is carried, never replaced: without it
			// every transport failure reads as the same anonymous string and a
			// recorded row can never tell an i/o timeout from a connection
			// reset from a TLS fault. The typed error is
			// what keeps errors.Is/errors.As working through this boundary, and
			// RecordedText is what puts the original cause into the record
			// without putting local socket detail into a caller-facing body.
			return written, &StreamReadError{Kind: StreamFailureRead, Cause: err}
		}
	}
}

// isContentBearingDelta reports whether an SSE payload carries a CONTENT or
// tool_calls delta — and nothing else. Reasoning is deliberately NOT content
// here: reasoning-only frames are held back like role/usage framing, so a
// provider that emits reasoning and then stops without an answer is a failed
// attempt, not a completed one. copyUpstreamStream
// uses this to decide the fallback boundary.
// recordStreamFinish records the finish_reason the provider actually sent.
// A chunk carrying only a finish_reason is deliberately NOT content, so this is
// the only place that field is available.
func recordStreamFinish(stats *StreamStats, payload []byte) {
	if stats == nil || len(payload) == 0 || !bytes.Contains(payload, []byte("finish_reason")) {
		return
	}
	var chunk struct {
		ID       string `json:"id"`
		Provider string `json:"provider"`
		Model    string `json:"model"`
		Choices  []struct {
			FinishReason json.RawMessage `json:"finish_reason"`
		} `json:"choices"`
	}
	if json.Unmarshal(payload, &chunk) != nil {
		return
	}
	for _, choice := range chunk.Choices {
		trimmed := bytes.TrimSpace(choice.FinishReason)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			continue
		}
		var reason string
		if json.Unmarshal(trimmed, &reason) == nil && reason != "" {
			stats.FinishReason = reason
			// The frame that carried the reason IS the terminal frame, including the
			// error frame a provider sends to end a turn it could not finish. Keeping
			// it whole is what lets a reader tell a provider's own ending from our
			// synthesized "truncated".
			stats.TerminalFrame = &TerminalFrame{
				Kind: reason, Source: "upstream",
				FrameID: chunk.ID, Provider: chunk.Provider, Model: chunk.Model,
			}
		}
	}
}

// usageFrame is the subset of a provider usage frame this router records. The
// cache fields appear in two shapes because the gateway speaks Chat Completions
// to providers with different native vocabularies: OpenAI reports the hit under
// `prompt_tokens_details.cached_tokens`, while an Anthropic-backed route reports
// `cache_read_input_tokens` (and `cache_creation_input_tokens` for the write)
// at the top of `usage`.
type usageFrame struct {
	PromptTokens             *int `json:"prompt_tokens"`
	CompletionTokens         *int `json:"completion_tokens"`
	OutputTokens             *int `json:"output_tokens"`
	CacheReadInputTokens     *int `json:"cache_read_input_tokens"`
	CacheCreationInputTokens *int `json:"cache_creation_input_tokens"`
	// Cost is the provider's own charge for the attempt, in USD, when its usage
	// frame reports one. OpenRouter and the Vercel AI Gateway both put it at the
	// top of `usage`; a provider that omits it leaves the cost unmeasured.
	Cost                *float64 `json:"cost"`
	PromptTokensDetails *struct {
		CachedTokens *int `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
	CompletionTokensDetails *struct {
		ReasoningTokens *int `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
	OutputTokensDetails *struct {
		ThinkingTokens *int `json:"thinking_tokens"`
	} `json:"output_tokens_details"`
}

// usageIntField decodes one integer member of a usage object, or reports absence.
// The sign is the caller's business: a negative count is still a reported value,
// just not a usable measurement. Anything that is not an integer — a string, an
// object, null — is "not supplied", which is the same state as a member the
// provider omitted.
func usageIntField(fields map[string]json.RawMessage, name string) *int {
	raw, present := fields[name]
	if !present {
		return nil
	}
	var value int
	if json.Unmarshal(raw, &value) != nil {
		return nil
	}
	return &value
}

// usageFloatField decodes one numeric member of a usage object, accepting the
// string spelling some gateways use for money. Anything else is "not supplied".
func usageFloatField(fields map[string]json.RawMessage, name string) *float64 {
	raw, present := fields[name]
	if !present {
		return nil
	}
	var value float64
	if json.Unmarshal(raw, &value) == nil {
		return &value
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		if parsed, err := strconv.ParseFloat(strings.TrimSpace(text), 64); err == nil {
			return &parsed
		}
	}
	return nil
}

// usageObjectField decodes one object-valued member, so the nested shapes can be
// read field by field as well.
func usageObjectField(fields map[string]json.RawMessage, name string) map[string]json.RawMessage {
	raw, present := fields[name]
	if !present {
		return nil
	}
	var nested map[string]json.RawMessage
	if json.Unmarshal(raw, &nested) != nil {
		return nil
	}
	return nested
}

// UnmarshalJSON decodes the usage frame ONE MEMBER AT A TIME.
//
// A plain struct decode is all-or-nothing: one mistyped member — a gateway
// sending "cached_tokens": "900", or an object where an integer belongs — failed
// the whole frame and discarded every count beside it, so a perfectly good
// prompt_tokens reading vanished because of a neighbour it had nothing to do with
// . Here a member that cannot be decoded stays nil, which
// is exactly the state of a member the provider never sent, so a bad neighbour now
// costs only itself.
//
// The precedence rules in completionTokens, reasoningTokens and cachedPromptTokens
// are untouched: they still read the first shape that is present.
func (u *usageFrame) UnmarshalJSON(data []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	u.PromptTokens = usageIntField(fields, "prompt_tokens")
	u.CompletionTokens = usageIntField(fields, "completion_tokens")
	u.OutputTokens = usageIntField(fields, "output_tokens")
	u.CacheReadInputTokens = usageIntField(fields, "cache_read_input_tokens")
	u.CacheCreationInputTokens = usageIntField(fields, "cache_creation_input_tokens")
	u.Cost = usageFloatField(fields, "cost")
	if details := usageObjectField(fields, "prompt_tokens_details"); details != nil {
		u.PromptTokensDetails = &struct {
			CachedTokens *int `json:"cached_tokens"`
		}{CachedTokens: usageIntField(details, "cached_tokens")}
	}
	if details := usageObjectField(fields, "completion_tokens_details"); details != nil {
		u.CompletionTokensDetails = &struct {
			ReasoningTokens *int `json:"reasoning_tokens"`
		}{ReasoningTokens: usageIntField(details, "reasoning_tokens")}
	}
	if details := usageObjectField(fields, "output_tokens_details"); details != nil {
		u.OutputTokensDetails = &struct {
			ThinkingTokens *int `json:"thinking_tokens"`
		}{ThinkingTokens: usageIntField(details, "thinking_tokens")}
	}
	return nil
}

// completionTokens returns the provider's generated-token count from whichever
// shape it used: Chat Completions calls it completion_tokens, an
// Anthropic-backed route calls it output_tokens.
func (u *usageFrame) completionTokens() *int {
	if u == nil {
		return nil
	}
	if u.CompletionTokens != nil {
		return u.CompletionTokens
	}
	return u.OutputTokens
}

// reasoningTokens returns the reasoning share of the generated tokens. It is the
// measurement that explains a long attempt: reasoning is generated but never
// streamed as content, so without it a line can only show that the attempt took
// twenty minutes, not why.
func (u *usageFrame) reasoningTokens() *int {
	if u == nil {
		return nil
	}
	if u.CompletionTokensDetails != nil && u.CompletionTokensDetails.ReasoningTokens != nil {
		return u.CompletionTokensDetails.ReasoningTokens
	}
	if u.OutputTokensDetails != nil {
		return u.OutputTokensDetails.ThinkingTokens
	}
	return nil
}

// cachedPromptTokens returns the provider's cache-hit count from whichever
// shape it used, or nil when the frame reported none.
func (u *usageFrame) cachedPromptTokens() *int {
	if u == nil {
		return nil
	}
	if u.PromptTokensDetails != nil && u.PromptTokensDetails.CachedTokens != nil {
		return u.PromptTokensDetails.CachedTokens
	}
	return u.CacheReadInputTokens
}

// recordStreamUsage records the provider's own token counts from a usage frame.
// A chunk carrying only usage is NOT content, so this is the only place those
// measurements are available.
//
// Each count is recorded INDEPENDENTLY: a frame may carry a prompt count with
// no cache count, a cache count with no prompt count, or both. A negative value
// cannot be a measurement, so only that field keeps its unmeasured state rather
// than recording an impossible number, and a legitimate ZERO is recorded as a
// measured zero because the presence flag is what distinguishes it from "no
// usage frame arrived at all".
func recordStreamUsage(stats *StreamStats, payload []byte) {
	if stats == nil || len(payload) == 0 || !bytes.Contains(payload, []byte(`"usage"`)) {
		return
	}
	var chunk struct {
		Usage *usageFrame `json:"usage"`
	}
	if json.Unmarshal(payload, &chunk) != nil || chunk.Usage == nil {
		return
	}
	if n := chunk.Usage.PromptTokens; n != nil && *n >= 0 {
		stats.PromptTokensReported = *n
		stats.PromptTokensReportedMeasured = true
	}
	if cost := chunk.Usage.Cost; cost != nil && *cost >= 0 {
		stats.CostUSD = *cost
		stats.CostUSDMeasured = true
	}
	if n := chunk.Usage.cachedPromptTokens(); n != nil && *n >= 0 {
		stats.PromptTokensCachedReported = *n
		stats.PromptTokensCachedReportedMeasured = true
	}
	if n := chunk.Usage.CacheCreationInputTokens; n != nil && *n >= 0 {
		stats.PromptTokensCacheWriteReported = *n
		stats.PromptTokensCacheWriteReportedMeasured = true
	}
	if n := chunk.Usage.completionTokens(); n != nil && *n >= 0 {
		stats.CompletionTokensReported = *n
		stats.CompletionTokensReportedMeasured = true
	}
	if n := chunk.Usage.reasoningTokens(); n != nil && *n >= 0 {
		stats.ReasoningTokensReported = *n
		stats.ReasoningTokensReportedMeasured = true
	}
}

func isContentBearingDelta(payload []byte) bool {
	if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
		return false
	}
	var chunk struct {
		Choices []struct {
			Delta struct {
				Content   json.RawMessage `json:"content"`
				ToolCalls json.RawMessage `json:"tool_calls"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(payload, &chunk); err != nil {
		return false
	}
	for _, choice := range chunk.Choices {
		if presentNonEmpty(choice.Delta.Content) || presentNonEmpty(choice.Delta.ToolCalls) {
			return true
		}
	}
	return false
}

func presentNonEmpty(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	if bytes.Equal(trimmed, []byte(`""`)) || bytes.Equal(trimmed, []byte("[]")) {
		return false
	}
	return !strings.HasPrefix(string(trimmed), `{"type":"`) || len(trimmed) > 16
}
