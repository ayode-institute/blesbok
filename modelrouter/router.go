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
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultPreContentBufferBytes is the configured bound on the pre-content
// hold-back buffer: 16 MiB.
//
// The bound is CONFIGURATION (Timeouts.PreContentBuffer), not a reader
// constant, so the per-attempt record reports the value actually in force
// instead of a second, separately maintained number that can drift from it
// . Reaching it is a FAILED attempt, not a commit: the bytes are
// discarded and the router falls back, because committing them would hand the
// caller a reasoning-only stream as if it were an answer (
// MEDIUM 3). The value is 16 MiB because the original 1 MiB limit aborted
// healthy, established 200 streams whose providers emit large reasoning
// preambles before their first content delta.
const DefaultPreContentBufferBytes int64 = 16 << 20

// Timeouts are the bounded per-attempt budgets.
type Timeouts struct {
	Dial      time.Duration
	FirstByte time.Duration
	IdleChunk time.Duration
	// HeartbeatCeiling bounds how long SSE heartbeat comments alone may keep an
	// attempt alive. Heartbeats prove the connection is up, not that the model is
	// producing; the ceiling keeps that protection intact.
	HeartbeatCeiling time.Duration
	// TotalCallDeadline is an optional hard per-attempt cap; zero leaves progress
	// monitoring and parent cancellation in control. Negative values are invalid.
	TotalCallDeadline time.Duration
	ErrorBody         int64
	ResponseBody      int64
	// StreamBody bounds all upstream SSE bytes per attempt, including framing.
	// Zero uses the finite default; it never disables the bound.
	StreamBody int64
	// PreContentBuffer bounds, in BYTES, how much non-content framing the stream
	// reader may hold back before the first content or tool_calls delta. It is
	// the effective limit reported in every attempt record.
	PreContentBuffer int64
	// ContextBudgetFraction is the fraction of a profile's declared context
	// window a prompt may occupy before the pre-call guard refuses to start the
	// call. It is POLICY while the window is a model property,
	// so the two are configured separately. Zero means "use the default".
	ContextBudgetFraction float64
	// NoContentProgress bounds inactivity before content/tool-call commitment.
	// Distinct nonempty reasoning text renews this window; repeated reasoning,
	// heartbeats, role and usage frames do not. IdleChunk still bounds transport
	// silence independently. Zero means "use the default".
	NoContentProgress time.Duration
}

// DefaultStreamBodyBytes bounds an entire streamed provider response, independently
// of content progress and elapsed time. Audit decorators receive the same bound
// before their first read, so frame buffering and capture cannot bypass it.
const DefaultStreamBodyBytes int64 = 64 << 20

// EffectiveStreamBodyLimit returns the stream-body bound in force, resolving zero to the finite default.
func (t Timeouts) EffectiveStreamBodyLimit() int64 {
	if t.StreamBody > 0 && t.StreamBody < 1<<63-1 {
		return t.StreamBody
	}
	return DefaultStreamBodyBytes
}

// EffectivePreContentLimit returns the pre-content hold-back bound actually in
// force. A zero or negative configured value means "unset", so it resolves to
// DefaultPreContentBufferBytes — the reader and the record therefore always
// agree on the value.
func (t Timeouts) EffectivePreContentLimit() int64 {
	if t.PreContentBuffer > 0 {
		return t.PreContentBuffer
	}
	return DefaultPreContentBufferBytes
}

// DefaultContextBudgetFraction is the policy default for the fraction of a
// model's declared context window a serialized prompt may occupy. The 0.8
// clamps the PROMPT ESTIMATE; the completion is NOT separately reserved —
// max_tokens / max_completion_tokens are not subtracted from the window — so
// the remaining 0.2 is the single allowance for BOTH the completion and the
// estimate's own error. It is configuration (Timeouts.ContextBudgetFraction),
// not a constant the guard embeds, so a retuned policy is reported on every
// attempt.
const DefaultContextBudgetFraction = 0.8

// promptBytesPerTokenHundredths is the CONSERVATIVE bytes-per-token assumption
// used to ESTIMATE a serialized prompt's token count, expressed in hundredths so
// the conversion is exact integer arithmetic (2.0 bytes/token).
//
// It is an ASSUMPTION, not a tokenizer measurement. 2.0 is a FLOOR for text
// density: prose measures around 2.58 B/token 's evidence (one
// 293,449-token / 758,032-byte request), while dense text — minified JSON,
// base64-like payloads, long identifiers — carries noticeably more tokens per
// byte. Dividing by 2.0 therefore yields a HIGHER token count than dividing by
// the measured prose mean, so dense text cannot slip under the declared window
// because the ratio was tuned to prose.
//
// The estimate is not exact and makes no exactness claim: it can over-count
// (and thereby refuse a prompt that would just have fit), and the guard's
// configured fraction is the ONE margin applied on top of it. It must never be
// read as a tokenizer's own count — PromptTokensReported, when the provider
// sends a usage frame, is the only measured value in the records.
const promptBytesPerTokenHundredths = 200

// promptBytesPerToken states the same ratio as a float for records and tests,
// so the divisor behind every recorded estimate is readable next to it.
const promptBytesPerToken = float64(promptBytesPerTokenHundredths) / 100

// EffectiveContextBudgetFraction returns the fraction actually in force. A
// zero (unset) value resolves to DefaultContextBudgetFraction; a value outside
// (0, 1] also resolves to the default so a bad configuration cannot silently
// widen (or delete) the guard. Validate names such a value for any caller that
// gates on it, so failing safe here never hides the defect.
func (t Timeouts) EffectiveContextBudgetFraction() float64 {
	if t.ContextBudgetFraction > 0 && t.ContextBudgetFraction <= 1 {
		return t.ContextBudgetFraction
	}
	return DefaultContextBudgetFraction
}

// DefaultNoContentProgress is the pre-content inactivity limit. The 15-minute
// window tolerates quiet provider intervals observed in practice. Unlike that
// issue's original absolute window, new reasoning extends it; a provider
// producing distinct work can continue beyond 15 minutes. Silent or duplicate
// reasoning is still bounded. TotalCallDeadline is an optional separate cap.
const DefaultNoContentProgress = 15 * time.Minute

// EffectiveNoContentProgress returns the contentless-stream bound actually in
// force. A zero or negative configured value means "unset", so it resolves to
// DefaultNoContentProgress and the reader and every record agree.
func (t Timeouts) EffectiveNoContentProgress() time.Duration {
	if t.NoContentProgress > 0 {
		return t.NoContentProgress
	}
	return DefaultNoContentProgress
}

// Validate reports a Timeouts value that cannot be applied as configured. It is
// deliberately separate from the Effective* accessors: those fail safe for a
// running gateway, while Validate names the defective value for a launcher or
// test instead of silently substituting the default.
//
// NewRouter ENFORCES it: a set Validate refuses is
// never used, the whole set falls back to DefaultTimeouts, and the refusal is
// published through Router.TimeoutProblem and every record's deadlines block. The
// check therefore must not reject a coherent contract — see the exemption for the
// unchanged contentless default below.
func (t Timeouts) Validate() error {
	if t.StreamBody < 0 || t.StreamBody == 1<<63-1 {
		return fmt.Errorf("stream body limit must be nonnegative and leave room for an overflow byte")
	}
	if t.TotalCallDeadline < 0 {
		return fmt.Errorf("total call deadline must not be negative")
	}
	if f := t.ContextBudgetFraction; f != 0 && !(f > 0 && f <= 1) {
		// Stated as the NEGATION of the valid range on purpose: NaN satisfies
		// neither `f <= 0` nor `f > 1`, so the previous positive form accepted
		// it silently while EffectiveContextBudgetFraction quietly substituted
		// the default.
		return fmt.Errorf("context budget fraction %v must be greater than 0 and at most 1", f)
	}
	if t.NoContentProgress != 0 {
		if t.NoContentProgress <= 0 {
			return fmt.Errorf("no-content progress bound %v must be positive", t.NoContentProgress)
		}
		// The ordering rule applies to a bound the caller CONFIGURED: the bound
		// exists to name a contentless stream before the whole per-attempt budget
		// expires, so a deliberately configured bound at or beyond that budget is
		// incoherent. The UNCHANGED default is exempt (review R2
		// LOW 1): a caller that shortens only the total call deadline makes the
		// default bound inert — the deadline owns the attempt — which is a
		// coherent contract, and refusing the whole set there would silently
		// replace a deliberately short deadline with the uncapped default.
		if t.NoContentProgress != DefaultNoContentProgress && t.TotalCallDeadline > 0 && t.NoContentProgress >= t.TotalCallDeadline {
			return fmt.Errorf("no-content progress bound %v must be shorter than the total call deadline %v", t.NoContentProgress, t.TotalCallDeadline)
		}
	}
	return nil
}

// promptMeasurement is one attempt's prompt-size measurement, taken from the
// REAL serialized request payload (never from the caller body estimate) so the
// per-attempt record states what was actually about to be sent.
type promptMeasurement struct {
	Bytes               int64
	TokensEstimate      int
	ContextWindowTokens int
	ContextBudgetTokens int
}

// estimatePromptTokens converts a serialized payload length into a token
// estimate with ONE rounding direction: UP (ceil(bytes / 2.0), computed as
// (bytes*100 + 199) / 200 in integers, so no floating-point boundary can round
// the other way). Rounding up is the conservative direction for a bound: it can
// refuse a prompt that just fits, never admit one that does not. The divisor is
// the conservative assumption documented on promptBytesPerTokenHundredths, not a
// measurement of this prompt's own tokenization.
func estimatePromptTokens(payloadBytes int64) int {
	if payloadBytes <= 0 {
		return 0
	}
	return int((payloadBytes*100 + promptBytesPerTokenHundredths - 1) / promptBytesPerTokenHundredths)
}

// measurePrompt derives one attempt's prompt measurements from the serialized
// payload length and the profile's declared window. Both derived numbers are
// stated in TOKENS — the estimate by rounding UP, the budget by rounding DOWN —
// so the guard compares like with like and the configured fraction is applied
// exactly once.
func measurePrompt(payloadBytes, windowTokens int, fraction float64) promptMeasurement {
	budget := 0
	if windowTokens > 0 && fraction > 0 {
		budget = int(float64(windowTokens) * fraction)
	}
	return promptMeasurement{
		Bytes:               int64(payloadBytes),
		TokensEstimate:      estimatePromptTokens(int64(payloadBytes)),
		ContextWindowTokens: windowTokens,
		ContextBudgetTokens: budget,
	}
}

// overBudget reports whether the pre-call guard must refuse this attempt.
//
// The comparison is in TOKENS against the fraction-derived budget, never
// against the raw window, so a policy that tightens or loosens the fraction
// changes the outcome. A profile that declares no
// window FAILS CLOSED: the guard exists because a call
// whose prompt cannot be sized is the runaway this issue is about, and a
// silent pass here is the hole the whole feature removes. config.Parse refuses
// a referenced profile without a window, so this only catches a
// ResolvedProfile built outside it.
func (m promptMeasurement) overBudget() bool {
	if m.ContextWindowTokens <= 0 {
		return true
	}
	return m.TokensEstimate > m.ContextBudgetTokens
}

// DefaultTimeouts uses dial+TLS 10 s, first byte 120 s, idle inter-chunk
// 60 s, no hard per-call deadline, error body 1 MiB, response body 16 MiB,
// streamed response 64 MiB, pre-content hold-back 16 MiB and pre-content inactivity 15 min.
func DefaultTimeouts() Timeouts {
	return Timeouts{
		Dial: 10 * time.Second, FirstByte: 120 * time.Second, IdleChunk: 60 * time.Second,
		HeartbeatCeiling: 3 * time.Minute,
		// Progress and inactivity govern the default lifecycle. A positive
		// caller-supplied limit remains an explicit per-attempt hard ceiling.
		TotalCallDeadline: 0,
		ErrorBody:         1 << 20, ResponseBody: 16 << 20,
		StreamBody:            DefaultStreamBodyBytes,
		PreContentBuffer:      DefaultPreContentBufferBytes,
		ContextBudgetFraction: DefaultContextBudgetFraction,
		NoContentProgress:     DefaultNoContentProgress,
	}
}

// originDeadlinePreContent names a total-call deadline that expired BEFORE any
// content-bearing byte reached the caller. It is deliberately distinct from the
// post-content deadline origin: only the former may enter fallback, because the
// caller has been handed no answer that a second attempt could duplicate
const originDeadlinePreContent = "total_call_deadline_pre_content"

// ErrTotalCallDeadlineExceeded is the named error returned when a provider
// call exceeds its total per-call deadline. It is deliberately distinct from
// the idle-chunk watchdog: keep-alive comments do not reset the idle watchdog,
// and the total call budget bounds even a provider that sends periodic
// keep-alives without content.
var ErrTotalCallDeadlineExceeded = errors.New("total call deadline exceeded")

// Failure categories. They name WHAT failed, not which credential or body was
// involved, so a routing log can be emitted without leaking either.
const (
	FailureNetwork     = "network"
	FailureTimeout     = "timeout"
	FailureRateLimit   = "rate_limit"
	FailureAuth        = "auth"
	FailureUnavailable = "unavailable"
	FailureServer      = "server"
	FailureMalformed   = "malformed"
	FailureRefusal     = "refusal"
	FailurePartial     = "partial_stream"
	// FailureEmptyCompletion names a clean transport that delivered no answer.
	// It is deliberately NOT a network failure: the provider is healthy, the
	// attempt simply produced nothing, and the same request will produce the
	// same nothing at the next provider — so it is terminal, not retryable.
	FailureEmptyCompletion = "empty_completion"
	// FailureReasoningExhausted names the empty completion whose cause is known:
	// finish_reason "length" with zero content deltas means the model spent the
	// whole completion budget on reasoning. The CATEGORY stays empty_completion
	// so the caller-visible refusal is unchanged; this origin keeps a parameter
	// starvation from reading as a provider fault.
	FailureReasoningExhausted = "reasoning_budget_exhausted"
	// FailureResponseBufferOverflow names a LOCAL hold-back overflow: the
	// gateway's own pre-content buffer filled before the provider delivered a
	// content or tool_calls delta. Reporting it as "network" erased the owner
	// AND cooled the provider down for behaving correctly, which is the exact
	// chain measured end to end (local buffer abort -> network classification ->
	// provider cooldown -> reduced fallback -> 502). It is a fallback trigger
	// like any pre-content failure, but never a provider-health penalty
	FailureResponseBufferOverflow = "response_buffer_overflow"
	// FailurePromptOverContextBudget names a prompt that the gateway refused to
	// SEND because its conservative token estimate exceeded the configured
	// fraction of THAT profile's declared context window.
	// No request is issued for the refused profile and there is no
	// provider-health consequence — the provider never saw it. The refusal is
	// per PROFILE, not per prompt: windows are declared per
	// provider/profile (config.go), so a later, larger-window choice can admit
	// the same prompt and the router tries it. The call
	// is reported as this failure only when no remaining profile admitted the
	// prompt, which is also the only case where the 422 "not retryable" reading
	// is honest (review M3).
	FailurePromptOverContextBudget = "prompt_over_context_budget"
	// FailureNoContentFromProvider names an established 200 stream that
	// delivered bytes but no content or tool_calls delta within the configured
	// bound. It is deliberately distinct from "network": the
	// transport was healthy, the model spent the call without emitting an
	// answer, and the correct consequence is the existing bounded fallback. The
	// category is EXEMPT from provider-health cooldown only when the recorded
	// CAUSE is our own bound expiring (NoContentCauseTimer); a genuine socket
	// failure on the established stream (NoContentCauseTransport) keeps the
	// provider's 30-second network cooldown, because that IS evidence about the
	// provider's transport.
	FailureNoContentFromProvider = "no_content_from_provider"
)

// AttemptError is one failed attempt.
type AttemptError struct {
	Provider string
	Profile  string
	ModelID  string
	Category string
	Status   int
	// ResponseHeaders says whether the provider's response headers actually
	// arrived. AttemptRecord has carried this fact since
	// attempts.jsonl while errors.jsonl could not, so a row with zero bytes could not be
	// told apart from a provider that never answered at all.
	ResponseHeaders bool
	Message         string
	RetryAfter      time.Duration
	// origin names WHICH boundary failed in the structured vocabulary the
	// per-attempt record uses (a stream-read kind, "transport",
	// "first_byte_timeout", "http_status", "total_call_deadline",...). It is
	// unexported because it is diagnostic plumbing, never a caller-facing
	// contract; failureKind() falls back to the category derived from it.
	origin string
	// cause is the original wrapped error behind Message (the stream read error,
	// the transport error, the body read error). It is what lets a record say
	// "connection reset" instead of "network" without re-deriving it from a
	// string.
	cause error
	// NoContentCause is the RECORDED cause of a no_content_from_provider
	// attempt, from the reader's closed set {transport, timer}. It is empty for every other category. The
	// category alone cannot carry this: a contentless provider outcome covers
	// both a socket that failed on an established stream (a provider-health
	// fact) and our own NoContentProgress bound expiring (no provider-health
	// fact at all), and the cooldown decision must distinguish them.
	NoContentCause string
	// PromptBytes, PromptTokensEstimate, ContextWindowTokens and
	// ContextBudgetTokens are the failing attempt's prompt measurements, taken
	// from the SERIALIZED request payload. They travel on the error so a caller
	// that only has the error can record what was about to be sent.
	PromptBytes          int64
	PromptTokensEstimate int
	ContextWindowTokens  int
	ContextBudgetTokens  int
}

// failureKind reports the structured origin of the failure, falling back to the
// category when the attempt did not carry one.
func (e AttemptError) failureKind() string {
	if e.origin != "" {
		return e.origin
	}
	return e.Category
}

// markResponse records that the provider's response headers DID arrive, so a
// record built from this attempt can state it instead of leaving a zero status
// to mean both "no headers" and "headers with nothing after them".
func (e *AttemptError) markResponse(status int) {
	if status == 0 {
		return
	}
	e.Status, e.ResponseHeaders = status, true
}

// recordedMessage is the detail-bearing text this attempt contributes to the
// trace records (attempt_messages and failure_message). Message itself stays
// the caller-facing shape, which must not quote local socket detail; the
// original wrapped read error is appended here so a record can tell an i/o
// timeout from a connection reset. Without this the two
// contracts collide: enriching Message would leak socket detail into a response
// body, and leaving it generic would record every transport failure as the same
// anonymous string.
func (e AttemptError) recordedMessage() string {
	var readErr *StreamReadError
	if errors.As(e.cause, &readErr) {
		if detail := readErr.RecordedText(); detail != "" {
			return detail
		}
	}
	return e.Message
}

// Error renders one failed attempt: provider, category, HTTP status and message.
func (e AttemptError) Error() string {
	if e.Status != 0 {
		return fmt.Sprintf("%s: %s (status %d): %s", e.Provider, e.Category, e.Status, e.Message)
	}
	return fmt.Sprintf("%s: %s: %s", e.Provider, e.Category, e.Message)
}

// SkippedChoice records a choice that was never attempted and why.
type SkippedChoice struct {
	Provider string
	Profile  string
	Reason   string
}

// ExhaustedError is the structured "no attempt succeeded" error.
type ExhaustedError struct {
	Agent     string
	Attempted []AttemptError
	Skipped   []SkippedChoice
	// Deadline is true when the final attempt was cut by the total per-call
	// deadline rather than a provider-reported failure. The attempts already
	// made remain in Attempted so a retried run records its attempt count and
	// last failure classification.
	Deadline bool
	// EmptyCompletion is true when at least one attempt ran to a clean
	// transport completion that delivered no content. It lets the refusal be
	// reported as non-retryable: the caller replaying the identical turn is
	// what turned a single empty answer into ~8 full turns and ~495 seconds.
	EmptyCompletion bool
	// PromptOverBudget is true when the prompt exceeded the configured fraction
	// of EVERY attempted profile's declared context window, so the guard's
	// refusal is the whole explanation of the exhaustion. It is
	// computed from the attempts, not set by the first refusal: a refusal in a
	// small-window profile leaves the call free to try a larger-window one
	// (review M3). When true the refusal is reported as non-retryable, because
	// re-sending the same prompt cannot change the fit.
	PromptOverBudget bool
	// LastAttemptStats is what the FINAL attempted stream delivered, carried on
	// the error so a caller that only has the error in hand can still record
	// measured statistics instead of defaults.
	LastAttemptStats *StreamStats
	// CallStats is the measured aggregate of EVERY stream attempt the call made.
	// LastAttemptStats is deliberately reset for each attempt so a later
	// pre-stream failure cannot borrow the previous attempt's numbers; this
	// aggregate is what keeps those measurements on the per-call error row
	// instead of erasing them. It is nil when the
	// call never had a stream.
	CallStats *StreamStats
	// Commit is the CALL's commitment state when it was exhausted:
	// whether the HTTP response had already been committed, whether any provider
	// content had been committed, and how many transport heartbeats the caller
	// received. A failure is signalled IN-STREAM exactly when
	// HeadersCommitted && !ContentCommitted; this is the fact a record uses to
	// explain why the caller received 200 plus an error frame instead of 502.
	Commit TransportCommit
}

// Error renders every attempt that was made and every choice that was skipped, so a caller can see why
// nothing was left to try.
func (e *ExhaustedError) Error() string {
	parts := make([]string, 0, len(e.Attempted)+len(e.Skipped))
	for _, attempt := range e.Attempted {
		parts = append(parts, "attempted "+attempt.Error())
	}
	for _, skipped := range e.Skipped {
		parts = append(parts, fmt.Sprintf("skipped %s/%s (%s)", skipped.Provider, skipped.Profile, skipped.Reason))
	}
	return fmt.Sprintf("all model choices for agent %q failed: %s", e.Agent, strings.Join(parts, "; "))
}

// Unwrap reports the named total-call-deadline error when the final attempt was
// cut by the total per-call deadline. A caller can therefore keep using
// errors.Is(err, ErrTotalCallDeadlineExceeded) while still reading the attempt
// count and last failure classification from Attempted.
func (e *ExhaustedError) Unwrap() error {
	if e.Deadline {
		return ErrTotalCallDeadlineExceeded
	}
	return nil
}

// PartialStreamError reports a stream that broke after output was exposed. It
// is deliberately NOT a fallback trigger: the caller already received bytes,
// and replaying them (or the tool side effects behind them) is forbidden.
type PartialStreamError struct {
	Attempt AttemptError
	Written int
	// Stats is what the broken stream delivered before it was cut, carried on
	// the error so the failure record carries measurements even though the
	// router has already returned.
	Stats StreamStats
	// Commit is the CALL's commitment state when the stream broke. A partial stream has necessarily committed both the response and
	// content, but it may also have been held open by transport heartbeats for a
	// while first — and that heartbeat count and buffering window are
	// measurements the call record cannot recover from anywhere else. Carrying
	// the state, instead of the reader re-deriving a bare pair of booleans, is
	// what keeps those measurements on a partial-stream row.
	Commit TransportCommit
}

// Error reports how many bytes reached the caller before the stream failed, and that no fallback ran.
func (e *PartialStreamError) Error() string {
	return fmt.Sprintf("upstream stream failed after %d byte(s) were delivered to the caller (no fallback, no replay): %v", e.Written, e.Attempt)
}

// ResultMeta identifies what actually served one invocation.
type ResultMeta struct {
	Provider string        `json:"provider"`
	Profile  string        `json:"profile"`
	ModelID  string        `json:"model"`
	Attempts int           `json:"attempts"`
	Duration time.Duration `json:"duration"`
	Fallback bool          `json:"fallback"`
}

// RoutingEvent is the secret-free structured log line for one attempt.
//
// It is the SINGLE measurement a per-attempt record and the human gateway.log
// line are both rendered from, so the two artifacts cannot disagree about what
// happened: one event, rendered twice.
type RoutingEvent struct {
	Correlation ReviewCorrelation `json:"correlation"`
	Agent       string
	Provider    string
	Profile     string
	Route       string
	ModelID     string
	// Effort is the reasoning effort the profile applied to this attempt. It is
	// recorded because it is NOT pinned by the caller's body: the router merges it
	// into the parameters at send time, so a replay would otherwise silently use
	// whatever the profile says NOW.
	Effort               string
	Attempt              int
	Duration             time.Duration
	Failure              string
	Outcome              string
	BytesWritten         int
	UpstreamBytesWritten int
	// Heartbeats is how many SSE comment frames the stream carried. Without it
	// the heartbeat ceiling is unfalsifiable: the counter existed in StreamStats
	// and was silently dropped before the record was written.
	Heartbeats int
	// StatsMeasured says whether the stream counters on this event are a
	// MEASUREMENT (an attempt that streamed) or the zero placeholder of an
	// attempt that never had a stream.
	StatsMeasured bool
	ContentDeltas int
	// BytesReceived is what the upstream delivered, measured at the reader.
	BytesReceived int
	Terminal      string
	FinishReason  string
	// PreContentLimitBytes is the hold-back limit actually in force for this
	// attempt, READ FROM CONFIGURATION (Timeouts.PreContentBuffer) rather than a
	// duplicated logging constant, and PreContentBufferedBytes is the peak number
	// of bytes that hold-back held — the count resident at termination for an
	// attempt that died on the boundary. Together they make a
	// response_buffer_overflow attributable to a limit instead of a guess
	PreContentLimitBytes    int64
	PreContentBufferedBytes int64
	// TransportHeartbeats is what the GATEWAY emitted to the caller while
	// buffering, and HeadersCommitted/ContentCommitted/BufferingDuration are the
	// two commitments kept apart. They are separate from Heartbeats
	// (upstream comments) by design.
	TransportHeartbeats int
	HeadersCommitted    bool
	ContentCommitted    bool
	BufferingDuration   time.Duration
	// StartedAt and EndedAt bracket the attempt itself, so a failure can be
	// placed on a timeline without inferring it from ordering.
	StartedAt time.Time
	EndedAt   time.Time
	// UpstreamStatus is the provider's HTTP status (0 when no response headers
	// arrived); ResponseHeaders says whether they did.
	UpstreamStatus  int
	ResponseHeaders bool
	// RequestRef identifies the retained outbound provider request for a
	// FAILED attempt.
	// It is nil on a successful attempt, on an attempt that built no request,
	// and on one that built a request but never issued it (the context-budget
	// guard). The reference is produced by the trace recorder's bounded,
	// redacting path, so this event never carries the bytes themselves.
	RequestRef *PayloadRef
	// PromptBytes and PromptTokensEstimate are the SERIALIZED prompt's size and
	// the conservative token estimate derived from it; ContextWindowTokens and
	// ContextBudgetTokens are the declared window and the policy budget the
	// attempt was measured against. PromptTokensReported is what the PROVIDER
	// said the prompt cost, when it sent a usage frame — a measurement, not an
	// estimate — and PromptTokensReportedMeasured says whether that measurement
	// exists, so a provider-reported ZERO is distinguishable from an unmeasured
	// zero.
	PromptBytes                  int64
	PromptTokensEstimate         int
	ContextWindowTokens          int
	ContextBudgetTokens          int
	PromptTokensReported         int
	PromptTokensReportedMeasured bool
	// PromptTokensCachedReported and PromptTokensCacheWriteReported are the
	// provider's cache hit and cache write for this attempt, each with the same
	// presence rule: the Measured flag says whether a usage frame supplied it, so
	// a reported zero is not confused with an unmeasured one.
	PromptTokensCachedReported             int
	PromptTokensCachedReportedMeasured     bool
	PromptTokensCacheWriteReported         int
	PromptTokensCacheWriteReportedMeasured bool
	// CompletionTokensReported and ReasoningTokensReported attribute an attempt's
	// duration to generated output and to thinking, each with its own presence
	// flag.
	CompletionTokensReported         int
	CompletionTokensReportedMeasured bool
	ReasoningTokensReported          int
	ReasoningTokensReportedMeasured  bool
	// CostUSD is the provider's own charge for this attempt when its usage frame
	// reported one, and CostUSDMeasured distinguishes a measured zero from
	// absent.
	CostUSD         float64
	CostUSDMeasured bool
	// Error is the structured failure detail, including the original wrapped
	// read error; IdleWatchdog says our own watchdog fired rather than the
	// provider failing.
	Error        *RecordedError
	IdleWatchdog bool
	// NoContentCause is the RECORDED cause of a no_content_from_provider
	// outcome, from the closed set {transport, timer}. It is empty for every other failure. The category says
	// WHAT was observed (an established stream that produced no answer); this
	// says WHO ended it, which is what the cooldown decision needs: a socket
	// failure keeps the provider's network cooldown, our own contentless bound
	// does not.
	NoContentCause string
	// ParentContext and AttemptContext say whether the caller left, our own
	// budget expired, or the provider failed.
	ParentContext  ContextState
	AttemptContext ContextState
	// CancellationCausation is the ORDERED caller-cancellation verdict: whether
	// the caller's cancellation terminated the attempt (the exemption applies),
	// whether an upstream fault preceded or was independent of it (it cannot
	// apply), or whether the recorded facts cannot order the two (it cannot
	// apply, and "ambiguous" records why instead of leaving it silent). It is
	// set only for the fallback outcome, the only one that makes a cooldown
	// decision, and only when the caller had left.
	CancellationCausation CancellationCausation
	// Skipped names every provider not attempted for this call, with the reason.
	Skipped []SkippedChoice
	// Deadlines and Build are the gateway's effective contract and identity.
	Deadlines Timeouts
	// TimeoutProblem names a configured timeout set this gateway REFUSED and
	// replaced with the defaults. It is empty when
	// the configured budgets were applied as given, so a record states the
	// contract in force without implying a substitution that never happened.
	TimeoutProblem string
	Build          BuildIdentity
	// RequestID is the per-call join key; Time is the moment the event was
	// recorded. Both exist so one line can be matched to its call record and
	// placed on a timeline without guessing from ordering.
	RequestID string
	Time      time.Time
}

// LogLine renders this event as the human-readable gateway.log line. It lives
// in the package rather than in the binary so the human artifact and the
// machine artifact are provably the same event, and a field added to one cannot
// silently miss the other.
func (e RoutingEvent) LogLine() string {
	bytesWritten := ""
	if e.Outcome == "synthetic_truncation" {
		bytesWritten = fmt.Sprintf(" bytes_written=%d upstream_bytes_written=%d", e.BytesWritten, e.UpstreamBytesWritten)
	}
	streamDetail := ""
	if e.Terminal != "" || e.ContentDeltas != 0 || e.FinishReason != "" || e.Heartbeats != 0 {
		streamDetail = fmt.Sprintf(" heartbeats=%d content_deltas=%d terminal=%s finish_reason=%s", e.Heartbeats, e.ContentDeltas, e.Terminal, e.FinishReason)
	}
	// The hold-back accounting is rendered only when it exists, the same way the
	// synthetic-truncation byte counts are: a non-streaming attempt has no
	// pre-content buffer at all. Both numbers are the record's own fields, so the
	// human line and the machine record cannot disagree.
	if e.PreContentLimitBytes != 0 || e.PreContentBufferedBytes != 0 {
		streamDetail += fmt.Sprintf(" pre_content_limit_bytes=%d pre_content_buffered_bytes=%d", e.PreContentLimitBytes, e.PreContentBufferedBytes)
	}
	// The commitment facts are rendered whenever a stream existed, so a line can
	// always answer "was the response committed before the answer was?" and "how
	// many comments did the caller receive while it waited?".
	if e.HeadersCommitted || e.ContentCommitted || e.TransportHeartbeats != 0 {
		streamDetail += fmt.Sprintf(" headers_committed=%t content_committed=%t transport_heartbeats=%d",
			e.HeadersCommitted, e.ContentCommitted, e.TransportHeartbeats)
		if e.BufferingDuration > 0 {
			streamDetail += " buffering=" + e.BufferingDuration.String()
		}
	}
	// A refused timeout configuration is stated on the line itself, not only in
	// the structured record: the contract in force is the defaults, and a line
	// that reported them without this marker would silently present a
	// substituted contract as the configured one.
	deadlineDetail := ""
	if e.TimeoutProblem != "" {
		deadlineDetail = " deadlines_refused=true"
	}
	// The no-content CAUSE is on the human line whenever it exists, for the same
	// reason every other measured fact is: the line and the machine record are one
	// event, and a cooldown that differs between them would be inexplicable from
	// either.
	causeDetail := ""
	if e.NoContentCause != "" {
		causeDetail = " no_content_cause=" + e.NoContentCause
	}
	// Provider-measured token counts are on the line whenever they exist. Without
	// them a twenty-minute attempt is only a duration: the line cannot say whether
	// the time went into thinking, into output, or into waiting, and the cache
	// columns make a re-prefill distinguishable from a cache hit.
	usageDetail := ""
	if e.PromptTokensReportedMeasured {
		usageDetail += fmt.Sprintf(" prompt_tokens=%d", e.PromptTokensReported)
	}
	if e.PromptTokensCachedReportedMeasured {
		usageDetail += fmt.Sprintf(" prompt_tokens_cached=%d", e.PromptTokensCachedReported)
	}
	if e.PromptTokensCacheWriteReportedMeasured {
		usageDetail += fmt.Sprintf(" prompt_tokens_cache_write=%d", e.PromptTokensCacheWriteReported)
	}
	if e.CompletionTokensReportedMeasured {
		usageDetail += fmt.Sprintf(" completion_tokens=%d", e.CompletionTokensReported)
	}
	if e.ReasoningTokensReportedMeasured {
		usageDetail += fmt.Sprintf(" reasoning_tokens=%d", e.ReasoningTokensReported)
	}
	return fmt.Sprintf("modelrouter: ts=%s req_id=%s agent=%s provider=%s profile=%s route=%s attempt=%d duration=%s failure=%s outcome=%s%s%s%s%s%s",
		e.Time.UTC().Format(time.RFC3339Nano), e.RequestID, e.Agent, e.Provider, e.Profile, e.Route, e.Attempt, e.Duration, e.Failure, e.Outcome, bytesWritten, streamDetail, deadlineDetail, causeDetail, usageDetail)
}

type cooldownEntry struct {
	until time.Time
	// since is when this block FIRST began and is never reset by a re-arm, so a
	// block that keeps being renewed still reads as old. The lift below uses it
	// to choose which block to probe first.
	since time.Time
	// cause is the failure category that armed the block. The lift is cause-
	// gated: a block the provider asked for (rate limit / auth) is a decision we
	// respect and never probe, while a transient transport/server block is our
	// own guess about availability and may be probed exactly once.
	cause string
	// lifted records that this block has already been probed once. It is the
	// bound that stops the lift degenerating into "retry on every call".
	lifted bool
	// liftedAt is when the probe was spent. The bound is measured from HERE,
	// not from the block's expiry: an attempt can run longer than the block it
	// probes (first-byte budget versus a 30-60s transient block), so a rule keyed
	// on `until` alone would let the block lapse mid-attempt and be probed again.
	liftedAt time.Time
}

// Router owns selection, availability and fallback. It is safe for concurrent
// use: all mutable state is guarded, and a resolved profile is a value.
type Router struct {
	lifecycle         *GatewayLifecycle
	decorateTransport func(http.RoundTripper) http.RoundTripper
	observe           func(string, any)
	// deltaObserver receives one call per completed SSE event, with that frame's
	// identity and its classified counts. It is how an agent log accounts for
	// provider output without the router knowing what an agent log is.
	deltaObserver func(FrameIdentity, DeltaCounts)
	cfg           *Config
	timeouts      Timeouts
	client        *http.Client
	now           func() time.Time
	rng           *lockedRand
	// prices answers "what does this model cost at this provider right now" for
	// the `price` selection mode. The default reads the provider catalogs over
	// HTTP; a test or an operator may install another source.
	prices PriceSource
	logf   func(RoutingEvent)
	// attemptf receives the machine-readable per-attempt record for every
	// attempt. It is fed from the SAME RoutingEvent the human log line is
	// rendered from, so the structured artifact can never be poorer than the
	// human one.
	attemptf func(AttemptRecord)
	// attemptRequestf persists the serialized outbound provider request of a
	// FAILED attempt through the trace recorder's established bounding and
	// redaction path, and returns the reference joined to that attempt's row
	//. It is separate
	// from attemptf because the router never writes a payload itself: the
	// recorder owns the bound, the redaction and the fail-closed marker.
	attemptRequestf func(requestID string, attempt int, payload []byte) PayloadRef
	// build identifies the gateway binary in every record it writes.
	build BuildIdentity
	// timeoutProblem is a configured Timeouts value that Timeouts.Validate
	// REFUSED. Such a set is never partially applied: the whole contract falls
	// back to DefaultTimeouts (so no half-valid budget can run) and the refusal
	// is retained here, exposed through TimeoutProblem, and written into every
	// attempt's deadlines block, so the substitution is never silent
	timeoutProblem error
	// credentials resolves a provider key from the environment first and (only
	// when the broker option is set) from the local OpenCode service store.
	credentials *credentialBroker
	// cooldownLookup is the CALLER's own cooldown source (the CLI's on-disk
	// list), consulted by ResolveChoice only. Order keeps its in-memory map,
	// because a long-lived gateway must not re-read an external file per
	// request.
	cooldownLookup CooldownLookup
	// heartbeatInterval is how often a transport heartbeat (an SSE comment) is
	// emitted to the CALLER while the gateway holds back pre-content framing
	//. It is an EMISSION cadence, not a deadline: it appears in no
	// Timeouts field and changes none of them.
	heartbeatInterval time.Duration

	mu          sync.Mutex
	cooldowns   map[string]cooldownEntry
	maxCooldown time.Duration

	// stickyMu guards sticky, the per-role selection order pinned on the first
	// request. One gateway process serves one coordinator run (a private
	// gateway) or one fleet serve; keeping the order fixed for the process
	// lifetime is what preserves the provider-side prompt cache and the
	// reasoning continuation intra-operation.
	stickyMu      sync.Mutex
	sticky        map[string][]ResolvedProfile
	stickyPending map[string]*stickyInitialization
}

// stickyInitialization shares one in-flight first-use selection (including a
// price catalog read) across concurrent callers for the same role, so the
// gateway pins its order exactly once per process.
type stickyInitialization struct {
	done        chan struct{}
	order       []ResolvedProfile
	prices      map[string]Price
	priceLookup string
	err         error
}

// CooldownLookup reports whether one profile is currently cooling down in the
// CALLER's own state, together with the reason to report for the skip. It
// carries a reason (not a deadline) because the caller's source — the
// resolver's on-disk list — knows no expiry, and the resolver's skip text is
// part of its output contract.
type CooldownLookup func(profile ResolvedProfile) (reason string, cooling bool)

// RouterOption customizes a Router (test seams).
type RouterOption func(*Router)

// WithTimeouts overrides the bounded budgets.
func WithTimeouts(timeouts Timeouts) RouterOption { return func(r *Router) { r.timeouts = timeouts } }

// WithClock overrides the clock used for cooldowns.
func WithClock(now func() time.Time) RouterOption { return func(r *Router) { r.now = now } }

// WithPriceSource installs the source the `price` selection mode reads. The
// zero value is the HTTP catalog reader; a test supplies a fixed one.
func WithPriceSource(source PriceSource) RouterOption { return func(r *Router) { r.prices = source } }

// WithRandSource seeds the `random` selection mode deterministically.
func WithRandSource(seed int64) RouterOption { return func(r *Router) { r.rng = newLockedRand(seed) } }

// WithLogger installs the structured routing log sink.
func WithLogger(logf func(RoutingEvent)) RouterOption { return func(r *Router) { r.logf = logf } }

// WithAttemptRecorder installs the per-attempt diagnostic sink: one call per
// attempt the router makes, carrying the measured facts the machine-readable
// artifact needs. It is separate from the human log sink so a
// gateway can write one, the other, or both without changing routing.
func WithAttemptRecorder(sink func(AttemptRecord)) RouterOption {
	return func(r *Router) { r.attemptf = sink }
}

// WithAttemptRequestRecorder installs the sink that retains one FAILED
// attempt's serialized outbound provider request (follow-up from
// Dispatcher directive 3144). The sink is the trace recorder's own bounded,
// redacting entry point, so the router never writes bytes and cannot bypass the
// redaction gate. A SUCCESSFUL attempt is not captured here: calls.jsonl already
// carries that call's request payload, and the per-attempt row exists to
// diagnose an attempt that did not succeed.
func WithAttemptRequestRecorder(sink func(requestID string, attempt int, payload []byte) PayloadRef) RouterOption {
	return func(r *Router) { r.attemptRequestf = sink }
}

// WithBuildIdentity stamps every record with the gateway binary's identity, so
// a record can be attributed to a build without guessing which binary wrote it.
func WithBuildIdentity(identity BuildIdentity) RouterOption {
	return func(r *Router) { r.build = identity }
}

// WithHTTPClient overrides the upstream HTTP client (test seam).
func WithHTTPClient(client *http.Client) RouterOption { return func(r *Router) { r.client = client } }

// WithServiceCredentialBroker enables the local OpenCode service credential
// broker. It is OPT-IN so a Router built for tests consults the environment
// only, even on a host whose ~/.local/state/opencode/service.json holds live
// keys. cmd/blesbok enables it for its serve and resolve modes.
func WithServiceCredentialBroker() RouterOption {
	return func(r *Router) { r.credentials = newCredentialBroker(true) }
}

// WithCooldownLookup installs the caller's cooldown source. ResolveChoice
// consults it BEFORE the credential and before the in-memory cooldown, so a
// caller-side skip keeps its own reason text; Order never consults it.
func WithCooldownLookup(lookup CooldownLookup) RouterOption {
	return func(r *Router) { r.cooldownLookup = lookup }
}

// WithTransportHeartbeat sets the SSE-comment emission cadence used while a
// streaming call holds back pre-content framing. It is a test and
// operation seam, NOT a timeout: a negative value disables emission entirely, a
// zero value means "use DefaultTransportHeartbeatInterval", and no Timeouts
// field is affected either way.
func WithTransportHeartbeat(interval time.Duration) RouterOption {
	return func(r *Router) { r.heartbeatInterval = interval }
}

// NewRouter builds a router over an already validated configuration.
func NewRouter(cfg *Config, options ...RouterOption) *Router {
	router := &Router{
		cfg: cfg, timeouts: DefaultTimeouts(), now: time.Now, rng: newLockedRand(time.Now().UnixNano()),
		prices:    NewPriceCatalog(),
		cooldowns: map[string]cooldownEntry{}, maxCooldown: 15 * time.Minute,
		credentials: newCredentialBroker(false), sticky: map[string][]ResolvedProfile{},
		stickyPending: map[string]*stickyInitialization{},
		build:         BuildIdentity{Gateway: "modelrouter", BuildDate: "unknown", BuildRevision: "unknown", PID: os.Getpid()},
	}
	for _, option := range options {
		option(router)
	}
	// Invalid timeout configuration must not be silently USED. Timeouts.Validate is the authority on what can be applied
	// as configured, and this constructor is the one place every caller passes
	// through, so the check lives here rather than only in a caller that might
	// forget it. A refused set is never PARTIALLY applied: the whole contract
	// falls back to DefaultTimeouts, because a valid subset beside one invalid
	// value is a contract nobody configured, and the refusal is retained and
	// published (TimeoutProblem, and the deadlines block of every record).
	if err := router.timeouts.Validate(); err != nil {
		router.timeoutProblem = err
		router.timeouts = DefaultTimeouts()
	}
	// The effective pre-content limit is part of the contract every record
	// reports, so an unset value is resolved ONCE here: the Deadlines block then
	// states the bound actually in force, and the reader and the record can never
	// disagree about it.
	router.timeouts.PreContentBuffer = router.timeouts.EffectivePreContentLimit()
	// The contentless-stream bound is resolved once for the same reason: the
	// reader enforces the value the record reports.
	router.timeouts.NoContentProgress = router.timeouts.EffectiveNoContentProgress()
	// The transport-heartbeat cadence is resolved once, the same way: an unset
	// value means "use the default", and a NEGATIVE value means "emit none" so a
	// caller can prove a stream carries no comments at all.
	if router.heartbeatInterval == 0 {
		router.heartbeatInterval = DefaultTransportHeartbeatInterval
	}
	if router.client == nil {
		router.client = &http.Client{Transport: &http.Transport{
			Proxy: nil, DisableCompression: true,
			DialContext:            (&net.Dialer{Timeout: router.timeouts.Dial}).DialContext,
			MaxResponseHeaderBytes: 64 << 10,
		}}
	}
	router.credentials.observe = router.observe
	if router.decorateTransport != nil {
		client := *router.client
		base := client.Transport
		if base == nil {
			base = http.DefaultTransport
		}
		client.Transport = router.decorateTransport(base)
		router.client = &client
	}
	return router
}

// Config exposes the router's configuration.
func (r *Router) Config() *Config { return r.cfg }

// TimeoutProblem reports the configured timeout set this router REFUSED at
// construction, or nil when the configured budgets were applied as given. A
// non-nil value means the gateway is running on DefaultTimeouts and every
// attempt record's deadlines block says so; a caller that treats an invalid
// timeout configuration as fatal can gate on this without re-running Validate on
// a set the constructor has already replaced.
func (r *Router) TimeoutProblem() error {
	if r == nil {
		return nil
	}
	return r.timeoutProblem
}

// Order returns the attempts for one invocation in selection order, together
// with the choices that are not currently eligible.
//
// The order is STICKY for the lifetime of this Router. A private modelrouter
// process serves exactly one coordinator run (start-agent-coordinator.sh starts
// a dedicated gateway), so the `random` shuffle and — for a `price` role — the
// current provider catalog read that orders choices cheapest-first are resolved
// ONCE, on the first request for a role, and every later request in that run
// reuses the same provider+model order. That is what preserves the
// provider-side prompt cache and the reasoning continuation intra-operation; it
// also stops a `random` role from silently switching provider between turns
// while a session model assertion says otherwise, and makes a `price` role's
// actual gateway calls follow the cheapest provider instead of configured
// order. Credential and cooldown filtering is re-applied on every call, so a
// failed provider is skipped without disturbing the pinned order (and it is
// preferred again automatically once its cooldown expires). When EVERY pinned
// choice is cooling down, the OLDEST block is lifted and that profile is
// returned rather than an empty attempt list: the cooldowns are our own
// bookkeeping, so an empty list would block the role while an upstream could
// still serve (see probeCandidate). Order is EXPORTED and returns a cooling
// profile as eligible when a probe is available: a caller that attempts from
// Order's output without claiming the probe first bypasses the once-per-block
// bound, so Execute/ExecuteStream are the callers that honour it.
func (r *Router) Order(agent string) ([]ResolvedProfile, []SkippedChoice, error) {
	return r.OrderContext(context.Background(), agent)
}

// OrderContext is Order with a caller deadline for a `price` role's catalog
// read during the first resolution of the sticky order.
func (r *Router) OrderContext(ctx context.Context, agent string) ([]ResolvedProfile, []SkippedChoice, error) {
	profiles, skipped, _, err := r.orderWithProbeContext(ctx, agent)
	return profiles, skipped, err
}

// orderWithProbe also returns the block the caller may probe once, when every
// choice is cooling. The probe is NOT applied here: selection cannot know that
// an attempt will follow, so the attempt site records it (markProbed).
func (r *Router) orderWithProbe(agent string) ([]ResolvedProfile, []SkippedChoice, *blockedChoice, error) {
	return r.orderWithProbeContext(context.Background(), agent)
}

func (r *Router) orderWithProbeContext(ctx context.Context, agent string) ([]ResolvedProfile, []SkippedChoice, *blockedChoice, error) {
	agentConfig, ok := r.cfg.Agents[agent]
	if !ok {
		return nil, nil, nil, refuse("agent %q is not configured (configured: %s)", agent, strings.Join(r.cfg.Roles(), ", "))
	}
	configured, err := r.cfg.Eligible(agent)
	if err != nil {
		return nil, nil, nil, err
	}
	profiles, prices, priceLookup, initialized, err := r.initialStickyOrder(ctx, agent, agentConfig, configured)
	if err != nil {
		return nil, nil, nil, err
	}
	eligible := make([]ResolvedProfile, 0, len(profiles))
	blocked := make([]blockedChoice, 0, len(profiles))
	skipped := []SkippedChoice{}
	for _, profile := range profiles {
		if _, present := r.credential(profile); !present {
			skipped = append(skipped, SkippedChoice{Provider: profile.Provider, Profile: profile.Profile, Reason: "credential " + profile.APIKeyEnv + " is not present"})
			continue
		}
		if state := r.cooldown(profile); state.active {
			blocked = append(blocked, blockedChoice{profile: profile, state: state})
			skipped = append(skipped, SkippedChoice{Provider: profile.Provider, Profile: profile.Profile, Reason: "cooling down until " + state.until.UTC().Format(time.RFC3339)})
			continue
		}
		eligible = append(eligible, profile)
	}
	var probe *blockedChoice
	if len(eligible) == 0 {
		// Never hand back an empty attempt list when a probative block is the
		// only reason: name the candidate and let the attempt site record it.
		if candidate, ok := r.probeCandidate(blocked); ok {
			eligible = append(eligible, candidate.profile)
			skipped = dropSkipped(skipped, candidate.profile)
			probe = &candidate
		}
	}
	if initialized && r.observe != nil {
		audit := buildSelectionAudit(agent, selectionSourceGateway, agentConfig, configured, eligible, skipped, prices, priceLookup, RequestIDFromContext(ctx))
		r.observe("selection", audit)
	}
	return eligible, skipped, probe, nil
}

// initialStickyOrder pins the role's selection order once per gateway process.
// It shares in-flight initialization so concurrent first calls perform one
// price catalog read and emit one selection decision. The returned bool tells
// the caller it performed that initialization and should publish the audit.
func (r *Router) initialStickyOrder(ctx context.Context, agent string, agentConfig AgentConfig, configured []ResolvedProfile) ([]ResolvedProfile, map[string]Price, string, bool, error) {
	for {
		r.stickyMu.Lock()
		if pinned, present := r.sticky[agent]; present {
			r.stickyMu.Unlock()
			return append([]ResolvedProfile(nil), pinned...), nil, "", false, nil
		}
		if pending, present := r.stickyPending[agent]; present {
			r.stickyMu.Unlock()
			select {
			case <-pending.done:
			case <-ctx.Done():
				return nil, nil, "", false, ctx.Err()
			}
			r.stickyMu.Lock()
			order := append([]ResolvedProfile(nil), pending.order...)
			prices := pending.prices
			priceLookup := pending.priceLookup
			err := pending.err
			r.stickyMu.Unlock()
			if err != nil {
				return nil, nil, "", false, err
			}
			return order, prices, priceLookup, false, nil
		}
		pending := &stickyInitialization{done: make(chan struct{})}
		r.stickyPending[agent] = pending
		r.stickyMu.Unlock()

		order, prices, priceLookup, err := r.computeInitialOrder(ctx, agentConfig, configured)

		r.stickyMu.Lock()
		if err == nil {
			r.sticky[agent] = append([]ResolvedProfile(nil), order...)
		}
		pending.order = append([]ResolvedProfile(nil), order...)
		pending.prices = prices
		pending.priceLookup = priceLookup
		pending.err = err
		delete(r.stickyPending, agent)
		close(pending.done)
		r.stickyMu.Unlock()
		if err != nil {
			return nil, nil, "", false, err
		}
		return append([]ResolvedProfile(nil), order...), prices, priceLookup, true, nil
	}
}

// computeInitialOrder resolves the per-process sticky order for a role. For a
// `price` role it reads the current provider catalogs once for the eligible
// choices, orders them cheapest first, and keeps ineligible choices behind them
// in configured order so they can recover later. A price it cannot read is an
// error (fail closed), never a silent fallback to configured order.
func (r *Router) computeInitialOrder(ctx context.Context, agentConfig AgentConfig, configured []ResolvedProfile) ([]ResolvedProfile, map[string]Price, string, error) {
	ordered := append([]ResolvedProfile(nil), configured...)
	switch agentConfig.Selection {
	case "random":
		r.rng.shuffle(len(ordered), func(i, j int) { ordered[i], ordered[j] = ordered[j], ordered[i] })
		return ordered, nil, "", nil
	case "price":
		eligible := make([]ResolvedProfile, 0, len(configured))
		for _, profile := range configured {
			if _, present := r.credential(profile); !present {
				continue
			}
			if state := r.cooldown(profile); state.active {
				continue
			}
			eligible = append(eligible, profile)
		}
		if len(eligible) < 2 {
			return ordered, nil, SelectionPriceLookupSkipped, nil
		}
		rows, prices, err := r.priceEligible(ctx, eligible)
		if err != nil {
			return nil, nil, "", err
		}
		ordered = make([]ResolvedProfile, 0, len(configured))
		placed := make(map[string]bool, len(rows))
		for _, row := range rows {
			ordered = append(ordered, row.profile)
			placed[row.profile.Label()] = true
		}
		for _, profile := range configured {
			if !placed[profile.Label()] {
				ordered = append(ordered, profile)
			}
		}
		return ordered, prices, SelectionPriceLookupPerformed, nil
	default:
		return ordered, nil, "", nil
	}
}

// credential resolves one profile's key (environment first, then the opt-in
// service broker).
func (r *Router) credential(profile ResolvedProfile) (string, bool) {
	return r.credentials.resolve(profile)
}

// CredentialAvailable reports whether one profile's key can be resolved right
// now (environment first, then the opt-in service broker). It performs the
// service query at most once per provider per process.
func (r *Router) CredentialAvailable(profile ResolvedProfile) bool {
	_, present := r.credential(profile)
	return present
}

// callerCooldown reports whether the caller's own cooldown source lists this
// profile. A Router without a lookup never reports a caller cooldown.
func (r *Router) callerCooldown(profile ResolvedProfile) (string, bool) {
	if r.cooldownLookup == nil {
		return "", false
	}
	return r.cooldownLookup(profile)
}

// ResolveChoice returns one eligible choice for an agent. It is the ONE
// CREATION-TIME selection authority: a session, a spawn or a coordinator
// resolves once and then keeps that provider/profile for the whole run, which
// is what preserves the provider-side prompt cache intra-operation.
//
// Selection follows the role's configured mode. `preferred` returns the FIRST
// eligible choice in configured order and never draws from the random source,
// so it is deterministic; `random` shuffles the eligible choices ONCE per call.
// Eligibility is filtered — never shuffled — in this order: the caller's
// CooldownLookup, then credential presence, then the router's in-memory
// cooldown. Every filtered profile appears in `skipped`, which stays in
// CONFIGURED order even when a later choice succeeds.
//
// It makes no external provider or paid-inference call. When the environment
// key is absent and the credential broker is enabled, it may query the local
// loopback OpenCode service credential store; with the broker disabled (every
// test) resolution is environment-only.
func (r *Router) ResolveChoice(agent string) (ResolvedProfile, []SkippedChoice, error) {
	return r.ResolveChoiceContext(context.Background(), agent)
}

// ResolveChoiceContext is ResolveChoice with a caller's deadline. Only the
// `price` mode reaches the network — the provider catalogs — so the deadline
// belongs to the caller that asked for a price-aware choice.
func (r *Router) ResolveChoiceContext(ctx context.Context, agent string) (ResolvedProfile, []SkippedChoice, error) {
	agentConfig, ok := r.cfg.Agents[agent]
	if !ok {
		return ResolvedProfile{}, nil, refuse("agent %q is not configured (configured: %s)", agent, strings.Join(r.cfg.Roles(), ", "))
	}
	profiles, err := r.cfg.Eligible(agent)
	if err != nil {
		return ResolvedProfile{}, nil, err
	}
	eligible := make([]ResolvedProfile, 0, len(profiles))
	skipped := []SkippedChoice{}
	for _, profile := range profiles {
		if reason, cooling := r.callerCooldown(profile); cooling {
			skipped = append(skipped, SkippedChoice{Provider: profile.Provider, Profile: profile.Profile, Reason: reason})
			continue
		}
		if _, present := r.credential(profile); !present {
			skipped = append(skipped, SkippedChoice{Provider: profile.Provider, Profile: profile.Profile, Reason: "credential " + profile.APIKeyEnv + " is not present"})
			continue
		}
		if state := r.cooldown(profile); state.active {
			skipped = append(skipped, SkippedChoice{Provider: profile.Provider, Profile: profile.Profile, Reason: "cooling down until " + state.until.UTC().Format(time.RFC3339)})
			continue
		}
		eligible = append(eligible, profile)
	}
	if len(eligible) == 0 {
		// SCOPE DECISION: creation-time selection
		// deliberately does NOT probe. It picks one provider for a whole run and
		// has no attempt site of its own, so a probe here could not be recorded
		// as spent and would repeat on every call; the single bounded probe
		// lives on the attempt path (orderWithProbe -> Execute/ExecuteStream),
		// which is where availability is actually decided. A role whose whole
		// choice set is cooling therefore refuses HERE rather than at first use.
		return ResolvedProfile{}, skipped, refuse("no available choice for role %q; skipped: %s", agent, describeSkipped(skipped))
	}
	// `price` orders the ELIGIBLE set by the providers' CURRENT prices, so the
	// cheapest choice is first; it never draws from the random source, and a
	// price it cannot read is an error rather than a silent fallback.
	var prices map[string]Price
	priceLookup := ""
	if agentConfig.Selection == "price" {
		if len(eligible) < 2 {
			priceLookup = SelectionPriceLookupSkipped
		} else {
			rows, priceMap, priceErr := r.priceEligible(ctx, eligible)
			if priceErr != nil {
				return ResolvedProfile{}, skipped, priceErr
			}
			eligible = pricedProfiles(rows)
			prices = priceMap
			priceLookup = SelectionPriceLookupPerformed
		}
	}
	// Filter first, then draw: the shuffle must see the ELIGIBLE set, and it
	// must not run at all for `preferred`, which stays byte-identical to the
	// deterministic configured-order resolver it replaces.
	if agentConfig.Selection == "random" {
		r.rng.shuffle(len(eligible), func(i, j int) { eligible[i], eligible[j] = eligible[j], eligible[i] })
	}
	selected := eligible[0]
	if r.observe != nil {
		audit := buildSelectionAudit(agent, selectionSourceResolveChoice, agentConfig, profiles, eligible, skipped, prices, priceLookup, RequestIDFromContext(ctx))
		r.observe("selection", audit)
	}
	return selected, skipped, nil
}

// dropSkipped removes one profile's skip entry. A lifted block is ATTEMPTED, so
// recording it as skipped as well would make the artifact contradict itself.
func dropSkipped(skipped []SkippedChoice, lifted ResolvedProfile) []SkippedChoice {
	kept := skipped[:0]
	for _, entry := range skipped {
		if entry.Provider == lifted.Provider && entry.Profile == lifted.Profile {
			continue
		}
		kept = append(kept, entry)
	}
	return kept
}

func describeSkipped(skipped []SkippedChoice) string {
	parts := make([]string, 0, len(skipped))
	for _, entry := range skipped {
		parts = append(parts, entry.Provider+"/"+entry.Profile+" ("+entry.Reason+")")
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, "; ")
}

func cooldownKey(provider, model string) string { return provider + "|" + model }

// cooldownState is one profile's active block, with the facts the selection
// rules need: its age, its cause, whether it has already been probed, and the
// EXACT key that holds it (so a decision can name one scope, never both).
type cooldownState struct {
	until    time.Time
	since    time.Time
	cause    string
	lifted   bool
	liftedAt time.Time
	key      string
	active   bool
}

func (r *Router) cooldown(profile ResolvedProfile) cooldownState {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	var best cooldownState
	for _, key := range []string{cooldownKey(profile.Provider, profile.ModelID), cooldownKey(profile.Provider, "")} {
		entry, present := r.cooldowns[key]
		if !present {
			continue
		}
		if !entry.until.After(now) {
			delete(r.cooldowns, key)
			continue
		}
		state := cooldownState{until: entry.until, since: entry.since, cause: entry.cause, lifted: entry.lifted, liftedAt: entry.liftedAt, key: key, active: true}
		// An EXEMPT block on EITHER scope wins. The provider said "not now"
		// (rate limit) or "not you" (auth) at provider scope; a narrower
		// transient block on the same provider must not let the role talk past
		// that, which is exactly what a first-match-on-model-scope lookup would
		// do. Between two non-exempt blocks the model-scoped one stays first, so
		// the more specific block is the one reported and probed.
		if !best.active || (cooldownProbeExempt(state.cause) && !cooldownProbeExempt(best.cause)) {
			best = state
		}
	}
	return best
}

// cooldownProbeExempt reports the causes the lift REFUSES to probe. A rate
// limit is the provider telling us when to come back, and an auth failure is a
// refusal to serve this credential: probing either is not availability
// recovery, it is ignoring what the provider said (and, for a rate limit, a way
// to turn one 429 into a retry storm).
func cooldownProbeExempt(cause string) bool {
	switch cause {
	case FailureRateLimit, FailureAuth:
		return true
	}
	return false
}

// setCooldown records a bounded cooldown at provider or provider+model scope.
//
// A re-arm of a block that is still active KEEPS its original `since` and its
// `lifted` flag: re-arming says "still failing", not "newly failing", and a
// block that has already been probed must not become probeable again merely
// because the failure repeated.
func (r *Router) setCooldown(provider, model string, duration time.Duration, cause string) {
	if duration <= 0 {
		return
	}
	if duration > r.maxCooldown {
		duration = r.maxCooldown
	}
	r.mu.Lock()
	now := r.now()
	key := cooldownKey(provider, model)
	entry := cooldownEntry{until: now.Add(duration), since: now, cause: cause}
	if previous, present := r.cooldowns[key]; present && previous.until.After(now) {
		entry.since = previous.since
		// A provider-directed block outranks this failure's category: a
		// concurrent request failing with server/network/timeout must not turn an
		// active rate_limit or auth block into a probeable one.
		if cooldownProbeExempt(previous.cause) {
			entry.cause = previous.cause
			if previous.until.After(entry.until) {
				entry.until = previous.until
			}
		}
		// A probe spent inside its protection window stays spent, even though the
		// block itself is being renewed.
		if previous.lifted && now.Sub(previous.liftedAt) < r.maxCooldown {
			entry.lifted = true
			entry.liftedAt = previous.liftedAt
		}
	}
	r.cooldowns[key] = entry
	r.mu.Unlock()
	if r.observe != nil {
		r.observe("providers", map[string]any{"kind": "cooldown", "provider": provider, "model": model, "since": entry.since, "until": entry.until, "cause": entry.cause, "lifted": entry.lifted})
	}
}

// blockedChoice is one profile excluded SOLELY by the router's own in-memory
// cooldown, together with when that block began and when it would expire.
type blockedChoice struct {
	profile ResolvedProfile
	state   cooldownState
}

// probeCandidate picks the block a role may probe when EVERY choice is cooling
// down, and returns it WITHOUT mutating anything. Selection cannot know whether
// an attempt will happen (the caller may be cancelled, or the call may abandon
// after choosing), so it only names the candidate; the attempt site records the
// probe with markProbed.
//
// The choice is the block in force LONGEST (earliest `since`, never reset by a
// re-arm); ties keep the caller's order, so the outcome is deterministic. Only
// profiles blocked by the router's own cooldown are candidates: a caller/
// resolver on-disk block is that caller's decision, and a profile with no
// credential has nothing to try.
func (r *Router) probeCandidate(blocked []blockedChoice) (blockedChoice, bool) {
	best := -1
	for i := range blocked {
		if cooldownProbeExempt(blocked[i].state.cause) {
			continue
		}
		// Measured on the ROUTER's clock, never the wall clock: tests drive a
		// fake clock, and mixing the two makes the protection window appear
		// expired the moment the fake clock is behind real time.
		if blocked[i].state.lifted && r.now().Sub(blocked[i].state.liftedAt) < r.maxCooldown {
			continue
		}
		if best < 0 || blocked[i].state.since.Before(blocked[best].state.since) {
			best = i
		}
	}
	if best < 0 {
		return blockedChoice{}, false
	}
	return blocked[best], true
}

// markProbed records that one candidate's block was actually attempted, and
// logs the decision. Marking (rather than clearing) keeps the provider's own
// availability window intact while still bounding the probe to ONE attempt per
// block: the next selection sees lifted and refuses.
func (r *Router) markProbed(agent string, candidate blockedChoice) bool {
	r.mu.Lock()
	now := r.now()
	claimed := false
	// Re-validate under the lock (review round 3, finding 2): between selection
	// and this claim another call may have armed a rate_limit/auth block on
	// either scope, and a snapshot taken at selection must not license probing
	// past it.
	if r.probeStillAllowedLocked(candidate.profile, now) {
		if entry, present := r.cooldowns[candidate.state.key]; present && entry.until.After(now) && !entry.lifted {
			entry.lifted = true
			entry.liftedAt = now
			r.cooldowns[candidate.state.key] = entry
			claimed = true
		}
	}
	r.mu.Unlock()
	if !claimed {
		// Another concurrent call took the probe first (or the block expired):
		// the caller must NOT attempt, or the once-per-block bound is not a bound.
		return false
	}
	if r.logf != nil {
		r.logf(RoutingEvent{
			Correlation: unattributedReviewCorrelation(),
			Agent:       agent, Provider: candidate.profile.Provider, Profile: candidate.profile.Profile,
			Route: candidate.profile.Label(), ModelID: candidate.profile.ModelID, Effort: candidate.profile.Effort(),
			Outcome: "cooldown_probed",
			Failure: "every configured choice was cooling down; probed the oldest non-exempt block once (cause " +
				candidate.state.cause + ", since " + candidate.state.since.UTC().Format(time.RFC3339) +
				", until " + candidate.state.until.UTC().Format(time.RFC3339) + ")",
		})
	}
	return true
}

// probeStillAllowedLocked reports whether probing this profile is still allowed:
// no active EXEMPT block on either scope, and the block this candidate names is
// active and unprobed. Callers hold r.mu.
func (r *Router) probeStillAllowedLocked(profile ResolvedProfile, now time.Time) bool {
	for _, key := range []string{cooldownKey(profile.Provider, profile.ModelID), cooldownKey(profile.Provider, "")} {
		entry, present := r.cooldowns[key]
		if present && entry.until.After(now) && cooldownProbeExempt(entry.cause) {
			return false
		}
	}
	return true
}

// releaseProbe gives a claimed probe back when no request was sent after all
// (review round 3, finding 7): the narrow window between the claim and attempt()
// observing an already-cancelled context must not cost the one probe.
func (r *Router) releaseProbe(key string) {
	if key == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if entry, present := r.cooldowns[key]; present {
		entry.lifted = false
		r.cooldowns[key] = entry
	}
}

// clearProbed retires the blocks a SUCCESSFUL probe disproved. A completed
// request is proof the provider is serving again, so both scopes for that
// provider are removed: retiring only the probed key would leave a co-active
// block on the other scope still refusing the role (review round 3, finding 1).
func (r *Router) clearProbed(profile ResolvedProfile) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	for _, key := range []string{cooldownKey(profile.Provider, profile.ModelID), cooldownKey(profile.Provider, "")} {
		entry, present := r.cooldowns[key]
		if !present {
			continue
		}
		if entry.until.After(now) && cooldownProbeExempt(entry.cause) {
			// An exempt block is the provider's own instruction, not our guess:
			// one success does not overrule "come back in 30s".
			continue
		}
		delete(r.cooldowns, key)
	}
}

// CooldownUntil reports the current cooldown deadline for a provider (model ""
// means provider-wide), for diagnostics and tests.
func (r *Router) CooldownUntil(provider, model string) (time.Time, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, present := r.cooldowns[cooldownKey(provider, model)]
	if !present || !entry.until.After(r.now()) {
		return time.Time{}, false
	}
	return entry.until, true
}

// Execution is a completed non-streaming invocation.
type Execution struct {
	Status int
	Body   []byte
	Meta   ResultMeta
}

// Execute performs one non-streaming invocation with always-on fallback.
func (r *Router) Execute(ctx context.Context, agent string, body map[string]json.RawMessage) (*Execution, error) {
	return r.execute(ctx, agent, body, nil)
}

// execute keeps the model call active through optional client delivery. Direct
// library calls settle when their response is ready; HTTP calls also wait for
// their write/flush outcome. A delivery error never retries provider work.
func (r *Router) execute(ctx context.Context, agent string, body map[string]json.RawMessage, deliver func(*Execution) error) (result *Execution, resultErr error) {
	var lifecycleErr error
	ctx, lifecycleErr = r.lifecycle.begin(ctx)
	if lifecycleErr != nil {
		return nil, lifecycleErr
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			_ = finishLifecycleCall(ctx, errors.New("model invocation panicked"))
			panic(recovered)
		}
		if e := finishLifecycleCall(ctx, resultErr); e != nil {
			result = nil
			resultErr = errors.Join(resultErr, e)
		}
	}()
	profiles, skipped, probe, err := r.orderWithProbeContext(ctx, agent)
	if err != nil {
		return nil, err
	}
	// A pinned call may only run on the route it names: filter the candidates, drop
	// a probe that the pin excludes, and REFUSE when nothing matches rather than
	// falling back to another provider.
	if pin, pinned := RoutePinFromContext(ctx); pinned {
		filtered, pinErr := applyRoutePin(pin, profiles, skipped)
		if pinErr != nil {
			return nil, pinErr
		}
		profiles = filtered
		if probe != nil && !pin.matches(probe.profile) {
			probe = nil
		}
	}
	exhausted := &ExhaustedError{Agent: agent, Skipped: skipped}
	callStarted := r.now()
	probedKey := ""
	for index, profile := range profiles {
		if probe != nil && probe.profile.Provider == profile.Provider && probe.profile.ModelID == profile.ModelID {
			candidate := *probe
			probe = nil
			// Claim the probe only if a request can actually be made: an already
			// cancelled caller must not spend it (cancellation is exempt from
			// arming a block, so it must be exempt from spending one too), and a
			// concurrent call may have claimed it first.
			// A probe that was named but not sent must stay visible in the skip
			// record: silently dropping it made a single-choice role report
			// "no choices configured" (review round 3, finding 3).
			if ctx.Err() != nil {
				exhausted.Skipped = append(exhausted.Skipped, SkippedChoice{Provider: profile.Provider, Profile: profile.Profile, Reason: "probe deferred: caller already cancelled"})
				continue
			}
			if !r.markProbed(agent, candidate) {
				exhausted.Skipped = append(exhausted.Skipped, SkippedChoice{Provider: profile.Provider, Profile: profile.Profile, Reason: "probe already claimed or no longer allowed"})
				continue
			}
			probedKey = candidate.state.key
		}
		if probedKey != "" && ctx.Err() != nil {
			// Cancelled between the claim and the request: no bytes were sent, so
			// give the probe back rather than spending it (finding 7).
			r.releaseProbe(probedKey)
			probedKey = ""
		}
		if index > 0 {
			// A cross-provider attempt must not carry the previous provider's
			// opaque reasoning signatures.
			body = StripProviderSignatures(body)
		}
		if err := beginLifecycleAttempt(ctx, profile); err != nil {
			return nil, err
		}
		started := r.now()
		attemptCtx, cancelAttempt := optionalAttemptContext(ctx, r.timeouts.TotalCallDeadline)
		attempted := r.attempt(attemptCtx, profile, body)
		response, attemptErr, prompt := attempted.Response, attempted.Error, attempted.Prompt
		// The request has been issued: the probe is SPENT. Clearing the key here
		// stops a later fallback iteration from releasing a claim whose request
		// already reached the provider (round-4 finding 3).
		spentProbe := probedKey
		probedKey = ""
		duration := r.now().Sub(started)
		// The context states are captured BEFORE cancelAttempt(): cancelling a
		// context ourselves turns "deadline exceeded" into "canceled", and the
		// record must say which of the two actually happened.
		facts := attemptFacts{
			Agent: agent, Profile: profile, Attempt: index + 1,
			Started: started, Duration: duration,
			Parent: ctx, ParentState: ContextStateOf(ctx), AttemptState: ContextStateOf(attemptCtx),
			Skipped: skipped, Prompt: prompt,
			Outbound: attempted.Outbound, OutboundIssued: attempted.Issued,
		}
		if attemptErr != nil {
			// The provider's status is recorded BEFORE the deadline branch: a
			// status that arrived and our own total-call deadline that expired
			// in the same instant are two separate facts, and the deadline
			// record must not report status 0 as if the provider never answered
			// at all.
			facts.markStatusFailure(attemptErr)
			timedOut := ctx.Err() == nil && errors.Is(attemptCtx.Err(), context.DeadlineExceeded)
			cancelAttempt()
			if timedOut {
				return nil, r.deadlineFailure(exhausted, facts, attemptErr.Message, attemptErr.cause)
			}
			exhausted.Attempted = append(exhausted.Attempted, *attemptErr)
			facts.FailureCause, facts.Failure, facts.Origin = attemptErr.cause, attemptErr.Category, attemptErr.failureKind()
			if attemptErr.Category == FailureMalformed || attemptErr.Category == FailureRefusal {
				// These categories are a deliberate TERMINAL abort: another provider
				// would be sent the same bad request. Logging "fallback" here recorded
				// a fallback that never happened and inflated every recovery count
				// derived from this log.
				facts.Outcome = "terminal"
				r.recordAttempt(facts)
				return nil, attemptErr
			}
			if attemptErr.Category == FailurePromptOverContextBudget {
				// the guard refused BEFORE issuing any
				// request, and the bound it enforced belongs to THIS profile's
				// declared window. Windows are declared per profile, so a later
				// choice with a larger window can admit the same prompt: record the
				// refusal and continue instead of ending the call here. The call is
				// reported as prompt-over-budget only when every attempt refused,
				// which the tail computes from the recorded categories.
				//
				// The probe is given back (review L4): a local refusal sent nothing,
				// so it must not spend the once-per-block probe.
				r.releaseProbe(spentProbe)
				facts.Outcome = "fallback"
				if index+1 >= len(profiles) {
					// Nothing is left to try, so this attempt ends the call.
					facts.Outcome = "terminal"
				}
				r.recordAttempt(facts)
				continue
			}
			facts.Outcome = "fallback"
			// The availability decision is made by applyCooldown below; the
			// recorder writes cancellation_causation only when that decision
			// actually happened.
			facts.CooldownDecided = true
			r.recordAttempt(facts)
			r.applyCooldown(profile, *attemptErr, facts)
			continue
		}
		payload, readErr := readBodyWithIdle(response.Body, r.timeouts.ResponseBody, r.timeouts.IdleChunk)
		response.Body.Close()
		// The attempt ends when its BODY has been read, not when its headers
		// arrived. This is the non-streaming half of the same rule the streaming
		// path applies through stream completion: stopping the clock at the
		// response header understated every attempt by the length of the payload
		// it actually transferred. Meta.Duration below keeps
		// reporting the header time, which is what it always meant here.
		facts.Duration = r.now().Sub(started)
		// The parent's state AT TERMINATION is the fact the cooldown exemption
		// reads, so it is captured before our own cancel below: a parent that
		// was still active when the request was built may have been cancelled
		// during the body read. This mirrors the streaming path.
		// The ATTEMPT context is re-sampled for the same reason: our own total
		// call budget can expire during the body read too, and a state captured
		// when the headers arrived would miss a later expiry and let the
		// cancellation claim a termination our deadline also caused.
		facts.ParentState = ContextStateOf(ctx)
		facts.AttemptState = ContextStateOf(attemptCtx)
		timedOut := ctx.Err() == nil && errors.Is(attemptCtx.Err(), context.DeadlineExceeded)
		cancelAttempt()
		if timedOut {
			detail := ""
			if readErr != nil {
				detail = readErr.Error()
			}
			// The response headers DID arrive before the body read timed out, so the
			// attempt record must carry the upstream status; recording before this
			// call reported status 0 / headers=false for a provider that answered
			// (review 5885056783). Both the fallback and the terminal deadline path
			// below inherit it.
			facts.markResponse(response)
			// in the non-streaming path NOTHING reaches the caller
			// until the whole body is returned, so a deadline here is always
			// pre-content and equally eligible for the bounded fallback.
			if index+1 < len(profiles) {
				attempt := AttemptError{
					Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID,
					Category: FailureTimeout,
					Message:  "total call deadline exceeded before the response body completed",
					origin:   originDeadlinePreContent,
					cause:    readErr,
				}
				exhausted.Attempted = append(exhausted.Attempted, attempt)
				facts.Failure, facts.Outcome = FailureTimeout, "fallback"
				facts.FailureCause, facts.Origin = readErr, originDeadlinePreContent
				facts.CooldownDecided = true
				r.recordAttempt(facts)
				r.applyCooldown(profile, attempt, facts)
				continue
			}
			return nil, r.deadlineFailure(exhausted, facts, detail, readErr)
		}
		if readErr != nil {
			category, origin := FailureNetwork, StreamFailureRead
			if errors.Is(readErr, errBodyIdle) {
				category, origin = FailureTimeout, "response_body_idle_timeout"
			}
			attempt := AttemptError{Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID, Category: category, Message: readErr.Error(), origin: origin, cause: readErr}
			// The body read failed AFTER the headers arrived, and a record must
			// be able to say so.
			attempt.markResponse(response.StatusCode)
			exhausted.Attempted = append(exhausted.Attempted, attempt)
			facts.markResponse(response)
			facts.Failure, facts.FailureCause, facts.Outcome = category, readErr, "fallback"
			facts.Origin = origin
			facts.CooldownDecided = true
			r.recordAttempt(facts)
			r.applyCooldown(profile, attempt, facts)
			continue
		}
		facts.markResponse(response)
		facts.Outcome = "success"
		// The probe SUCCEEDED: the provider is serving again, so retire the
		// block instead of leaving it to refuse this role for the rest of its
		// window (a probe that cannot restore availability is not a probe).
		if spentProbe != "" {
			r.clearProbed(profile)
		}
		r.recordAttempt(facts)
		execution := &Execution{Status: response.StatusCode, Body: payload, Meta: ResultMeta{
			Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID,
			Attempts: index + 1, Duration: duration, Fallback: index > 0,
		}}
		if deliver != nil {
			if err := lifecycleReadyForDelivery(ctx); err != nil {
				return nil, err
			}
			return execution, deliver(execution)
		}
		return execution, nil
	}
	// Non-retryable only when EVERY attempt delivered nothing. If any attempt
	// failed transiently (network, timeout, rate limit), the caller must stay
	// free to retry — a mixed outcome was previously reported as a permanent 422.
	// Permanent only when every attempt delivered nothing AND nothing was
	// skipped. A skipped provider (cooldown, unavailable) never ran, so it may
	// still have answered: refusing permanently there tells the caller not to
	// retry a call that was never fully attempted.
	exhausted.EmptyCompletion = len(exhausted.Attempted) > 0 && len(exhausted.Skipped) == 0
	for _, attempted := range exhausted.Attempted {
		if attempted.Category != FailureEmptyCompletion {
			exhausted.EmptyCompletion = false
			break
		}
	}
	// the prompt-over-budget flag is a property of the
	// WHOLE call, not of the first refusal. It is set only when every attempt
	// refused and nothing was skipped, which is the only state in which the
	// refusal is the entire explanation of the failure.
	exhausted.PromptOverBudget = promptBudgetExplainsExhaustion(exhausted)

	if len(exhausted.Attempted) == 0 && len(exhausted.Skipped) == 0 {
		exhausted.Skipped = append(exhausted.Skipped, SkippedChoice{Reason: "no choices configured"})
	}
	// A call that never reached a provider still produces a record: the skip
	// reasons are the ONLY evidence for a zero-attempt failure, and an artifact
	// with no row at all is exactly the case the original investigation could not
	// reconstruct.
	if len(exhausted.Attempted) == 0 {
		r.recordUnattempted(ctx, agent, exhausted.Skipped, callStarted)
	}
	return nil, exhausted
}

// StreamResult is a completed streaming invocation.
type StreamResult struct {
	Meta     ResultMeta
	Written  int
	Upstream *http.Response
	// Stats is what the winning stream actually delivered — the facts the call
	// record needs and the routing line already carries.
	Stats StreamStats
	// Commit separates the two commitments this call made: the
	// HTTP response was committed to the caller (possibly by the FIRST heartbeat,
	// before any provider content existed), and provider content was committed.
	// They are carried separately so nobody can read one as the other.
	Commit TransportCommit
}

// IDEMPOTENT-STREAM-BOUNDARY
// ExecuteStream writes the SSE body to w. A failure BEFORE the first content or
// tool_calls delta triggers fallback; a failure AFTER it returns
// *PartialStreamError and never switches provider or replays a delta.
//
// Response-headers-committed is NOT provider-content-committed:
// while the gateway holds back pre-content framing it emits SSE comment frames
// to the caller, which commits the HTTP response. That commitment does not move
// the fallback boundary above (which is content-only), does not count as output
// for the no-replay rule, and does not stop a later provider from serving the
// call. What it DOES change is how an eventual failure must be expressed: once
// the caller holds response bytes, a status line can no longer be corrected, so
// an exhausted call terminates with the in-stream error frame OpenCode's parser
// classifies as a deterministic, non-retryable failure.
func (r *Router) ExecuteStream(ctx context.Context, agent string, body map[string]json.RawMessage, setHeaders func(http.Header), w io.Writer, flush func()) (result *StreamResult, resultErr error) {
	var lifecycleErr error
	ctx, lifecycleErr = r.lifecycle.begin(ctx)
	if lifecycleErr != nil {
		return nil, lifecycleErr
	}
	lifecycleContext := ctx
	defer func() {
		if e := finishLifecycleCall(lifecycleContext, resultErr); e != nil {
			result = nil
			resultErr = errors.Join(resultErr, e)
		}
	}()
	profiles, skipped, probe, err := r.orderWithProbeContext(ctx, agent)
	if err != nil {
		return nil, err
	}
	// A pinned call may only run on the route it names: filter the candidates, drop
	// a probe that the pin excludes, and REFUSE when nothing matches rather than
	// falling back to another provider.
	if pin, pinned := RoutePinFromContext(ctx); pinned {
		filtered, pinErr := applyRoutePin(pin, profiles, skipped)
		if pinErr != nil {
			return nil, pinErr
		}
		profiles = filtered
		if probe != nil && !pin.matches(probe.profile) {
			probe = nil
		}
	}
	// The egress is created ONCE per call, not per attempt: heartbeats must
	// continue across a pre-content fallback, so the emission window spans the
	// whole call and only content (or the end of the call) closes it.
	parentCtx := ctx
	ctx, cancelDelivery := context.WithCancelCause(ctx)
	defer cancelDelivery(nil)
	egress := newStreamEgress(w, flush)
	egress.onWriteError = cancelDelivery
	defer egress.Close()
	var stopHeartbeats func()
	stopHeartbeatEmission := func() {
		if stopHeartbeats != nil {
			stopHeartbeats()
			stopHeartbeats = nil
		}
	}
	defer func() {
		stopHeartbeatEmission()
		// A failed write or flush can occur in either the heartbeat worker or the
		// synchronous writer. Carry it to the HTTP handler after the worker
		// is joined, even when a failed terminal-frame write was best-effort.
		if deliveryErr := egress.WriteError(); deliveryErr != nil {
			result = nil
			resultErr = errors.Join(resultErr, errStreamDelivery, deliveryErr)
		}
	}()
	exhausted := &ExhaustedError{Agent: agent, Skipped: skipped}
	callStarted := r.now()
	probedKey := ""
	for index, profile := range profiles {
		if probe != nil && probe.profile.Provider == profile.Provider && probe.profile.ModelID == profile.ModelID {
			candidate := *probe
			probe = nil
			// A probe that was named but not sent must stay visible in the skip
			// record: silently dropping it made a single-choice role report
			// "no choices configured" (review round 3, finding 3).
			if ctx.Err() != nil {
				exhausted.Skipped = append(exhausted.Skipped, SkippedChoice{Provider: profile.Provider, Profile: profile.Profile, Reason: "probe deferred: caller already cancelled"})
				continue
			}
			if !r.markProbed(agent, candidate) {
				exhausted.Skipped = append(exhausted.Skipped, SkippedChoice{Provider: profile.Provider, Profile: profile.Profile, Reason: "probe already claimed or no longer allowed"})
				continue
			}
			probedKey = candidate.state.key
		}
		if index > 0 {
			body = StripProviderSignatures(body)
		}
		// Statistics are the measurement of ONE attempt. Clearing the carried
		// value at the start of every attempt stops a LATER attempt that fails
		// before a stream exists from inheriting an EARLIER attempt's
		// measurements in the final failure record.
		exhausted.LastAttemptStats = nil
		if err := beginLifecycleAttempt(ctx, profile); err != nil {
			return nil, err
		}
		started := r.now()
		attemptCtx, cancelAttempt := optionalAttemptContext(ctx, r.timeouts.TotalCallDeadline)
		attempted := r.attempt(attemptCtx, profile, body)
		response, attemptErr, prompt := attempted.Response, attempted.Error, attempted.Prompt
		// The request has been issued: the probe is SPENT. Clearing the key here
		// stops a later fallback iteration from releasing a claim whose request
		// already reached the provider (round-4 finding 3).
		spentProbe := probedKey
		probedKey = ""
		// ttfb is the provider's response-header time. The call record reports it
		// as time-to-first-byte, so it keeps that meaning: the ATTEMPT now ends
		// later, when its stream does.
		ttfb := r.now().Sub(started)
		// Context states are captured BEFORE any cancel of our own, so a record
		// can distinguish the caller leaving from our budget expiring from the
		// provider failing.
		facts := attemptFacts{
			Agent: agent, Profile: profile, Attempt: index + 1,
			Started: started, Duration: ttfb,
			Parent: ctx, ParentState: ContextStateOf(ctx), AttemptState: ContextStateOf(attemptCtx),
			Skipped: skipped, Prompt: prompt,
			Outbound: attempted.Outbound, OutboundIssued: attempted.Issued,
		}
		if attemptErr != nil {
			// The provider's status is recorded BEFORE the deadline branch: a
			// status that arrived and our own total-call deadline that expired
			// in the same instant are two separate facts, and the deadline
			// record must not report status 0 as if the provider never answered
			// at all.
			facts.markStatusFailure(attemptErr)
			timedOut := ctx.Err() == nil && errors.Is(attemptCtx.Err(), context.DeadlineExceeded)
			cancelAttempt()
			if deliveryErr := egress.WriteError(); deliveryErr != nil {
				// A dead downstream is terminal even before content. Do not spend a
				// fallback attempt or cool a healthy provider because delivery failed.
				facts.Failure, facts.Outcome = FailureNetwork, "terminal"
				facts.FailureCause, facts.Origin = deliveryErr, "downstream_write"
				facts.ParentState = ContextStateOf(parentCtx)
				r.recordAttempt(facts)
				return nil, deliveryErr
			}
			if timedOut {
				// on a FALLBACK attempt the response may
				// already have been committed by an earlier provider's transport
				// heartbeats, so this terminal return can no longer be carried by a
				// status line. It takes the same commitment snapshot and in-band
				// terminal frame the post-stream deadline path uses.
				deadlineExhausted := r.deadlineFailure(exhausted, facts, attemptErr.Message, attemptErr.cause)
				deadlineExhausted.Commit = egress.CommitState()
				r.signalPostCommitFailure(ctx, egress, stopHeartbeatEmission, deadlineExhausted)
				return nil, deadlineExhausted
			}
			exhausted.Attempted = append(exhausted.Attempted, *attemptErr)
			facts.FailureCause, facts.Failure, facts.Origin = attemptErr.cause, attemptErr.Category, attemptErr.failureKind()
			if attemptErr.Category == FailureMalformed || attemptErr.Category == FailureRefusal {
				// These categories are a deliberate TERMINAL abort: another provider
				// would be sent the same bad request. Logging "fallback" here recorded
				// a fallback that never happened and inflated every recovery count
				// derived from this log.
				//
				// A bare *AttemptError carries no commitment facts, so a terminal
				// abort after heartbeats had committed the response used to end the
				// body with no terminal frame at all while the record read
				// partial_stream.
				facts.Outcome = "terminal"
				r.recordAttempt(facts)
				return nil, r.postCommitTerminal(ctx, egress, stopHeartbeatEmission, attemptErr)
			}
			if attemptErr.Category == FailurePromptOverContextBudget {
				// the guard refused BEFORE issuing any
				// request, and the bound it enforced belongs to THIS profile's
				// declared window. Windows are declared per profile, so a later
				// choice with a larger window can admit the same prompt: record the
				// refusal and continue instead of ending the call here. The call is
				// reported as prompt-over-budget only when every attempt refused,
				// which the tail computes from the recorded categories.
				//
				// The probe is given back (review L4): a local refusal sent nothing,
				// so it must not spend the once-per-block probe.
				r.releaseProbe(spentProbe)
				facts.Outcome = "fallback"
				if index+1 >= len(profiles) {
					// Nothing is left to try, so this attempt ends the call.
					facts.Outcome = "terminal"
				}
				r.recordAttempt(facts)
				continue
			}
			facts.Outcome = "fallback"
			// The availability decision is made by applyCooldown below; the
			// recorder writes cancellation_causation only when that decision
			// actually happened.
			facts.CooldownDecided = true
			r.recordAttempt(facts)
			r.applyCooldown(profile, *attemptErr, facts)
			continue
		}
		if setHeaders != nil {
			setHeaders(response.Header)
		}
		// The provider's response headers are the instant its pre-content window
		// started, so this is the left edge of BufferingDuration.
		attemptHeadersAt := r.now()
		// A provider has ACCEPTED (2xx). From here on the caller may be held open
		// by transport heartbeats, which commit the HTTP response but never
		// content. The ticker starts at most once per call and keeps
		// running across a pre-content fallback, so the caller sees one continuous
		// stream rather than one per provider.
		if stopHeartbeats == nil {
			stopHeartbeats = r.startTransportHeartbeats(ctx, egress)
		}
		streamStats := &StreamStats{}
		streamStats.progress, _ = ctx.Value(progressCallbackKey{}).(func([]byte))
		streamStats.Delta = r.deltaObserver
		if frames, _ := ctx.Value(progressFramesKey{}).(func(FrameIdentity, DeltaCounts)); frames != nil {
			// The request's own scopes (the instance's, and the caller's when the
			// header named one) observe every frame, in addition to whatever the
			// gateway installed for its own accounting.
			observer := r.deltaObserver
			streamStats.Delta = func(identity FrameIdentity, counts DeltaCounts) {
				frames(identity, counts)
				if observer != nil {
					observer(identity, counts)
				}
			}
		}
		attemptHeartbeats := egress.CommitState().Heartbeats
		// Egress owns flushing and its failure state. A second flush outside
		// that boundary could panic before the handler records the failure.
		written, streamErr := copyUpstreamStreamWithEgress(ctx, response.Body, egress, nil, r.timeouts, r, profile, streamStats, egress)
		response.Body.Close()
		// THIS attempt's heartbeat count is the delta the emission window produced
		// while it was the active attempt. Counting from the call-level total
		// would attribute a previous provider's heartbeats to this one.
		streamStats.TransportHeartbeats = egress.CommitState().Heartbeats - attemptHeartbeats
		// The two commitments are recorded per attempt, never collapsed: an
		// attempt that failed after a heartbeat committed the response reports
		// headers_committed=true, content_committed=false, and that pair is
		// exactly what makes the eventual in-stream failure explainable
		attemptCommit := egress.CommitState()
		streamStats.HeadersCommitted = attemptCommit.HeadersCommitted
		streamStats.ContentCommitted = written > 0
		if written > 0 && !attemptCommit.ContentCommittedAt.IsZero() {
			if buffered := attemptCommit.ContentCommittedAt.Sub(attemptHeadersAt); buffered > 0 {
				streamStats.BufferingDuration = buffered
			}
		}
		// The attempt ends when its STREAM ends, not when its headers arrived:
		// stopping the clock at the response header understated every streaming
		// attempt by the length of the stream it actually ran, and recorded the
		// wrong instant as ended_at. ttfb above is left
		// alone, because the call record reports it as time-to-first-byte.
		facts.Duration = r.now().Sub(started)
		timedOut := ctx.Err() == nil && errors.Is(attemptCtx.Err(), context.DeadlineExceeded)
		// The attempt context is still live here: capture its state before the
		// cancel below makes every expiry look like a cancellation.
		facts.AttemptState = ContextStateOf(attemptCtx)
		facts.ParentState = ContextStateOf(ctx)
		cancelAttempt()
		facts.markResponse(response)
		facts.Stats, facts.BytesWritten = streamStats, written
		// Every non-winning stream attempt leaves its measured statistics on the
		// exhaustion so a record built from the returned error reports
		// measurements, not defaults. LastAttemptStats is replaced
		// per attempt; CallStats accumulates alongside it, so a later pre-stream
		// failure cannot erase what an earlier stream actually delivered from the
		// per-call row.
		exhausted.LastAttemptStats = streamStats
		if streamStats != nil {
			if exhausted.CallStats == nil {
				exhausted.CallStats = &StreamStats{}
			}
			exhausted.CallStats.BytesReceived += streamStats.BytesReceived
			exhausted.CallStats.ContentDeltas += streamStats.ContentDeltas
			exhausted.CallStats.Heartbeats += streamStats.Heartbeats
		}
		if timedOut {
			detail := ""
			if streamErr != nil {
				detail = streamErr.Error()
			}
			// a deadline that expires BEFORE any content-bearing byte
			// reached the caller is recoverable under the EXISTING bounded fallback
			// policy. Headers and transport heartbeats are not content, so
			// the caller has been handed nothing a second attempt could duplicate,
			// and the loop is already bounded by the configured eligible profiles.
			// After content, the deadline stays terminal: replaying would duplicate
			// observable output.
			if written == 0 && index+1 < len(profiles) {
				attempt := AttemptError{
					Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID,
					Category: FailureTimeout,
					Message:  "total call deadline exceeded before content was committed",
					origin:   originDeadlinePreContent,
					cause:    streamErr,
				}
				exhausted.Attempted = append(exhausted.Attempted, attempt)
				// The failed attempt's pre-content hold-back is local to the reader
				// and is discarded with it; the call-level egress keeps only the
				// heartbeats that hold the caller open, which is exactly the state
				// The ticker is designed to survive across a pre-content fallback.
				facts.Failure, facts.Outcome = FailureTimeout, "fallback"
				facts.FailureCause, facts.Origin = streamErr, originDeadlinePreContent
				facts.CooldownDecided = true
				r.recordAttempt(facts)
				r.applyCooldown(profile, attempt, facts)
				continue
			}
			deadlineExhausted := r.deadlineFailure(exhausted, facts, detail, streamErr)
			// A total-call deadline that expires AFTER the response was committed
			// has the same representability problem as any other post-commit
			// failure, so it takes the same in-stream terminal outcome.
			deadlineExhausted.Commit = egress.CommitState()
			r.signalPostCommitFailure(ctx, egress, stopHeartbeatEmission, deadlineExhausted)
			return nil, deadlineExhausted
		}
		if streamErr != nil {
			attempt := AttemptError{Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID, Category: FailureNetwork, Message: streamErr.Error(), cause: streamErr}
			// The stream was ESTABLISHED (2xx headers arrived) and then failed, so
			// the failure row must state the upstream status rather than a zero
			// that reads as "the provider never answered".
			attempt.markResponse(response.StatusCode)
			facts.FailureCause, facts.Failure = streamErr, FailureNetwork
			// The CAUSE the reader recorded travels onto the attempt and onto the
			// facts the record is rendered from, so the availability decision and
			// the artifact read ONE fact.
			// It is empty for every kind other than no_content_from_provider.
			facts.NoContentCause = StreamNoContentCause(streamErr)
			attempt.NoContentCause = facts.NoContentCause
			if recorded := StreamDiagnostic(streamErr); recorded != nil {
				attempt.origin = recorded.Kind
				if recorded.Kind == StreamFailurePreContent || recorded.Kind == StreamFailureResponseLimit {
					// These byte limits are OUR boundaries, not the provider's.
					// Reporting it as "network" both erased the owner and cooled a
					// healthy provider down for behaving correctly, which is the
					// chain observed end to end. The
					// stream-read KIND stays on the record, so
					// the specific boundary survives alongside the category.
					attempt.Category = FailureResponseBufferOverflow
					facts.Failure = FailureResponseBufferOverflow
				}
				if recorded.Kind == StreamFailureNoContentFromProvider {
					// A healthy 200 stream delivered framing but no content within
					// the bound. Name the category while keeping
					// the reader's kind on the record, and keep the existing
					// pre-content fallback: nothing reached the caller, so another
					// profile may still answer.
					attempt.Category = FailureNoContentFromProvider
					facts.Failure = FailureNoContentFromProvider
				}
			} else {
				attempt.origin = attempt.Category
			}
			if written > 0 {
				attempt.Category = FailurePartial
				// This is the branch that reaches the CALLER as a truncated
				// stream, so it is the one that most needs the stream facts and
				// the join key — an anonymous partial row cannot be followed to
				// its call record or its payloads.
				facts.Failure, facts.Outcome = FailurePartial, "partial"
				r.recordAttempt(facts)
				// The commitment state travels WITH the error: the pre-content
				// heartbeats that held this caller open are measurements no later
				// reader can reconstruct.
				return nil, &PartialStreamError{Attempt: attempt, Written: written, Stats: *streamStats, Commit: attemptCommit}
			}
			if errors.Is(streamErr, ErrEmptyCompletion) {
				// Name the failure. Every stream error used to collapse into
				// FailureNetwork, which erased the distinction between a broken
				// transport and a healthy transport that delivered no answer.
				// The fallback is deliberately PRESERVED: measured over one
				// day, a cross-provider retry after a failed attempt succeeded
				// 29 times, so an empty completion at one provider is not proof
				// that the other will fail too. What must stop is the CALLER
				// replaying the whole turn — that is handled where the call is
				// finally refused (writeRoutingErrorTo), not here.
				attempt.Category = FailureEmptyCompletion
				attempt.origin = FailureEmptyCompletion
				facts.Failure = FailureEmptyCompletion
				if facts.Stats != nil && facts.Stats.FinishReason == "length" {
					starved := fmt.Sprintf("%s: finish_reason=length with %d content deltas — the completion budget was exhausted before any answer was produced",
						streamErr, facts.Stats.ContentDeltas)
					attempt.origin = FailureReasoningExhausted
					attempt.Message = starved
					facts.FailureCause = errors.New(starved)
				}
			}
			exhausted.Attempted = append(exhausted.Attempted, attempt)
			facts.Outcome = "fallback"
			facts.CooldownDecided = true
			r.recordAttempt(facts)
			r.applyCooldown(profile, attempt, facts)
			continue
		}
		facts.Outcome = "success"
		// The probe SUCCEEDED: the provider is serving again, so retire the
		// block instead of leaving it to refuse this role for the rest of its
		// window (a probe that cannot restore availability is not a probe).
		if spentProbe != "" {
			r.clearProbed(profile)
		}
		r.recordAttempt(facts)
		// Content is committed here by definition: a winning stream wrote at
		// least one content-bearing delta (a stream that never did is an
		// ErrEmptyCompletion failure, above).
		return &StreamResult{Meta: ResultMeta{
			Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID,
			Attempts: index + 1, Duration: ttfb, Fallback: index > 0,
		}, Written: written, Upstream: response, Stats: *streamStats, Commit: egress.CommitState()}, nil
	}
	// Non-retryable only when EVERY attempt delivered nothing. If any attempt
	// failed transiently (network, timeout, rate limit), the caller must stay
	// free to retry — a mixed outcome was previously reported as a permanent 422.
	// Permanent only when every attempt delivered nothing AND nothing was
	// skipped. A skipped provider (cooldown, unavailable) never ran, so it may
	// still have answered: refusing permanently there tells the caller not to
	// retry a call that was never fully attempted.
	exhausted.EmptyCompletion = len(exhausted.Attempted) > 0 && len(exhausted.Skipped) == 0
	for _, attempted := range exhausted.Attempted {
		if attempted.Category != FailureEmptyCompletion {
			exhausted.EmptyCompletion = false
			break
		}
	}
	// the prompt-over-budget flag is a property of the
	// WHOLE call, not of the first refusal. It is set only when every attempt
	// refused and nothing was skipped, which is the only state in which the
	// refusal is the entire explanation of the failure.
	exhausted.PromptOverBudget = promptBudgetExplainsExhaustion(exhausted)

	if len(exhausted.Attempted) == 0 && len(exhausted.Skipped) == 0 {
		exhausted.Skipped = append(exhausted.Skipped, SkippedChoice{Reason: "no choices configured"})
	}
	// A call that never reached a provider still produces a record: the skip
	// reasons are the ONLY evidence for a zero-attempt failure, and an artifact
	// with no row at all is exactly the case the original investigation could not
	// reconstruct.
	if len(exhausted.Attempted) == 0 {
		r.recordUnattempted(ctx, agent, exhausted.Skipped, callStarted)
	}
	// The caller may already hold response bytes — heartbeats commit the HTTP
	// response even though NO provider content was ever committed. In that state
	// a status line can no longer be corrected, so the failure is expressed in
	// the stream itself, using the shape the consumer's parser classifies as a
	// deterministic (non-retryable) failure. The alternative — closing
	// the connection — was measured to make the consumer replay the whole turn
	// ten times before giving up.
	exhausted.Commit = egress.CommitState()
	r.signalPostCommitFailure(ctx, egress, stopHeartbeatEmission, exhausted)
	return nil, exhausted
}

// signalPostCommitFailure terminates an already-committed stream.
//
// It is a no-op unless the response was committed AND no content was committed:
// before commitment an HTTP status still carries the failure, and after content
// the caller already holds output that must not be rewritten (no replay). A
// caller that has gone away is never written to.
func (r *Router) signalPostCommitFailure(ctx context.Context, egress *streamEgress, stop func(), err error) {
	stop()
	if ctx.Err() != nil {
		return
	}
	commit := egress.CommitState()
	if !commit.HeadersCommitted || commit.ContentCommitted {
		return
	}
	message := "all model providers failed"
	if err != nil && err.Error() != "" {
		message = err.Error()
	}
	_ = writeTerminalStreamError(egress, message)
}

// postCommitTerminal expresses a TERMINAL attempt failure as a carrier the HTTP
// layer can render truthfully once the status line is gone (review
// H1).
//
// Before any response byte this returns err unchanged: an HTTP status still
// carries the failure, and an in-band frame would be a second, contradictory
// signal. Once the response IS committed, the failure is written into the
// stream (the only remaining channel) and returned inside a
// *PostCommitTerminalError, whose commitment snapshot is what makes the call
// record agree with what the caller actually received. Without that snapshot a
// post-commit terminal attempt was recorded as `partial_stream` — implying the
// caller held a partial ANSWER — while the body simply stopped after the last
// heartbeat.
func (r *Router) postCommitTerminal(ctx context.Context, egress *streamEgress, stop func(), err error) error {
	commit := egress.CommitState()
	if !commit.HeadersCommitted {
		return err
	}
	var attemptErr *AttemptError
	if !errors.As(err, &attemptErr) {
		// Every other post-commit carrier already holds its own commitment
		// facts; writing the frame is all that is missing.
		r.signalPostCommitFailure(ctx, egress, stop, err)
		return err
	}
	terminal := &PostCommitTerminalError{Attempt: *attemptErr, Commit: commit}
	r.signalPostCommitFailure(ctx, egress, stop, terminal)
	return terminal
}

// attemptResult is one attempt's outcome together with the serialized request
// it built, so a FAILED attempt's outbound payload can be retained and joined to
// its record instead of being reconstructed from the row (follow-up
// from Dispatcher directive 3144).
//
// Outbound is set whenever buildChatRequest succeeded, including a request the
// context-budget guard refused. Issued says whether the bytes actually reached
// the transport; a built-but-unissued request is recorded as prompt_bytes alone
// with NO retained payload, so absence of request_payload is never ambiguous.
type attemptResult struct {
	Response *http.Response
	Error    *AttemptError
	Prompt   promptMeasurement
	Outbound []byte
	Issued   bool
}

// attempt issues one upstream request and classifies a non-2xx response.
// It also returns the attempt's prompt measurement, taken from the request it
// actually built. The measurement is set on every AttemptError as well, so a
// caller that only has the error can report what was about to be sent. The serialized payload travels with the result for the same
// reason, but only a failed attempt retains it (see recordAttempt).
func (r *Router) attempt(ctx context.Context, profile ResolvedProfile, body map[string]json.RawMessage) attemptResult {
	apiKey, _ := r.credential(profile)
	request, err := buildChatRequest(profile, body, apiKey)
	if err != nil {
		return attemptResult{Error: &AttemptError{Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID, Category: FailureMalformed, Message: err.Error(), origin: FailureMalformed, cause: err}}
	}
	prompt := measurePrompt(len(request.Payload), profile.ContextWindowTokens, r.timeouts.EffectiveContextBudgetFraction())
	failed := func(attemptErr *AttemptError) attemptResult {
		attemptErr.PromptBytes = prompt.Bytes
		attemptErr.PromptTokensEstimate = prompt.TokensEstimate
		attemptErr.ContextWindowTokens = prompt.ContextWindowTokens
		attemptErr.ContextBudgetTokens = prompt.ContextBudgetTokens
		return attemptResult{Error: attemptErr, Prompt: prompt, Outbound: request.Payload}
	}
	// the WHOLE prompt is measured AFTER serialization and
	// BEFORE any request is issued. The comparison is in one unit — tokens
	// against the fraction-derived budget (measurePrompt/overBudget) — so the
	// configured fraction is the only margin applied (review M2). A profile
	// that declares no window fails CLOSED (review L3) instead of passing
	// silently, which is the hole this guard exists to close.
	if prompt.overBudget() {
		message := fmt.Sprintf(
			"prompt of %d bytes (~%d tokens at %.2f bytes/token) exceeds the %d-token context budget (%.2f of the declared %d-token window); no request was sent",
			prompt.Bytes, prompt.TokensEstimate, promptBytesPerToken, prompt.ContextBudgetTokens,
			r.timeouts.EffectiveContextBudgetFraction(), prompt.ContextWindowTokens,
		)
		if prompt.ContextWindowTokens <= 0 {
			message = fmt.Sprintf(
				"prompt of %d bytes cannot be sized: the profile declares no context window; no request was sent",
				prompt.Bytes,
			)
		}
		return failed(&AttemptError{
			Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID,
			Category: FailurePromptOverContextBudget,
			Message:  message,
			origin:   FailurePromptOverContextBudget,
		})
	}
	if ctx.Err() != nil {
		return failed(&AttemptError{Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID, Category: FailureTimeout, Message: "caller deadline or cancellation", origin: parentFailureKind(ctx), cause: ctx.Err()})
	}
	attemptCtx, cancel := context.WithCancel(ctx)
	timer := time.AfterFunc(r.timeouts.FirstByte, cancel)
	httpRequest, err := http.NewRequestWithContext(attemptCtx, http.MethodPost, request.Endpoint, strings.NewReader(string(request.Payload)))
	if err != nil {
		timer.Stop()
		cancel()
		return failed(&AttemptError{Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID, Category: FailureMalformed, Message: "request construction", origin: FailureMalformed, cause: err})
	}
	httpRequest.Header = request.Headers
	response, err := r.client.Do(httpRequest)
	timer.Stop()
	if err != nil {
		cancel()
		category := FailureNetwork
		origin := "transport"
		if attemptCtx.Err() != nil && ctx.Err() == nil {
			category = FailureTimeout
			// The only cancel source at this point is the first-byte timer, so
			// the record can name the boundary that actually expired instead of
			// leaving it to source archaeology.
			origin = "first_byte_timeout"
		} else if ctx.Err() != nil {
			origin = parentFailureKind(ctx)
		}
		// Carry the transport error itself. This is the one failure class where
		// the difference between DNS, TLS, proxy and dial faults decides whether
		// the provider or our own transport is at fault, and the config forbids
		// credentials in a base URL, so the url.Error text carries none
		//. It is redacted and bounded before it is recorded.
		//
		// origin and cause carry the SAME finding structurally, so a record can
		// name the boundary that failed and the classified Go error type beneath
		// it instead of re-parsing this message. The bytes were
		// handed to the transport, so a failed attempt retains them below even
		// when the transport never produced a response header.
		result := failed(&AttemptError{Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID, Category: category, Message: "upstream transport failed: " + err.Error(), origin: origin, cause: err})
		result.Issued = true
		return result
	}
	if response.StatusCode >= 200 && response.StatusCode <= 299 {
		result := attemptResult{Response: response, Prompt: prompt, Outbound: request.Payload, Issued: true}
		if request.Stream {
			// The body must remain readable after attempt() returns, so the
			// attempt context is cancelled only by the stream reader's owner.
			return result
		}
		return result
	}
	// A failed response body is bounded, read for classification only, and
	// never surfaced: no provider text, URL or credential enters diagnostics.
	_, _ = readBodyWithIdle(response.Body, r.timeouts.ErrorBody, r.timeouts.IdleChunk)
	response.Body.Close()
	cancel()
	classified := failed(classifyStatus(profile, response, r.now()))
	classified.Issued = true
	return classified
}

// parentFailureKind names the caller-context condition that ended an attempt, so
// a record can distinguish "the client walked away" from "our budget expired"
// from "the provider failed".
func parentFailureKind(ctx context.Context) string {
	if ctx != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return "parent_deadline_exceeded"
	}
	return "parent_canceled"
}

// classifyStatus maps a non-2xx status onto the failure contract. Only a
// model-specific 404 is scoped to the model; everything provider-wide cools
// the whole provider down.
func classifyStatus(profile ResolvedProfile, response *http.Response, now time.Time) *AttemptError {
	attempt := &AttemptError{Provider: profile.Provider, Profile: profile.Profile, ModelID: profile.ModelID, Status: response.StatusCode, ResponseHeaders: true, origin: "http_status"}
	switch {
	case response.StatusCode == http.StatusNotFound:
		attempt.Category = FailureUnavailable
		attempt.Message = "model is not available at this provider"
	case response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden:
		attempt.Category = FailureAuth
		attempt.Message = "provider authentication/authorization failure"
	case response.StatusCode == http.StatusTooManyRequests:
		attempt.Category = FailureRateLimit
		attempt.Message = "provider rate limit"
		attempt.RetryAfter = parseRetryAfter(response.Header.Get("Retry-After"), now)
	case response.StatusCode >= 500:
		attempt.Category = FailureServer
		attempt.Message = "provider service error"
	case response.StatusCode == http.StatusRequestTimeout || response.StatusCode == http.StatusGatewayTimeout:
		attempt.Category = FailureTimeout
		attempt.Message = "provider gateway timeout"
	default:
		// 400/422 and every other 4xx: the request or its parameters are
		// wrong, so trying another provider would send the same bad request.
		attempt.Category = FailureMalformed
		attempt.Message = "request rejected as malformed or invalid"
	}
	return attempt
}

func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil {
		if seconds <= 0 {
			return 0
		}
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(value); err == nil {
		if delay := when.Sub(now); delay > 0 {
			return delay
		}
	}
	return 0
}

// cooldownExempt reports whether one attempt's TERMINATION FACTS exempt the
// provider from a health penalty.
//
// The exemption is the ORDERED verdict cancellationCausationOf produces, never
// a parent-state test: a canceled parent is not proof that the cancellation
// CAUSED the failure. Precedence:
//
// 1. an upstream fault recorded before or independently of the cancellation
// -> cooldown still applies;
// 2. a cancellation that IS the terminating cause, i.e. no upstream fault was
// recorded for the attempt -> no cooldown;
// 3. ordering/causation undeterminable -> cooldown applies (fail safe toward
// provider health) and the attempt record says "ambiguous".
//
// The exemption is deliberately NARROW:
// - a caller cancellation only. A deadline that expires — ours or the
// caller's — keeps its existing treatment, including the per-attempt
// deadline exemption that already returns before any cooldown is applied;
// - the local pre-content buffer overflow is a SEPARATE exemption and
// must not be covered here, so the two stay independently testable.
func cooldownExempt(facts attemptFacts) bool {
	return cancellationCausationOf(facts) == CancellationCausationTerminating
}

// cancellationCausationOf derives the ORDERED relationship between the caller's
// cancellation and the failure that ended one attempt, from the facts the
// attempt already records. It never reads a message string: the identical
// `upstream stream read failed` text is produced both by a genuine provider
// fault and by the caller walking away, so only the recorded kind/type, status
// and context states can tell them apart.
//
// The attempt records exactly ONE terminating failure, so the ordering that
// matters is between that failure and the parent's cancellation:
//
// - a non-cancellation failure TYPE is an upstream fault: a connection
// reset, a DNS or TLS fault, a socket read timeout (net_timeout) and an
// unexpected EOF are not produced by a caller walking away, so the fault
// keeps the cooldown whether the caller had already left or not. A CONTEXT
// deadline ("deadline_exceeded") is the exception: it is one of OUR
// budgets, so a caller cancellation in the same window leaves the two
// unordered -> ambiguous;
// - a recorded non-2xx status is the same finding for a status-only failure,
// which carries no error value of its own (the status IS its evidence);
// - a boundary that fails on its own terms — our idle watchdog, our
// first-byte or total-call deadline, a stream that ended without [DONE],
// our pre-content bound — can fire in the same window as the caller's
// cancellation, and once the recorded cause is ALSO the cancellation the
// record cannot order the two -> ambiguous;
// - the cancellation type with no other recorded fault is the terminating
// cause -> exempt;
// - NO recorded cause at all cannot say what ended the attempt -> ambiguous.
//
// The empty-cause case is ambiguous ON PURPOSE. A record that carries neither
// an error value nor a provider status has no termination fact to analyse, and
// guessing "cancel" would be exactly the co-occurrence reasoning an earlier
// review rejected.
func cancellationCausationOf(facts attemptFacts) CancellationCausation {
	if facts.ParentState.State != "canceled" {
		return CancellationCausationNotCanceled
	}
	causeType := ClassifyReadError(facts.FailureCause)
	// ClassifyReadError names a CONTEXT deadline "deadline_exceeded"; a socket
	// read deadline is "net_timeout". With the caller also canceled, a context
	// deadline is one of OUR budgets (the attempt's total-call deadline), so the
	// record cannot order our expiry against their cancellation. It is not an
	// upstream fault and must not be recorded as one, even though the cooldown
	// applies either way.
	if causeType == "deadline_exceeded" {
		return CancellationCausationAmbiguous
	}
	// 1. The recorded terminating failure is an upstream fault. It is
	// independent of the caller by its own type, so the provider keeps its
	// health penalty.
	if causeType != "" && causeType != readErrorContextCanceled {
		return CancellationCausationUpstreamFault
	}
	// A status-only failure carries no error value of its own; the recorded
	// status is its evidence, and a non-2xx status belongs to the provider.
	if status := facts.UpstreamStatus; status != 0 && (status < 200 || status > 299) {
		return CancellationCausationUpstreamFault
	}
	// 2. A boundary that fails on its own terms may have fired before the
	// cancellation or after it; the record does not order them.
	if boundaryFailsIndependentlyOfCaller(recordedFailureKind(facts), facts.AttemptState) {
		return CancellationCausationAmbiguous
	}
	// 3. The cancellation IS the recorded terminating failure.
	if causeType == readErrorContextCanceled {
		return CancellationCausationTerminating
	}
	return CancellationCausationAmbiguous
}

// recordedFailureKind names the failure boundary exactly as the attempt record
// renders it: a stream-reader failure carries its own kind, every other failure
// carries the origin the call site recorded, and a failure with neither falls
// back to the same attribution attemptFailureKind makes. The cooldown decision
// therefore reads the same kind the artifact publishes, so a record and its
// decision cannot disagree.
func recordedFailureKind(facts attemptFacts) string {
	if recorded := StreamDiagnostic(facts.FailureCause); recorded != nil {
		return recorded.Kind
	}
	return attemptFailureKind(facts)
}

// boundaryFailsIndependentlyOfCaller reports whether a recorded failure kind
// names a boundary that fails on its own terms rather than merely surfacing the
// caller's context error. Such a boundary can race a cancellation, and the
// record carries no ordering between the two, so the causation is ambiguous
// . StreamFailureRead is deliberately ABSENT: that is the boundary
// the measured caller cancellation surfaced through, and its recorded type is
// what decides the case.
func boundaryFailsIndependentlyOfCaller(kind string, attemptState ContextState) bool {
	if attemptState.State == "deadline_exceeded" {
		// Our own total-call budget expired while the caller also left: two
		// candidate causes, no recorded ordering.
		return true
	}
	switch kind {
	case StreamFailureIdleWatchdog, StreamFailureMissingDone, StreamFailurePreContent, StreamFailureResponseLimit, StreamFailureNoContentFromProvider,
		"first_byte_timeout", "total_call_deadline", "http_status":
		return true
	}
	return false
}

// applyCooldown records the availability consequence of one classified
// failure. An auth failure also drops the brokered key, so a rotated
// credential is re-read on the next invocation instead of being reused.
//
// facts is the attempt's termination facts as recorded: they decide whether the
// provider may be penalised at all, so the decision reads the same
// evidence an investigator reads in the artifact rather than re-deriving it
// from the error text.
func (r *Router) applyCooldown(profile ResolvedProfile, attempt AttemptError, facts attemptFacts) {
	if attempt.Category == FailureAuth {
		r.credentials.forget(profile.Provider)
	}
	if cooldownExempt(facts) {
		// cancellationCausationOf returned cancellation_terminating: the
		// caller's cancellation IS this attempt's recorded terminating cause and
		// no upstream fault was recorded for it. Record no availability
		// consequence, so the next request still attempts this provider
		//. The credential handling above is deliberately left
		// alone: a refused credential is a fact about the credential, not about
		// the caller, and an upstream fault or an undeterminable ordering never
		// reaches this branch.
		return
	}
	switch attempt.Category {
	case FailureUnavailable:
		r.setCooldown(profile.Provider, profile.ModelID, time.Minute, attempt.Category)
	case FailureRateLimit:
		duration := attempt.RetryAfter
		if duration <= 0 {
			duration = 30 * time.Second
		}
		r.setCooldown(profile.Provider, "", duration, attempt.Category)
	case FailureAuth:
		r.setCooldown(profile.Provider, "", 5*time.Minute, attempt.Category)
	case FailureServer, FailureNetwork, FailureTimeout:
		r.setCooldown(profile.Provider, "", 30*time.Second, attempt.Category)
	case FailureResponseBufferOverflow:
		// Deliberately NO cooldown. A pre-content hold-back overflow is a LOCAL
		// buffering decision: the provider delivered an established 200 stream and
		// behaved correctly, so penalising its health would shrink fallback
		// availability for our own boundary — the exact chain measured
		//. This is a narrow exemption: every other category keeps
		// its cooldown above, and overflow still triggers fallback.
	case FailureNoContentFromProvider:
		// The category alone cannot decide this: it covers TWO causes with
		// opposite provider-health consequences, so the RECORDED cause decides
		//. Nothing here reads an error
		// message.
		switch facts.NoContentCause {
		case NoContentCauseTransport:
			// A socket genuinely failed on an established 2xx stream before any
			// content committed — a reset, an unexpected EOF, a network read
			// timeout, a TLS fault. The provider's transport is unwell, so this
			// keeps the EXISTING 30-second network cooldown, provider-wide, exactly
			// as FailureNetwork does above. The call's own category stays
			// no_content_from_provider; only the availability consequence is the
			// network one.
			r.setCooldown(profile.Provider, "", 30*time.Second, FailureNetwork)
		default:
			// NoContentCauseTimer: OUR NoContentProgress bound expired and closed
			// a healthy stream, so the provider behaved correctly at the transport
			// level and must not be cooled — the same narrow-exemption shape as
			// response_buffer_overflow above.
			//
			// An EMPTY cause lands here too, and cannot occur on a well-formed
			// path: the category is set exclusively from a reader kind that always
			// records one of the two causes (and a test pins the closed set's
			// boundary — no other kind may carry a cause). If it ever did
			// occur, the outcome would still say nothing about the provider's
			// transport, so the exemption stands rather than inventing a penalty;
			// the DEFECT is the missing cause at the boundary, which is where it
			// must be fixed.
		}
	}
}

// attemptFacts is one attempt's measured facts, gathered at the call site and
// handed to the ONE recorder that feeds both artifacts. Keeping the gathering
// and the rendering separate is what makes the human line and the structured
// record provably the same measurement.
type attemptFacts struct {
	Agent    string
	Profile  ResolvedProfile
	Attempt  int
	Started  time.Time
	Duration time.Duration
	Outcome  string
	Failure  string
	Origin   string
	// CooldownDecided says this attempt reached applyCooldown, so the
	// cancellation-causation verdict describes a REAL availability decision. A
	// guard refusal is recorded as a fallback but issues no request and makes no
	// cooldown decision, so it must not publish a verdict (review R2
	// LOW 4).
	CooldownDecided bool
	Stats           *StreamStats
	// BytesWritten is what the caller actually received from this attempt; it is
	// 0 for an attempt that never committed output.
	BytesWritten int
	// UpstreamStatus is the provider's HTTP status and ResponseHeaders says
	// whether its headers arrived at all. They are carried as VALUES rather than
	// as an *http.Response because a classified non-2xx status has already had
	// its body drained and closed inside attempt(): the response object is gone
	// by the time the attempt is recorded. Without them an HTTP-status failure
	// was recorded as status 0 with no response headers, which reads as a
	// provider that never answered.
	UpstreamStatus  int
	ResponseHeaders bool
	FailureCause    error
	// NoContentCause is the reader's RECORDED cause of a no-content outcome,
	// from the closed set {transport, timer}. It is written onto the attempt record as `no_content_cause` and
	// read by applyCooldown, so the artifact and the availability decision read
	// the same fact and cannot disagree.
	NoContentCause string
	Parent         context.Context
	ParentState    ContextState
	AttemptState   ContextState
	Skipped        []SkippedChoice
	// Prompt is this attempt's measurement of the serialized request payload
	// and the context budget it was measured against. It is a
	// value rather than a pointer because every attempt that reached request
	// construction has one, and an attempt that did not carries the zero value
	// as the honest reading.
	Prompt promptMeasurement
	// Outbound is the serialized provider request this attempt built, and
	// OutboundIssued says whether it actually reached the transport. Only a FAILED attempt
	// retains them; a successful attempt's call-level capture already exists in
	// calls.jsonl. A built-but-unissued request keeps prompt bytes but gets NO
	// request_payload, so the record's absence is a fact rather than a gap.
	Outbound       []byte
	OutboundIssued bool
}

// markResponse carries the upstream response facts of an attempt that received
// response headers.
func (f *attemptFacts) markResponse(response *http.Response) {
	if response == nil {
		return
	}
	f.UpstreamStatus, f.ResponseHeaders = response.StatusCode, true
}

// markStatusFailure carries a classified HTTP status onto the facts. A non-zero
// status means the provider's response headers DID arrive, even though the
// response object itself was already drained and closed by attempt()
func (f *attemptFacts) markStatusFailure(attemptErr *AttemptError) {
	if attemptErr == nil || attemptErr.Status == 0 {
		return
	}
	f.UpstreamStatus, f.ResponseHeaders = attemptErr.Status, true
}

// recordAttempt renders one attempt to every configured sink: the human line and
// the machine-readable per-attempt record both come from the SAME RoutingEvent,
// so the structured artifact can never be poorer than the human one.
func (r *Router) recordAttempt(facts attemptFacts) {
	finishLifecycleAttempt(facts)
	if r.logf == nil && r.attemptf == nil && r.attemptRequestf == nil {
		return
	}
	route := ""
	if facts.Profile.Provider != "" || facts.Profile.Profile != "" {
		route = facts.Profile.Label()
	}
	event := RoutingEvent{
		Correlation: ReviewCorrelationFromContext(facts.Parent),
		Agent:       facts.Agent, Provider: facts.Profile.Provider, Profile: facts.Profile.Profile,
		Route: route, ModelID: facts.Profile.ModelID, Effort: facts.Profile.Effort(),
		Attempt: facts.Attempt, Duration: facts.Duration,
		Failure: facts.Failure, Outcome: facts.Outcome,
		StartedAt: facts.Started, EndedAt: facts.Started.Add(facts.Duration),
		BytesWritten: facts.BytesWritten,
		RequestID:    RequestIDFromContext(facts.Parent), Time: r.now(),
		ParentContext: facts.ParentState, AttemptContext: facts.AttemptState,
		Skipped: facts.Skipped, Deadlines: r.timeouts, Build: r.build,
	}
	if r.timeoutProblem != nil {
		// The refused configuration travels with every record, so a reader of any
		// single row can tell the reported contract is the default substitution
		// and why the configured one was refused.
		event.TimeoutProblem = recordedFailureDetail(errorText(r.timeoutProblem))
	}
	event.UpstreamStatus = facts.UpstreamStatus
	event.ResponseHeaders = facts.ResponseHeaders
	// The no-content cause is carried onto the event so the human line and the
	// machine row state it, and so applyCooldown and the artifact read the same
	// fact.
	event.NoContentCause = facts.NoContentCause
	// A FAILED attempt retains the exact outbound request it sent, through the
	// trace recorder's established bound and redaction gate. A successful attempt is not
	// captured here: its call-level request payload is already recorded by the
	// HTTP layer. The reference is attached BEFORE either sink runs, so the
	// per-attempt row and its payload are produced from one fact.
	if facts.Outcome != "success" {
		event.RequestRef = r.recordAttemptRequest(facts)
	}
	event.PromptBytes = facts.Prompt.Bytes
	event.PromptTokensEstimate = facts.Prompt.TokensEstimate
	event.ContextWindowTokens = facts.Prompt.ContextWindowTokens
	event.ContextBudgetTokens = facts.Prompt.ContextBudgetTokens
	event.StatsMeasured = facts.Stats != nil
	if facts.Stats != nil {
		event.Heartbeats = facts.Stats.Heartbeats
		event.ContentDeltas = facts.Stats.ContentDeltas
		event.BytesReceived = facts.Stats.BytesReceived
		event.UpstreamBytesWritten = facts.Stats.UpstreamBytesWritten
		event.Terminal = facts.Stats.Terminal
		event.FinishReason = facts.Stats.FinishReason
		event.PreContentLimitBytes = facts.Stats.PreContentLimitBytes
		event.PreContentBufferedBytes = facts.Stats.PreContentBufferedBytes
		event.TransportHeartbeats = facts.Stats.TransportHeartbeats
		event.HeadersCommitted = facts.Stats.HeadersCommitted
		event.ContentCommitted = facts.Stats.ContentCommitted
		event.BufferingDuration = facts.Stats.BufferingDuration
		event.PromptTokensReported = facts.Stats.PromptTokensReported
		event.PromptTokensReportedMeasured = facts.Stats.PromptTokensReportedMeasured
		event.PromptTokensCachedReported = facts.Stats.PromptTokensCachedReported
		event.PromptTokensCachedReportedMeasured = facts.Stats.PromptTokensCachedReportedMeasured
		event.PromptTokensCacheWriteReported = facts.Stats.PromptTokensCacheWriteReported
		event.PromptTokensCacheWriteReportedMeasured = facts.Stats.PromptTokensCacheWriteReportedMeasured
		event.CompletionTokensReported = facts.Stats.CompletionTokensReported
		event.CompletionTokensReportedMeasured = facts.Stats.CompletionTokensReportedMeasured
		event.ReasoningTokensReported = facts.Stats.ReasoningTokensReported
		event.ReasoningTokensReportedMeasured = facts.Stats.ReasoningTokensReportedMeasured
		event.CostUSD = facts.Stats.CostUSD
		event.CostUSDMeasured = facts.Stats.CostUSDMeasured
	}
	event.Error, event.IdleWatchdog = describeAttemptFailure(facts)
	// The cooldown exemption is DECIDED only for a fallback attempt that
	// reached applyCooldown, so the verdict is recorded only there: writing it
	// on a partial, terminal or deadline outcome — or on a guard refusal, which
	// issues no request and decides no availability — would imply a decision
	// that was never made. On such a fallback row it is the SAME derivation
	// applyCooldown uses, so the artifact and the decision cannot disagree, and
	// an "ambiguous" value records a refused exemption instead of leaving it
	// silent.
	if facts.Outcome == "fallback" && facts.CooldownDecided {
		event.CancellationCausation = cancellationCausationOf(facts)
	}
	if r.logf != nil {
		r.logf(event)
	}
	if r.attemptf != nil {
		r.attemptf(BuildAttemptRecord(event))
	}
}

// recordAttemptRequest retains a FAILED attempt's serialized outbound request
// and returns the reference joined to that attempt's row. It is the ONE place
// the router asks for a payload capture, so the bound, the redaction and the
// fail-closed marker stay the recorder's (follow-up from Dispatcher
// directive 3144).
//
// It declines in exactly three cases, and each leaves a DIFFERENT fact on the
// row rather than an ambiguous absence:
// - the attempt was never issued (the context-budget guard, a construction
// failure): prompt_bytes is present and request_payload is absent;
// - the attempt built no request at all: both are absent;
// - the caller supplied no request id: capture is declined because the file
// name is the join key, and an unattributable file is worse than an
// explicit absence. The gateway always supplies one through WithRequestID.
func (r *Router) recordAttemptRequest(facts attemptFacts) *PayloadRef {
	if r.attemptRequestf == nil || !facts.OutboundIssued || len(facts.Outbound) == 0 {
		return nil
	}
	requestID := RequestIDFromContext(facts.Parent)
	if requestID == "" {
		return nil
	}
	ref := r.attemptRequestf(requestID, facts.Attempt, facts.Outbound)
	return &ref
}

// describeAttemptFailure builds the structured failure detail for one attempt.
// A stream-read failure carries its own classification and original cause, so it
// is used directly; every other failure classifies its cause and falls back to
// the caller-facing message when there is no error value of its own.
func describeAttemptFailure(facts attemptFacts) (*RecordedError, bool) {
	recorded := StreamDiagnostic(facts.FailureCause)
	if recorded == nil {
		if facts.Failure == "" && facts.FailureCause == nil {
			return nil, false
		}
		recorded = &RecordedError{
			Kind:    attemptFailureKind(facts),
			Type:    ClassifyReadError(facts.FailureCause),
			Message: recordedFailureDetail(errorText(facts.FailureCause)),
			Timeout: IsTimeoutError(facts.FailureCause),
		}
	}
	if recorded.Message == "" {
		// Some failures have no error value of their own — an HTTP status IS the
		// evidence. The classification is the detail there, and an empty message
		// would be the same silence this record exists to remove.
		recorded.Message = recordedFailureDetail(facts.Failure)
	}
	idle := recorded.Kind == StreamFailureIdleWatchdog
	return recorded, idle
}

// attemptFailureKind names which boundary failed when the failure did not come
// from the stream reader. The context checks come FIRST: a local cancellation or
// an expired budget explains the failure better than the transport error it
// produced, and that is the attribution the records could not make before
func attemptFailureKind(facts attemptFacts) string {
	if facts.Origin != "" {
		return facts.Origin
	}
	// A terminal frame the UPSTREAM sent is the cause, whatever the caller did
	// afterwards. The measured incident: a provider ended a 25-minute turn with
	// finish_reason "error", we forwarded those bytes verbatim, the client reacted
	// by closing, and the record said `failure: partial_stream`, `terminal: none`,
	// `error.kind: parent_canceled` — three fields concluding "our side walked away"
	// about a provider failure. Checking the caller first is right only when the
	// caller left first.
	if facts.Stats != nil && facts.Stats.TerminalFrame != nil && facts.Stats.TerminalFrame.Kind == "error" {
		return "provider_error"
	}
	switch {
	case facts.ParentState.State == "canceled":
		return "parent_canceled"
	case facts.ParentState.State == "deadline_exceeded":
		return "parent_deadline_exceeded"
	case facts.AttemptState.State == "deadline_exceeded":
		return "total_call_deadline"
	}
	return facts.Failure
}

// recordUnattempted writes the single record for a call that never reached a
// provider — a zero-attempt failure. The record carries attempt 0 and the skip
// list, so the absence of any attempt is itself explicit evidence rather than an
// empty artifact.
func (r *Router) recordUnattempted(ctx context.Context, agent string, skipped []SkippedChoice, started time.Time) {
	r.recordAttempt(attemptFacts{
		Agent: agent, Profile: ResolvedProfile{Agent: agent},
		Started: started, Duration: r.now().Sub(started),
		Outcome: "not_attempted",
		Parent:  ctx, ParentState: ContextStateOf(ctx), AttemptState: ContextStateOf(ctx),
		Skipped: skipped,
	})
}

// deadlineFailure records the total-deadline failure on an exhausted error and
// records the attempt. The total deadline is a terminal attempt: the router does
// not fall back after it. The prior attempts remain in
// exhausted.Attempted so a retried run records its attempt count and last failure
// classification.
func (r *Router) deadlineFailure(exhausted *ExhaustedError, facts attemptFacts, detail string, cause error) *ExhaustedError {
	message := "total call deadline exceeded"
	if detail != "" {
		message += ": " + detail
	}
	exhausted.Attempted = append(exhausted.Attempted, AttemptError{
		Provider: facts.Profile.Provider, Profile: facts.Profile.Profile, ModelID: facts.Profile.ModelID,
		Category: FailureTimeout, Message: message, origin: "total_call_deadline", cause: cause,
		// The deadline may have expired after the provider's headers arrived; the
		// facts already know which, so the row does not have to guess (review L5).
		Status: facts.UpstreamStatus, ResponseHeaders: facts.ResponseHeaders,
	})
	exhausted.Deadline = true
	facts.Failure, facts.Outcome, facts.FailureCause, facts.Origin = FailureTimeout, "deadline", cause, "total_call_deadline"
	r.recordAttempt(facts)
	return exhausted
}

// promptBudgetExplainsExhaustion reports whether the pre-call context guard is
// the WHOLE explanation of an exhausted call: every attempt it made was refused
// before a request, and nothing was skipped. A skipped profile was never asked,
// so its window may still admit the prompt — reporting the refusal as final
// there would tell the caller not to retry a call that was never fully
// attempted (the same reasoning EmptyCompletion uses).
func promptBudgetExplainsExhaustion(exhausted *ExhaustedError) bool {
	if exhausted == nil || len(exhausted.Attempted) == 0 || len(exhausted.Skipped) > 0 {
		return false
	}
	for _, attempt := range exhausted.Attempted {
		if attempt.Category != FailurePromptOverContextBudget {
			return false
		}
	}
	return true
}

// logSyntheticTruncation reports the synthetic terminator the READER added to an
// already-committed stream. It is an intra-attempt event, not an attempt, so it
// has no per-attempt record of its own: its two byte counts are carried on the
// enclosing attempt's record (StreamStats.UpstreamBytesWritten), which is what
// keeps the machine artifact from being poorer than this human line
func (r *Router) logSyntheticTruncation(profile ResolvedProfile, upstreamBytesWritten int, bytesWritten int) {
	if r.logf == nil {
		return
	}
	r.logf(RoutingEvent{
		Correlation: unattributedReviewCorrelation(),
		Agent:       profile.Agent, Provider: profile.Provider, Profile: profile.Profile,
		Route: profile.Label(), ModelID: profile.ModelID, Effort: profile.Effort(), Failure: FailurePartial, Outcome: "synthetic_truncation",
		BytesWritten: bytesWritten, UpstreamBytesWritten: upstreamBytesWritten,
	})
}

func readBounded(reader io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		// The underlying error is preserved for the same reason the streaming
		// read path preserves it: a recorded failure must say HOW the read
		// failed, not only that it did. It is redacted and
		// bounded before it reaches a trace record, and the record's
		// classification is derived from the type rather than the string
		return nil, fmt.Errorf("upstream body read failed: %w", err)
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("upstream body exceeded %d bytes", limit)
	}
	return data, nil
}

// WithTransportDecorator observes the existing transport without changing its policy.
func WithTransportDecorator(wrap func(http.RoundTripper) http.RoundTripper) RouterOption {
	return func(r *Router) { r.decorateTransport = wrap }
}

// WithObserver records provider, credential and selection state transitions
// without keys.
func WithObserver(observe func(string, any)) RouterOption {
	return func(r *Router) { r.observe = observe }
}

// WithDeltaObserver receives one call per completed SSE event: the frame's
// identity and its classified counts. It is how an agent log accounts for
// provider output without the router knowing what an agent log is.
func WithDeltaObserver(observe func(FrameIdentity, DeltaCounts)) RouterOption {
	return func(r *Router) { r.deltaObserver = observe }
}
