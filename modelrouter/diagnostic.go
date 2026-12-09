// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"syscall"
	"time"
)

// The gateway writes two machine-readable artifacts per call set: errors.jsonl,
// the caller-visible failure summary, and attempts.jsonl, ONE RECORD PER
// ATTEMPT. The second exists because the human gateway.log line was strictly
// richer than the machine artifacts: it carried per-attempt heartbeats, content
// deltas, terminal state and failure class, while errors.jsonl was a
// per-routed-call summary that recorded none of them and passed nil stream
// statistics into its own builder. A diagnostic is only useful if
// the structured artifact can answer at least what the human line answers, so
// every attempt now produces one record carrying the human line's fields plus
// the facts the human line omits.

// RecordedError is the sanitized, STRUCTURED form of one attempt failure. Kind
// names which boundary failed (read/stream/transport/status/deadline, or the
// caller's own cancel), Type is the classified Go error type underneath it, and
// Message is the bounded, redacted detail. The three together are what let one
// record distinguish an i/o timeout from a connection reset from a watchdog
// expiry without source archaeology.
//
// Message is produced by recordedFailureDetail, never by a local rendering: the
// same bound, the same whole-message redaction and the same fail-closed marker
// apply here as in errors.jsonl.
type RecordedError struct {
	Kind    string `json:"kind"`
	Type    string `json:"type,omitempty"`
	Message string `json:"message,omitempty"`
	Timeout bool   `json:"timeout,omitempty"`
}

// ContextState reports the state of one context when an attempt was recorded. It
// answers "was this failure OURS?" — a parent cancellation or an expired total
// deadline is a local cause, not evidence that the provider misbehaved.
type ContextState struct {
	// State is "active", "canceled" or "deadline_exceeded".
	State string `json:"state"`
	// Err carries the context error text when the context is done.
	Err string `json:"error,omitempty"`
}

// CancellationCausation names the ORDERED relationship between the caller's
// cancellation and the failure that terminated one attempt.
//
// A canceled parent context is not by itself proof that the cancellation
// CAUSED the failure: the provider may have failed on its own terms and the
// caller may have left afterwards, or the two may have raced.
// The value is DERIVED from the attempt's recorded facts — the failure kind and
// type, the HTTP status, and the parent/attempt context states — and is then
// recorded in attempts.jsonl, so the caller-cancellation exemption and the
// artifact read ONE fact instead of two re-derivations that can drift apart.
type CancellationCausation string

const (
	// CancellationCausationNotCanceled is the empty value: the parent was not
	// canceled when the attempt terminated, so the caller cannot have ended it
	// and the exemption question does not arise. It is omitted from the record.
	CancellationCausationNotCanceled CancellationCausation = ""
	// CancellationCausationTerminating means the caller's cancellation IS the
	// recorded terminating cause: no upstream fault was recorded for the
	// attempt. This is the ONLY value that withholds the provider cooldown.
	CancellationCausationTerminating CancellationCausation = "cancellation_terminating"
	// CancellationCausationUpstreamFault means an upstream fault — a transport
	// or read error, a non-2xx status, or an upstream stream failure — was
	// recorded for the attempt before or independently of the cancellation. The
	// provider keeps its cooldown because the fault is the provider's.
	CancellationCausationUpstreamFault CancellationCausation = "upstream_fault"
	// CancellationCausationAmbiguous means the caller was canceled but the
	// recorded facts cannot establish which ended the attempt: no cause was
	// recorded at all, or a boundary that fails on its own terms (our idle
	// watchdog, our first-byte or total-call deadline, a truncated stream, our
	// pre-content bound) failed in the same window. The cooldown applies (fail
	// safe toward provider health) and this value records WHY the exemption was
	// refused, instead of refusing it silently.
	CancellationCausationAmbiguous CancellationCausation = "ambiguous"
)

// SkippedProvider is one provider the router never sent a request to, together
// with why. Recording it is what makes a one-attempt or zero-attempt failure
// answerable: cooldown, absent credential and total unavailability are
// different problems with different owners.
type SkippedProvider struct {
	Provider string `json:"provider,omitempty"`
	Profile  string `json:"profile,omitempty"`
	Reason   string `json:"reason"`
}

// GatewayDeadlines is the gateway's EFFECTIVE timeout contract on the attempt
// that produced the record. The 300-second boundary behind the original
// investigation was unattributable from the artifacts because the gateway's own
// deadlines were nowhere in them; embedding them per attempt means the owner of
// any observed boundary is answerable from one record.
type GatewayDeadlines struct {
	Dial              string `json:"dial"`
	FirstByte         string `json:"first_byte"`
	IdleChunk         string `json:"idle_chunk"`
	HeartbeatCeiling  string `json:"heartbeat_ceiling"`
	TotalCallDeadline string `json:"total_call_deadline"`
	ErrorBodyBytes    int64  `json:"error_body_bytes"`
	ResponseBodyBytes int64  `json:"response_body_bytes"`
	StreamBodyBytes   int64  `json:"stream_body_bytes"`
	// PreContentBufferBytes is the hold-back bound in force, so a
	// response_buffer_overflow can be attributed to a configured limit and not to
	// a constant read from source.
	PreContentBufferBytes int64 `json:"pre_content_buffer_bytes"`
	// NoContentProgress is the contentless-stream bound in force, so a
	// no_content_from_provider can be attributed to the configured interval
	// rather than to a timestamp guess.
	NoContentProgress string `json:"no_content_progress"`
	// ContextBudgetFraction is the declared share of the window the prompt may
	// use. Recorded so a reader of one row can state the POLICY the attempt was
	// measured against, not only the resulting byte budget.
	ContextBudgetFraction float64 `json:"context_budget_fraction,omitempty"`
	// TimeoutProblem names a configured timeout set this gateway REFUSED and
	// replaced with the defaults, so the reported contract can never silently
	// read as the configured one. Empty when the
	// configured budgets were applied as given.
	TimeoutProblem string `json:"timeout_problem,omitempty"`
}

// GatewayDeadlinesFromTimeouts projects the configured budgets onto a record.
func GatewayDeadlinesFromTimeouts(timeouts Timeouts) GatewayDeadlines {
	return GatewayDeadlines{
		Dial:              timeouts.Dial.String(),
		FirstByte:         timeouts.FirstByte.String(),
		IdleChunk:         timeouts.IdleChunk.String(),
		HeartbeatCeiling:  timeouts.HeartbeatCeiling.String(),
		TotalCallDeadline: timeouts.TotalCallDeadline.String(),
		ErrorBodyBytes:    timeouts.ErrorBody,
		ResponseBodyBytes: timeouts.ResponseBody,
		StreamBodyBytes:   timeouts.EffectiveStreamBodyLimit(),
		// The EFFECTIVE value: a Router resolves it once, and a Timeouts value
		// that reached a record without one still resolves the same way here.
		PreContentBufferBytes: timeouts.EffectivePreContentLimit(),
		NoContentProgress:     timeouts.EffectiveNoContentProgress().String(),
		ContextBudgetFraction: timeouts.ContextBudgetFraction,
	}
}

// BuildIdentity names the gateway binary that wrote a record. A record that
// cannot say which build produced it cannot be compared with another, which is
// exactly how a stale-binary theory outlived its evidence during the original
// investigation.
type BuildIdentity struct {
	Gateway       string `json:"gateway"`
	Path          string `json:"path,omitempty"`
	BuildDate     string `json:"build_date"`
	BuildRevision string `json:"build_revision"`
	PID           int    `json:"pid"`
}

// AttemptRecord is one line of attempts.jsonl: the machine-readable counterpart
// of one gateway.log routing line, carrying every field the human line carries
// plus the facts the human line omits. It is written for EVERY attempt the
// router makes — recovered fallbacks included — because a provider failure the
// router absorbed is still the evidence that explains a later failure.
type AttemptRecord struct {
	Correlation ReviewCorrelation `json:"correlation"`
	// Time is the instant the record was made; StartedAt/EndedAt bracket the
	// attempt itself.
	Time      string `json:"ts"`
	RequestID string `json:"req_id,omitempty"`
	Agent     string `json:"agent"`
	Provider  string `json:"provider"`
	Profile   string `json:"profile"`
	Route     string `json:"route"`
	// Model is the provider-side model id the attempt actually requested.
	Model string `json:"model"`
	// Effort is the reasoning effort applied to the attempt. A replay must match
	// it: effort is merged into the upstream parameters at send time, so it is
	// never pinned by the recorded body itself.
	Effort    string `json:"effort,omitempty"`
	Attempt   int    `json:"attempt"`
	Outcome   string `json:"outcome"`
	Failure   string `json:"failure,omitempty"`
	StartedAt string `json:"started_at"`
	EndedAt   string `json:"ended_at"`
	Duration  string `json:"duration"`

	// Error is the structured failure detail, including the ORIGINAL wrapped
	// read error before it was collapsed.
	Error *RecordedError `json:"error,omitempty"`
	// NoContentCause is the RECORDED cause of a no_content_from_provider
	// outcome, from the closed set {transport, timer}. The failure CATEGORY is the same for both — the external
	// contract does not change — so without this field a row could not say
	// whether a socket genuinely failed on an established stream (which keeps the
	// provider's 30-second network cooldown) or our own NoContentProgress bound
	// expired and closed a healthy one (which is cooldown-exempt). It is omitted
	// for every other failure.
	NoContentCause string `json:"no_content_cause,omitempty"`
	// RequestRef identifies the bounded, REDACTED outbound provider request
	// retained for a FAILED attempt (follow-up from Dispatcher
	// directive 3144). It turns "the provider rejected or mis-read the request"
	// into bytes an operator can inspect instead of a shape inferred from
	// bytes_received. It is absent on a SUCCESSFUL attempt (whose call-level
	// request payload is calls.jsonl's request_payload), on an attempt that
	// built no request, and on an attempt that built one but never issued it
	// (the context-budget guard); in the last case prompt_bytes is present and
	// this field is absent, so absence states which case it is. ref.Bytes is
	// the payload size BEFORE redaction and therefore equals prompt_bytes; the
	// file itself is the redacted bytes, never a credential and never an
	// unbounded body (an over-limit payload becomes a size+digest marker).
	RequestRef *PayloadRef `json:"request_payload,omitempty"`
	// IdleWatchdog says the gateway's own watchdog fired, which is a local
	// deadline rather than provider trouble.
	IdleWatchdog bool `json:"idle_watchdog_fired"`

	// ParentContext is the CALLER's context; AttemptContext is this attempt's
	// own bounded context (total call deadline). Together they say whether the
	// failure was the caller leaving, our own budget expiring, or the provider.
	ParentContext  ContextState `json:"parent_context"`
	AttemptContext ContextState `json:"attempt_context"`
	// CancellationCausation is the ORDERED verdict for the CALLER-CANCELLATION
	// exemption: whether the caller's cancellation terminated the attempt (the
	// exemption applies), whether an upstream fault preceded or was independent
	// of it (it cannot apply), or whether the recorded facts cannot order the
	// two (it cannot apply, and "ambiguous" records why instead of leaving it
	// silent). It is present only on a fallback attempt — the only outcome for
	// which a cooldown decision is made — and only when the caller had left.
	// Independent exemptions still
	// withhold their own cooldown whatever this verdict says.
	CancellationCausation CancellationCausation `json:"cancellation_causation,omitempty"`

	// StatsMeasured says whether the stream counters below carry a MEASUREMENT.
	// A non-streaming or pre-stream attempt has no stream statistics, so its
	// zeros are placeholders; true with zero counters means a stream WAS
	// measured and genuinely delivered nothing.
	StatsMeasured bool `json:"stats_measured"`
	// Measured stream facts. They are measurements, never defaults: the
	// original artifact passed nil statistics into its builder, so its
	// content_deltas and terminal were placeholders while the human log's were
	// real.
	Heartbeats           int    `json:"heartbeats"`
	ContentDeltas        int    `json:"content_deltas"`
	BytesReceived        int    `json:"bytes_received"`
	BytesWritten         int    `json:"bytes_written"`
	UpstreamBytesWritten int    `json:"upstream_bytes_written,omitempty"`
	Terminal             string `json:"terminal"`
	// TerminalFrame is the provider's own terminal frame, when it sent one. It is
	// absent for an attempt that ended before any frame, and its `source` says
	// whether the ending was the upstream's or ours. Terminal above stays as the
	// stream summary readers already use; this field answers the different question
	// "did the provider end this turn, and how".
	TerminalFrame *TerminalFrame `json:"terminal_frame,omitempty"`
	FinishReason  string         `json:"finish_reason,omitempty"`
	// PreContentLimitBytes is the hold-back limit actually in force for this
	// attempt (read from configuration, not a duplicated logging constant) and
	// PreContentBufferedBytes is what the hold-back actually held at its peak.
	// They make a response_buffer_overflow a measurement instead of a guess; both
	// are absent for a non-streaming attempt, which has no hold-back at all
	PreContentLimitBytes    int64 `json:"pre_content_limit_bytes,omitempty"`
	PreContentBufferedBytes int64 `json:"pre_content_buffered_bytes,omitempty"`
	// TransportHeartbeats is how many SSE comments the GATEWAY emitted to the
	// caller during this attempt (distinct from Heartbeats above, which counts
	// comments the UPSTREAM sent), and the two commitment flags plus the buffering
	// window are the facts that keep response-headers-committed separate from
	// provider-content-committed.
	TransportHeartbeats int    `json:"transport_heartbeats,omitempty"`
	HeadersCommitted    bool   `json:"headers_committed"`
	ContentCommitted    bool   `json:"content_committed"`
	BufferingDuration   string `json:"buffering_duration,omitempty"`

	// UpstreamStatus is the provider's HTTP status (0 when no response headers
	// ever arrived); ResponseHeaders says whether they did.
	UpstreamStatus  int  `json:"http_status,omitempty"`
	ResponseHeaders bool `json:"response_headers"`

	// Prompt measurements. PromptBytes is the SERIALIZED
	// request payload length and PromptTokensEstimate the conservative estimate
	// derived from it; ContextWindowTokens and ContextBudgetTokens are the
	// declared window and the policy budget the attempt was measured against.
	// PromptTokensReported is the provider's own `usage.prompt_tokens` and is
	// OMITTED when no usage frame arrived — it is never back-filled from the
	// estimate.
	PromptBytes          int64 `json:"prompt_bytes"`
	PromptTokensEstimate int   `json:"prompt_tokens_estimate"`
	PromptTokensReported int   `json:"prompt_tokens_reported,omitempty"`
	// PromptTokensReportedMeasured says whether PromptTokensReported came from a
	// provider usage frame. It is what makes a provider-reported ZERO a measured
	// value rather than an absence: with this true and prompt_tokens_reported
	// omitted (its zero is omitempty), the provider measured zero tokens; with
	// this field absent, nothing was measured and the zero is a placeholder
	//. Non-streaming attempts never observe a
	// usage frame, so their zero is always the unmeasured one.
	PromptTokensReportedMeasured bool `json:"prompt_tokens_reported_measured,omitempty"`
	// PromptTokensCachedReported is the prompt the provider served from its
	// prefix cache and PromptTokensCacheWriteReported is what it wrote into that
	// cache. Each Measured flag follows the prompt_tokens_reported rule: present
	// means a usage frame supplied the count, so a reported zero is a measured
	// zero rather than a placeholder.
	PromptTokensCachedReported             int  `json:"prompt_tokens_cached_reported,omitempty"`
	PromptTokensCachedReportedMeasured     bool `json:"prompt_tokens_cached_reported_measured,omitempty"`
	PromptTokensCacheWriteReported         int  `json:"prompt_tokens_cache_write_reported,omitempty"`
	PromptTokensCacheWriteReportedMeasured bool `json:"prompt_tokens_cache_write_reported_measured,omitempty"`
	CompletionTokensReported               int  `json:"completion_tokens_reported,omitempty"`
	CompletionTokensReportedMeasured       bool `json:"completion_tokens_reported_measured,omitempty"`
	ReasoningTokensReported                int  `json:"reasoning_tokens_reported,omitempty"`
	ReasoningTokensReportedMeasured        bool `json:"reasoning_tokens_reported_measured,omitempty"`
	// CostUSD is the provider's own charge for the attempt, and CostUSDMeasured
	// distinguishes a measured zero from absent.
	CostUSD             float64 `json:"cost_usd,omitempty"`
	CostUSDMeasured     bool    `json:"cost_usd_measured,omitempty"`
	ContextWindowTokens int     `json:"context_window_tokens"`
	ContextBudgetTokens int     `json:"context_budget_tokens"`
	// PromptBytesPerToken is the ASSUMED divisor that turned PromptBytes into
	// PromptTokensEstimate. Recording it makes the
	// estimate recomputable from the row: the guard compares tokens with
	// tokens, and this is the conservative bytes-per-token assumption behind the
	// conversion — not a measured token count and not a second implicit margin.
	PromptBytesPerToken float64 `json:"prompt_bytes_per_token,omitempty"`

	// Skipped records every provider not attempted for this call, with the
	// reason, so a zero-attempt or one-attempt failure is attributable.
	Skipped []SkippedProvider `json:"skipped_providers"`

	// Deadlines and Build are the gateway's effective contract and identity, so
	// a boundary or a behaviour can be attributed to a build and a budget
	// without reading source.
	Deadlines GatewayDeadlines `json:"deadlines"`
	Build     BuildIdentity    `json:"build"`
}

// BuildAttemptRecord projects one RoutingEvent onto its machine-readable record.
// It is a pure function of the SAME event the human line is rendered from, which
// is what makes the two artifacts structurally incapable of disagreeing: there
// is one measurement, rendered twice.
func BuildAttemptRecord(event RoutingEvent) AttemptRecord {
	record := AttemptRecord{
		Correlation:                            diagnosticCorrelation(event.Correlation),
		Time:                                   recordedTimestamp(event.Time),
		RequestID:                              event.RequestID,
		Agent:                                  event.Agent,
		Provider:                               event.Provider,
		Profile:                                event.Profile,
		Route:                                  event.Route,
		Model:                                  event.ModelID,
		Effort:                                 event.Effort,
		Attempt:                                event.Attempt,
		Outcome:                                event.Outcome,
		Failure:                                event.Failure,
		StartedAt:                              recordedTimestamp(event.StartedAt),
		EndedAt:                                recordedTimestamp(event.EndedAt),
		Duration:                               event.Duration.String(),
		Error:                                  event.Error,
		NoContentCause:                         event.NoContentCause,
		RequestRef:                             event.RequestRef,
		IdleWatchdog:                           event.IdleWatchdog || (event.Error != nil && event.Error.Kind == StreamFailureIdleWatchdog),
		ParentContext:                          event.ParentContext,
		AttemptContext:                         event.AttemptContext,
		CancellationCausation:                  event.CancellationCausation,
		StatsMeasured:                          event.StatsMeasured,
		Heartbeats:                             event.Heartbeats,
		ContentDeltas:                          event.ContentDeltas,
		BytesReceived:                          event.BytesReceived,
		BytesWritten:                           event.BytesWritten,
		UpstreamBytesWritten:                   event.UpstreamBytesWritten,
		Terminal:                               event.Terminal,
		FinishReason:                           event.FinishReason,
		PreContentLimitBytes:                   event.PreContentLimitBytes,
		PreContentBufferedBytes:                event.PreContentBufferedBytes,
		TransportHeartbeats:                    event.TransportHeartbeats,
		HeadersCommitted:                       event.HeadersCommitted,
		ContentCommitted:                       event.ContentCommitted,
		UpstreamStatus:                         event.UpstreamStatus,
		ResponseHeaders:                        event.ResponseHeaders,
		PromptBytes:                            event.PromptBytes,
		PromptTokensEstimate:                   event.PromptTokensEstimate,
		PromptTokensReported:                   event.PromptTokensReported,
		PromptTokensReportedMeasured:           event.PromptTokensReportedMeasured,
		PromptTokensCachedReported:             event.PromptTokensCachedReported,
		PromptTokensCachedReportedMeasured:     event.PromptTokensCachedReportedMeasured,
		PromptTokensCacheWriteReported:         event.PromptTokensCacheWriteReported,
		PromptTokensCacheWriteReportedMeasured: event.PromptTokensCacheWriteReportedMeasured,
		CompletionTokensReported:               event.CompletionTokensReported,
		CompletionTokensReportedMeasured:       event.CompletionTokensReportedMeasured,
		ReasoningTokensReported:                event.ReasoningTokensReported,
		ReasoningTokensReportedMeasured:        event.ReasoningTokensReportedMeasured,
		CostUSD:                                event.CostUSD,
		CostUSDMeasured:                        event.CostUSDMeasured,
		ContextWindowTokens:                    event.ContextWindowTokens,
		ContextBudgetTokens:                    event.ContextBudgetTokens,
		Skipped:                                recordedSkipped(event.Skipped),
		Deadlines:                              GatewayDeadlinesFromTimeouts(event.Deadlines),
		Build:                                  event.Build,
	}
	// The divisor travels only with a real estimate: a record whose attempt
	// never built a request carries no prompt measurement to calibrate.
	if record.PromptBytes > 0 {
		record.PromptBytesPerToken = promptBytesPerToken
	}
	// A refused timeout configuration travels on the deadlines block, so the
	// reported contract says it is the default substitution rather than the
	// configured set.
	if event.TimeoutProblem != "" {
		record.Deadlines.TimeoutProblem = event.TimeoutProblem
	}
	if record.ParentContext.State == "" {
		record.ParentContext = ContextState{State: "unknown"}
	}
	if record.AttemptContext.State == "" {
		record.AttemptContext = ContextState{State: "unknown"}
	}
	// The buffering window is recorded as a duration string, and only when the
	// attempt actually held the caller open between the two commitments: an empty
	// value is the honest reading for an attempt that never committed content
	if event.BufferingDuration > 0 {
		record.BufferingDuration = event.BufferingDuration.String()
	}
	return record
}

// AppendAttemptRecord appends one per-attempt diagnostic record to
// attempts.jsonl. Like every other record it is best-effort: a diagnostic write
// failure must never fail the request it describes.
func (p *PayloadRecorder) AppendAttemptRecord(record AttemptRecord) {
	if p == nil || p.Dir == "" {
		return
	}
	if record.Time == "" {
		record.Time = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if record.Skipped == nil {
		record.Skipped = []SkippedProvider{}
	}
	p.appendJSONLine("attempts.jsonl", record)
}

// ContextStateOf classifies one context. A done context is either CANCELLED (a
// caller walked away) or DEADLINE_EXCEEDED (our own budget expired), and the
// distinction is the whole question of attribution.
//
// Err is serialized in attempts.jsonl, so it goes through the one shared
// redact-then-bound path like every other failure detail: the vocabulary is
// closed today, but the field carries an error's text and a future wrapping
// context must not be the one place untrusted text reaches a record unredacted
func ContextStateOf(ctx context.Context) ContextState {
	if ctx == nil {
		return ContextState{State: "unknown"}
	}
	err := ctx.Err()
	if err == nil {
		return ContextState{State: "active"}
	}
	state := "canceled"
	if errors.Is(err, context.DeadlineExceeded) {
		state = "deadline_exceeded"
	}
	return ContextState{State: state, Err: recordedFailureDetail(err.Error())}
}

// readErrorContextCanceled is the ClassifyReadError value for a failure whose
// own cause IS the cancellation. It is a named constant because the recorded
// error.type and the cooldown-exemption decision must compare the
// same value: the exemption is only correct while both sides read it alike, and
// a drift between them would silently re-open the bug.
const readErrorContextCanceled = "context_canceled"

// ClassifyReadError names the STRUCTURED TYPE of a transport/read error, which
// is the fact a category alone cannot carry: an i/o timeout, a connection
// reset, an unexpected EOF and a TLS fault all classify as "network", and they
// have different owners and different remediations.
//
// The context checks come FIRST because a context deadline itself satisfies
// net.Error's Timeout() contract, and "our budget expired" and "the socket read
// timed out" are different findings even though both are timeouts.
func ClassifyReadError(err error) string {
	if err == nil {
		return ""
	}
	switch {
	case errors.Is(err, context.Canceled):
		return readErrorContextCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "unexpected_eof"
	case errors.Is(err, io.EOF):
		return "eof"
	case errors.Is(err, net.ErrClosed):
		return "connection_closed"
	case errors.Is(err, syscall.ECONNRESET):
		return "connection_reset"
	case errors.Is(err, syscall.ECONNABORTED):
		return "connection_aborted"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection_refused"
	case errors.Is(err, syscall.EPIPE):
		return "broken_pipe"
	}
	var dnsError *net.DNSError
	if errors.As(err, &dnsError) {
		return "dns_failure"
	}
	var recordHeader tls.RecordHeaderError
	if errors.As(err, &recordHeader) {
		return "tls_failure"
	}
	// A socket read deadline (a provider that stops sending without closing) is
	// a network timeout, not our own context expiring.
	var timeoutError net.Error
	if errors.As(err, &timeoutError) && timeoutError.Timeout() {
		return "net_timeout"
	}
	if errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, syscall.ETIMEDOUT) {
		return "net_timeout"
	}
	return goTypeName(err)
}

// IsTimeoutError reports whether an error is a timeout in any of the shapes the
// transport produces (net.Error, a deadline, or a syscall timeout).
func IsTimeoutError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, syscall.ETIMEDOUT) {
		return true
	}
	var networkError net.Error
	return errors.As(err, &networkError) && networkError.Timeout()
}

// goTypeName returns the error's Go type without a package path, so the record
// stays structured and readable instead of embedding an arbitrary message.
func goTypeName(err error) string {
	name := fmt.Sprintf("%T", err)
	name = strings.TrimPrefix(name, "*")
	if index := strings.LastIndex(name, "."); index >= 0 {
		name = name[index+1:]
	}
	return "go:" + name
}

// errorText returns an error's message, or "" for a nil error.
func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// recordedTimestamp renders a time for a record, leaving a zero time absent
// rather than inventing one.
func recordedTimestamp(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.UTC().Format(time.RFC3339Nano)
}

// recordedSkipped projects the router's skip list onto the record shape.
//
// Reason is the last free-text field a record carries, and it can come from a
// caller-supplied cooldown lookup, so it goes through the one shared
// redact-then-bound path too rather than being the single field trusted to the
// router's own discipline.
func recordedSkipped(skipped []SkippedChoice) []SkippedProvider {
	recorded := make([]SkippedProvider, 0, len(skipped))
	for _, entry := range skipped {
		recorded = append(recorded, SkippedProvider{
			Provider: entry.Provider, Profile: entry.Profile, Reason: recordedFailureDetail(entry.Reason),
		})
	}
	return recorded
}
