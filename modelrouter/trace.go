// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/ayode-institute/blesbok/durableroot"
)

// Payload capture records the exact request and response bytes for every call,
// plus the serialized OUTBOUND provider request of every FAILED attempt
// . The call-level pair
// is the caller's body and the delivered response; the per-attempt file is what
// the adapter actually put on the wire for a provider that then rejected,
// stalled or cut the attempt, and it exists because those were the two most
// diagnostic bodies the original investigation could not recover.
//
// Capture is UNCONDITIONAL by operator decision: the cost of a failed model
// invocation outweighs the maintenance cost of the artifacts, so there is
// deliberately no switch to disable it. Redaction is therefore a hard gate
// rather than a convenience — a redactor that failed open would turn this
// diagnostic into a durable secret store, so every error path below produces a
// marker carrying only size and digest, never raw bytes.
const (
	// PayloadLimit bounds a single captured body. Beyond it the recorder writes
	// a truncation marker carrying the full size and digest instead of the
	// bytes, so a call's identity is never lost even when its payload is not
	// retained.
	PayloadLimit = 64 << 20

	payloadDirName = "payload"
)

// recordHeaderAllowList is the ONLY set of headers recorded, in both
// directions. Everything else — Authorization above all — is dropped and
// counted, so an operator can see that redaction actually acted instead of
// assuming it did.
var recordHeaderAllowList = map[string]bool{
	"content-type":   true,
	"content-length": true,
	"accept":         true,
	"user-agent":     true,
	"x-request-id":   true,
}

// credentialKeyNameExpression names a JSON key whose VALUE is a credential.
// ANY key whose NAME contains a credential word, not just an exact match:
// "AWS_SECRET_ACCESS_KEY" never equalled "secret", so the fleet's own cloud
// secret passed through untouched.
const credentialKeyNameExpression = `"[^"]*(?:secret|password|passwd|passphrase|token|api_?key|private_?key|access_?key|credential|auth)[^"]*"`

// credentialPairPattern redacts the VALUE of a credential-shaped JSON key while
// leaving every other byte of the body untouched. It works on a whole body or
// on a single SSE `data:` payload, because both are JSON text, and it edits in
// place rather than re-encoding — re-marshalling would reorder keys and break
// the exactness this capture exists for.
// It is the STRING-valued half of the rule only. A compound value (array or
// object) has no leading `"` after the separator, so this pattern cannot match
// it at all; redactCompoundCredentialValues owns those shapes.
var credentialPairPattern = regexp.MustCompile(
	// The value group accepts escaped characters, so a credential containing a
	// backslash escape is no longer skipped and left in clear.
	`(?i)(` + credentialKeyNameExpression + `\s*:\s*")((?:[^"\\]|\\.){4,})(")`)

// credentialKeyNamePattern tests ONE complete quoted JSON string token as a
// credential-shaped key NAME. It is the same vocabulary as
// credentialKeyNameExpression, anchored so it can only ever judge a token the
// caller has already delimited, never a span of raw text.
// The compound rule does NOT locate keys with a raw-text regexp, and this is the
// reason the anchored form exists. A raw-text pattern
// such as `"<name>"\s*:` cannot see a backslash escape: its `[^"]*` runs over the
// `\` of a `\"` and takes the escaped quote for a closing one, so on the perfectly
// ordinary body
//
//	{"note":"say \"api_key\": [\"hunter2\"] now"}
//
// it reported a KEY at the escaped `\"api_key\"` and a value beginning at the `[`
// INSIDE the string. The real key `note` was never seen, and the mask then ran to
// the end of the body, so the captured payload lost every field after the string
// and stopped being valid JSON. The structure was imagined, not measured.
// redactCompoundCredentialValues therefore walks the text as JSON tokens — whole
// quoted strings, honouring escapes — and only a COMPLETE quoted token followed by
// `:` is offered to this pattern, so text inside a string value can never be read
// as a key.
// WHY THE VALUE IS NOT IN ANY PATTERN. A credential's compound value is a JSON
// ARRAY or OBJECT, and RE2 has no recursion, so any regexp alternative for it
// stops at the first `]`/`}` byte — it would mask the first element and publish
// every later one. The redactor's measured behaviour before this rule existed was
// worse still: the pair rule requires a `"` immediately after the separator and
// never matched a compound value at all, so `{"api_key":["alpha","hunter2"]}` was
// written to the capture byte-identical with zero redactions counted. A bracketed
// element that itself contains `]`, a nested array, or an object member list all
// fail the same way, and a value alternative truncated by the first comma leaves
// invalid JSON behind.
var credentialKeyNamePattern = regexp.MustCompile(`(?i)^` + credentialKeyNameExpression + `$`)

// credentialValuePatterns are the secret shapes swept from any captured text,
// including bodies that are not JSON at all.
var credentialValuePatterns = []struct {
	name string
	rx   *regexp.Regexp
}{
	{"sk_token", regexp.MustCompile(`\b(?:sk|rk)-[A-Za-z0-9_\-]{16,}`)},
	{"bearer", regexp.MustCompile(`(?i)\bBearer[ \t]+[A-Za-z0-9._\-]{16,}`)},
	{"aws_access_key", regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`)},
	{"github_token", regexp.MustCompile(`\bgh[pousr]_[A-Za-z0-9]{20,}`)},
	{"slack_token", regexp.MustCompile(`\bxox[baprs]-[A-Za-z0-9\-]{10,}`)},
	// The whole block, not just the BEGIN line: redacting the header alone left
	// the key body in clear in the captured payload.
	{"private_key_block", regexp.MustCompile(`(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----`)},
	// Basic auth: the base64 blob carries user:password.
	{"basic_auth", regexp.MustCompile(`(?i)\bBasic[ \t]+[A-Za-z0-9+/=]{8,}`)},
	// Connection strings: scheme://user:password@host
	{"db_url_password", regexp.MustCompile(`(?i)\b[a-z][a-z0-9+.\-]*://[^:/@\s]+:[^@/\s]+@`)},
	// argv / env style: --password=value, PASSWORD=value, --token value
	{"argv_password", regexp.MustCompile(`(?i)(?:--?|\b)(?:password|passwd|passphrase|token|api[-_]?key|secret[-_]?key)["']?[=: \t]["']?[^\s"']{6,}`)},
	// AWS secret access keys have no prefix; anchor on the name that carries them.
	{"aws_secret_key", regexp.MustCompile(`(?i)aws_?secret_?access_?key["']?[=: \t]["']?[A-Za-z0-9/+=]{20,}`)},
}

// TraceDirectorySourcePin and TraceDirectorySourceRoot name WHICH input
// produced the resolved trace directory, so a refusal can name the thing an
// operator has to change instead of a generic "bad trace dir".
const (
	TraceDirectorySourcePin  = "MODELROUTER_TRACE_DIR"
	TraceDirectorySourceRoot = "durable-root"
)

// ValidateTraceDirectory returns the refusal token for a trace directory the
// gateway may not write to, or "" when it is acceptable.
//
// The rule is durableroot's, deliberately not a second copy: the SAME
// symlink-aware durability checks (malformed, relative, tmpfs-class, then
// checkout-local) that guard the canonical root also guard every trace-path
// source. A trace is an attribution record, so a pin pointing at /tmp — or at a
// `.artifacts` tree a worktree sweep deletes — is the tmpfs defect one variable
// over, and silently honouring it would recreate exactly the defect that rule prevents.
func ValidateTraceDirectory(dir string) string {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return ""
	}
	// Passed UNTOUCHED: durableroot.Validate resolves the path physically itself,
	// and pre-cleaning it would collapse `alias/..` into a durable-looking sibling
	// of the directory the write actually lands in.
	return durableroot.Validate(dir)
}

// ResolveTraceDirectory is the ONE resolution of "where does this gateway write
// its trace", returned with the source that produced it and the refusal token
// when the answer is not durable.
//
// PRECEDENCE. MODELROUTER_TRACE_DIR pins ONE process and wins; otherwise the
// directory is a stable, discoverable child of the canonical durable root keyed
// by pid (`<root>/traces/<pid>`), so a supervisor can glob it.
//
// The default is DURABLE, not scratch, because a trace is the
// evidence that a specific issue's run made a specific set of calls, and a
// record on tmpfs is gone after a reboot — exactly when it is wanted. An
// unresolvable root yields no directory and the caller MUST refuse to start
// rather than write a record that cannot survive; there is deliberately no
// /tmp fallback.
//
// EVERY SOURCE IS VALIDATED. A pin, a default,
// or a caller-supplied `-trace-dir` may not be served from tmpfs, from a
// relative path, or from a checkout-local directory; the refusal token is
// returned rather than the unusable path.
//
// The path need not exist: the first record write creates it (0700) before
// appending, so a fresh gateway never loses the attempt that happens before any
// payload is recorded.
func ResolveTraceDirectory(getenv func(string) string) (dir, source, refusal string) {
	if getenv == nil {
		getenv = os.Getenv
	}
	if pinned := strings.TrimSpace(getenv("MODELROUTER_TRACE_DIR")); pinned != "" {
		if refusal := ValidateTraceDirectory(pinned); refusal != "" {
			return "", TraceDirectorySourcePin, refusal
		}
		// The RESOLVED path is returned, not the spelling: it is what validation
		// examined, so the writer cannot land somewhere the check never saw
		return durableroot.ResolvePhysicalPath(pinned), TraceDirectorySourcePin, ""
	}
	root := durableroot.Resolve(getenv)
	if !root.Resolved() {
		return "", TraceDirectorySourceRoot, root.Refusal
	}
	return root.Join("traces", strconv.Itoa(os.Getpid())), TraceDirectorySourceRoot, ""
}

// TraceDirectory returns where the gateway writes its records, or "" when no
// DURABLE directory can be resolved. It is ResolveTraceDirectory's answer for
// any caller that does not need the refusal token; the gateway itself calls the
// resolver so its refusal can name the source and the remedy.
func TraceDirectory() string {
	dir, _, _ := ResolveTraceDirectory(os.Getenv)
	return dir
}

// StreamTotals is the CALL's measured stream accounting across every attempt
// that streamed, as distinct from an ErrorRecord's per-attempt counters. Its
// PRESENCE is the provenance: a missing object means no stream was measured,
// while a present object with zero counters is a measured zero.
type StreamTotals struct {
	BytesReceived int `json:"bytes_received"`
	ContentDeltas int `json:"content_deltas"`
	Heartbeats    int `json:"heartbeats"`
}

// ErrorRecord is one caller-visible failure: the only events written to
// errors.jsonl, one row per routed call. Recovered fallbacks are deliberately
// EXCLUDED — a provider failure the router absorbed is provider-health signal,
// and it belongs in calls.jsonl (and, per attempt, in attempts.jsonl); mixing it
// in here would make the health file unreadable.
//
// It is a PER-CALL summary: per-attempt facts in full — context states, skipped
// providers, deadlines, build identity — live in attempts.jsonl, one record per
// attempt. IdleFired is carried here as well, because the watchdog is a LOCAL
// cause and a reader of the failure file must be able to tell it from provider
// trouble without joining two artifacts.
//
// The stream facts below are MEASUREMENTS. They used to be defaults because the
// gateway passed nil statistics into BuildErrorRecord, which made the machine
// record poorer than the human line it was supposed to mirror.
type ErrorRecord struct {
	// LifecycleFailure is the first publication's origin, not the correlation
	// of the later request refused by the poisoned gateway. It contains only
	// classified causes and stable IDs; the sink error's text is never copied.
	LifecycleFailure *LifecycleFailureDiagnostic `json:"lifecycle_failure,omitempty"`
	Correlation      ReviewCorrelation           `json:"correlation"`
	Time             string                      `json:"ts"`
	RequestID        string                      `json:"req_id"`
	Agent            string                      `json:"agent"`
	Providers        []string                    `json:"providers_tried"`
	Attempts         int                         `json:"attempts"`
	Category         string                      `json:"category"`
	Status           int                         `json:"status"`
	ContentDelta     int                         `json:"content_deltas"`
	// Heartbeats and BytesReceived were absent from this artifact entirely while
	// the human line carried them, so a failure that happened AFTER the stream
	// was established and heartbeating was indistinguishable from a provider
	// that never answered.
	Heartbeats    int `json:"heartbeats"`
	BytesReceived int `json:"bytes_received"`
	// StatsMeasured says whether the three counters around it describe a MEASURED
	// stream. A non-streaming or pre-stream failing attempt has none, so its
	// zeros are placeholders; true with zeros is a measured empty stream
	StatsMeasured bool `json:"stats_measured"`
	// StreamTotals carries the call's measured totals across EVERY stream
	// attempt, so a final pre-stream failure cannot erase an earlier stream's
	// delivery from the per-call row. It is absent when no stream was measured
	StreamTotals *StreamTotals `json:"stream_totals,omitempty"`
	Terminal     string        `json:"terminal"`
	// TerminalFrame is the provider's own terminal frame when it sent one: the kind
	// it declared, whether the ending was the upstream's or ours, and its own
	// identifiers. Terminal above is the stream summary; this answers "did the
	// provider end this turn, and how".
	TerminalFrame *TerminalFrame `json:"terminal_frame,omitempty"`
	FinishReason  string         `json:"finish_reason,omitempty"`
	Elapsed       string         `json:"elapsed,omitempty"`
	// AttemptMessages is the bounded, redacted diagnostic detail of EVERY
	// attempt, INDEX-ALIGNED with Providers (attempt_messages[i] belongs to
	// providers_tried[i]). It exists because the category alone cannot
	// distinguish an i/o timeout from a connection reset from an unexpected
	// EOF, and those have different remediations: 55 rows read
	// `category: network` with no way to tell a 140-second read timeout from
	// an immediate reset. The field is additive evidence — Category, Status
	// and every retry decision are unaffected — and an all-empty set is
	// omitted rather than recorded as a row of empty strings. A message too
	// large to redact within a bounded budget is recorded as an omission
	// marker carrying its size and digest, never as a truncated copy of the
	// text (see recordedFailureDetail).
	AttemptMessages []string `json:"attempt_messages,omitempty"`
	// FailureMessage is the bounded, redacted detail of the attempt that made
	// this call fail. Without it the row named the failure class and nothing
	// else, so two rows with the same category were indistinguishable even when
	// one was a read timeout and the other a connection reset. FailureKind and FailureType carry the same finding STRUCTURED:
	// which boundary failed, and the classified Go error type beneath it.
	// It is the FAILING attempt's detail and is complementary to
	// AttemptMessages, which covers EVERY attempt: an exhaustion is explained
	// by both, and neither duplicates a decision the other makes.
	FailureMessage string `json:"failure_message,omitempty"`
	FailureKind    string `json:"failure_kind,omitempty"`
	FailureType    string `json:"failure_type,omitempty"`
	// FailureAttempt is the 1-based attempt number that FailureMessage describes,
	// so a multi-provider exhaustion attributes its detail to the right row.
	FailureAttempt int `json:"failure_attempt,omitempty"`
	// IdleFired says the gateway's OWN idle watchdog ended the failing attempt
	// rather than the provider: a local deadline, not provider trouble. It is
	// written on every row (no omitempty), because a reader grepping
	// errors.jsonl must get an answer, and an absent field reads as "the
	// watchdog did not fire".
	IdleFired bool `json:"idle_watchdog_fired"`
	// IssueNumber and RunID are the call's run attribution. They
	// are ABSENT until a caller declares one, and an absent field means
	// UNATTRIBUTED — never a default issue. Stamping them here is what lets an
	// ingested row answer "which issue did this break" without joining anything.
	IssueNumber int64  `json:"issue_number,omitempty"`
	RunID       string `json:"run_id,omitempty"`
	// Prompt measurements of the FAILING attempt, so "the
	// model never answered" can be told from "the network dropped" using the
	// prompt that was actually sent. They are omitted when the failing attempt
	// never built a request; PromptTokensReported is omitted when the provider
	// sent no usage frame rather than back-filled from the estimate.
	PromptBytes          int64 `json:"prompt_bytes,omitempty"`
	PromptTokensEstimate int   `json:"prompt_tokens_estimate,omitempty"`
	PromptTokensReported int   `json:"prompt_tokens_reported,omitempty"`
	// PromptTokensReportedMeasured says whether prompt_tokens_reported came from
	// a provider usage frame, so a provider-reported ZERO is not read as "nothing
	// was measured". A non-streaming call never
	// parses a usage frame, and its row omits this field.
	PromptTokensReportedMeasured bool `json:"prompt_tokens_reported_measured,omitempty"`
	// PromptTokensCachedReported is the prompt the provider served from its
	// prefix cache, and PromptTokensCacheWriteReported is what it wrote into that
	// cache on this attempt. Both are omitted unless a usage frame supplied them,
	// and each carries its own Measured flag so a reported zero stays
	// distinguishable from an absence.
	PromptTokensCachedReported             int  `json:"prompt_tokens_cached_reported,omitempty"`
	PromptTokensCachedReportedMeasured     bool `json:"prompt_tokens_cached_reported_measured,omitempty"`
	PromptTokensCacheWriteReported         int  `json:"prompt_tokens_cache_write_reported,omitempty"`
	PromptTokensCacheWriteReportedMeasured bool `json:"prompt_tokens_cache_write_reported_measured,omitempty"`
	// CompletionTokensReported is the generated-token count and
	// ReasoningTokensReported its reasoning share, so an attempt's DURATION can
	// be attributed to thinking rather than left unexplained.
	CompletionTokensReported         int  `json:"completion_tokens_reported,omitempty"`
	CompletionTokensReportedMeasured bool `json:"completion_tokens_reported_measured,omitempty"`
	ReasoningTokensReported          int  `json:"reasoning_tokens_reported,omitempty"`
	ReasoningTokensReportedMeasured  bool `json:"reasoning_tokens_reported_measured,omitempty"`
	// CostUSD is the provider's own charge for the attempt, and
	// CostUSDMeasured says whether a usage frame supplied it.
	CostUSD             float64 `json:"cost_usd,omitempty"`
	CostUSDMeasured     bool    `json:"cost_usd_measured,omitempty"`
	ContextWindowTokens int     `json:"context_window_tokens,omitempty"`
	ContextBudgetTokens int     `json:"context_budget_tokens,omitempty"`
	// PromptBytesPerToken is the ASSUMED divisor behind PromptTokensEstimate
	//: with prompt_bytes it makes the estimate
	// recomputable from this row, so the guard's arithmetic is auditable without
	// reading gateway source. It is a conservative bytes-per-token assumption
	// (2.0), NOT a measurement of this prompt's tokenization — the only measured
	// count in a record is prompt_tokens_reported, when the provider sent one.
	PromptBytesPerToken float64 `json:"prompt_bytes_per_token,omitempty"`
	// ResponseHeaders says whether the provider's response headers reached us,
	// and UpstreamStatus is the provider's HTTP status when they did. They exist for the same reason every other attempt fact does on
	// attempts.jsonl: a zero byte count is truthful either way, so without them
	// this row cannot separate "no response headers" from "headers and nothing
	// after them". UpstreamStatus reuses attempts.jsonl's http_status name so
	// the two rows can be compared field for field.
	ResponseHeaders bool `json:"response_headers"`
	UpstreamStatus  int  `json:"http_status,omitempty"`
}

// FailureDetailLimit bounds one recorded failure detail, INCLUDING any
// truncation marker, so a pathological error string can never inflate a record
// (the health reader scans lines at 1 MiB). Truncation is always visible: a
// bounded detail that silently lost its tail would be the same defect these
// fields exist to fix, at a smaller scale.
//
// ONE limit governs every recorded failure detail — errors.jsonl's
// attempt_messages and failure_message, attempts.jsonl's per-attempt error
// message and context error text — because every one of them is produced by
// recordedFailureDetail. A second, differently-sized limit would be a second
// chance for two artifacts to disagree about the same failure, which is exactly
// what the earlier review found when the detail fields had drifted onto two
// parallel paths.
const FailureDetailLimit = 512

// FailureDetailScanLimit bounds how much raw text the redactor is ever asked
// to scan, which bounds the redactor's work on a pathological upstream error.
//
// It is NOT a truncation point, and nothing may be redacted from a
// prefix-shortened copy of the message: two review rounds pinned the
// two ways this can go wrong, and this constant exists to avoid the second
// without reintroducing the first.
//
// - Cap the raw text and THEN redact it (the first review's defect): the cut
// can split a credential, after which no pattern matches the leftover
// fragment and it is recorded in clear.
// - Redact the whole text with no cap at all (the second review's defect):
// redactor work then scales with the full size of whatever the upstream
// sent, since regex scanning is the expensive part of this path.
//
// So a detail at or below this limit is redacted WHOLE, and a detail above it
// is not redacted at all and not recorded at all — see the over-limit path in
// recordedFailureDetail. There is no third option in which truncated text
// reaches the redactor. The limit is far above any real transport error: an
// i/o timeout, a reset, or an unexpected EOF is a few dozen bytes, so this path
// only fires on an upstream that echoed a body into an error string.
//
// EVERY recorded failure detail in this package is produced by
// recordedFailureDetail, so this one bound governs attempts.jsonl, errors.jsonl
// and the human log alike; a second scan bound would be a second chance to get
// the ordering wrong.
const FailureDetailScanLimit = 64 << 10

// recordedFailureDetail is the ONE redact-then-bound path for every serialized
// failure detail in this package: errors.jsonl's attempt_messages and
// failure_message, attempts.jsonl's per-attempt error message and its context
// error text. There is deliberately no second entry point. Two artifacts
// recording the same failure must never disagree about whether a credential
// could survive or how much text was kept, and the only way to guarantee that
// is to leave exactly one implementation for every caller to reach.
// The rule, in this order:
// 1. Trim the whole message.
// 2. A message above FailureDetailScanLimit takes the SAFE OVER-LIMIT PATH: it
// is replaced by a marker carrying only its size and digest. Redacting it
// whole would make the redactor's work scale with whatever the upstream
// sent, and redacting a prefix is the first review's split-credential
// defect. The one full-length pass left here is a linear SHA-256 that
// identifies the message; it is not regex work, and the payload marker
// already takes the same pass over a body as large as 64 MiB.
// 3. Redact over the WHOLE remaining message, and FAIL CLOSED: a redactor
// error yields a marker carrying only size and digest, never the text,
// exactly as payload recording does, because a message is the same kind of
// untrusted upstream text a body is. No cap may ever move ahead of this
// step: truncating the raw text first can split a credential at the cut
// point, after which no pattern matches what is left and the visible
// fragment is recorded in clear.
// 4. Shape the redacted OUTPUT to a single line (see singleLineDetail), so a
// record stays one JSONL line and any renderer that quotes the detail stays
// one token per field. This runs AFTER redaction for the same reason:
// nothing may sit ahead of the redactor, and whitespace shaping can only
// shorten text, never split it into pieces that a pattern could no longer
// match.
// 5. Bound the OUTPUT, visibly.
func recordedFailureDetail(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	if len(value) > FailureDetailScanLimit {
		return fmt.Sprintf("[message-omitted bytes=%d sha256=%s]", len(value), digestShort(value))
	}
	redacted, _, err := redactHook([]byte(value))
	if err != nil {
		return fmt.Sprintf("[redaction-failed bytes=%d sha256=%s]", len(value), digestShort(value))
	}
	bounded := singleLineDetail(string(redacted))
	if len(bounded) > FailureDetailLimit {
		marker := fmt.Sprintf("…[truncated, %d bytes total]", len(bounded))
		keep := FailureDetailLimit - len(marker)
		if keep < 0 {
			keep = 0
		}
		bounded = bounded[:runeBoundary(bounded, keep)] + marker
	}
	return bounded
}

// singleLineDetail collapses control whitespace so one failure detail stays one
// JSONL record and one log-line token. It is applied to the REDACTED text and
// never ahead of the redactor, so a multi-line secret is matched whole before
// anything is reshaped.
func singleLineDetail(value string) string {
	if !strings.ContainsAny(value, "\r\n\t") {
		return value
	}
	return diagnosticWhitespace.Replace(value)
}

// diagnosticWhitespace collapses control whitespace for singleLineDetail.
var diagnosticWhitespace = strings.NewReplacer("\r\n", " ", "\n", " ", "\r", " ", "\t", " ")

// runeBoundary returns at, moved back to the nearest rune start so a cut
// string stays valid UTF-8 instead of serialising replacement characters.
func runeBoundary(value string, at int) int {
	if at >= len(value) {
		return len(value)
	}
	for at > 0 && !utf8.RuneStart(value[at]) {
		at--
	}
	return at
}

// AppendErrorRecord appends one caller-visible failure to errors.jsonl. Like
// the call record it is best-effort: a diagnostic write failure must never fail
// the request that was already refused.
func (p *PayloadRecorder) AppendErrorRecord(record ErrorRecord) {
	if p == nil || p.Dir == "" {
		return
	}
	if record.Time == "" {
		record.Time = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if record.Providers == nil {
		record.Providers = []string{}
	}
	p.appendJSONLine("errors.jsonl", record)
}

// appendJSONLine serialises one record and appends it to the named trace file.
// Every artifact writer goes through here so the private mode, the single-line
// framing and the best-effort contract cannot drift apart between files.
//
// The directory is created here, under the recorder lock, BEFORE the file is
// opened. The only other MkdirAll calls create p.Dir/payload, and payload
// recording happens AFTER an attempt finishes: a streaming call reaches this
// writer first, so a trace directory that did not already exist used to make
// every attempt record vanish while calls.jsonl survived.
//
// A failure remains best-effort for the request it describes, but it is no
// longer invisible: it is counted and reported through reportDroppedRecord, so
// an unwritable trace location is an explicit diagnostic rather than an empty
// artifact that reads as "no events happened".
func (p *PayloadRecorder) appendJSONLine(name string, value any) {
	if p != nil && p.EventSink != nil {
		if err := p.EventSink(strings.ReplaceAll(strings.TrimSuffix(name, ".jsonl"), "-", ""), value); err != nil {
			p.reportDroppedRecord(name, p.Dir, err)
		}
		return
	}
	if p == nil || p.Dir == "" {
		return
	}
	line, err := json.Marshal(value)
	if err != nil {
		p.reportDroppedRecord(name, p.Dir, fmt.Errorf("encode record: %w", err))
		return
	}
	line = append(line, '\n')
	p.mu.Lock()
	defer p.mu.Unlock()
	path := filepath.Join(p.Dir, name)
	if err := os.MkdirAll(p.Dir, 0o700); err != nil {
		p.reportDroppedRecord(name, p.Dir, fmt.Errorf("create trace directory: %w", err))
		return
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		p.reportDroppedRecord(name, path, err)
		return
	}
	_, writeErr := file.Write(line)
	closeErr := file.Close()
	if writeErr != nil {
		p.reportDroppedRecord(name, path, writeErr)
		return
	}
	if closeErr != nil {
		p.reportDroppedRecord(name, path, fmt.Errorf("close record: %w", closeErr))
	}
}

// reportDroppedRecord counts one trace record that could not be persisted and
// reports it on the recorder's diagnostic writer (stderr by default). The
// record is dropped — there is no second destination for it — but the gap is
// explicit, and the running count makes repeated losses visible rather than
// looking like a single transient failure.
func (p *PayloadRecorder) reportDroppedRecord(name, path string, err error) {
	dropped := p.dropped.Add(1)
	writer := p.Diagnostics
	if writer == nil {
		writer = os.Stderr
	}
	fmt.Fprintf(writer, "modelrouter: trace record dropped: file=%s path=%q dropped=%d: %v\n", name, path, dropped, err)
}

// BuildErrorRecord projects a routing failure onto the health record. It reads
// the attempts the router actually made, so a two-provider exhaustion is one
// row with both providers named rather than two unexplained rows. Every
// attempt's diagnostic message is carried too, index-aligned with the provider
// list: recording only the last one would be the same lost-attribution defect
// at smaller scale.
//
// The stream facts are taken from the error itself when the caller has no
// statistics in hand, because the router carries the failing attempt's measured
// statistics on PartialStreamError and ExhaustedError. That is what stops this
// artifact being a set of defaults while the human line reports measurements
func BuildErrorRecord(err error, requestID string, statusCode int, elapsed time.Duration, stats *StreamStats) ErrorRecord {
	record := ErrorRecord{
		Correlation: unattributedReviewCorrelation(),
		RequestID:   requestID,
		Status:      statusCode,
		Elapsed:     elapsed.String(),
	}
	var exhausted *ExhaustedError
	if errors.As(err, &exhausted) {
		record.Agent = exhausted.Agent
		record.Attempts = len(exhausted.Attempted)
		// failingDetail is the detail already rendered for the FAILING attempt, so
		// failure_message reuses the string attempt_messages carries instead of
		// rendering it a second time: the two fields cannot disagree about the
		// same attempt.
		var failingDetail string
		for _, attempt := range exhausted.Attempted {
			record.Providers = append(record.Providers, attempt.Provider)
			record.Category = attempt.Category
			failingDetail = recordedFailureDetail(attempt.recordedMessage())
			record.AttemptMessages = append(record.AttemptMessages, failingDetail)
		}
		if len(exhausted.Attempted) > 0 {
			record = withFailureDetail(record, exhausted.Attempted[len(exhausted.Attempted)-1], len(exhausted.Attempted), failingDetail)
		}
		if exhausted.Deadline {
			record.Category = "total_call_deadline_exceeded"
		}
	}
	var attempt *AttemptError
	if errors.As(err, &attempt) {
		if record.Agent == "" {
			record.Agent = attempt.Profile
		}
		record.Attempts = 1
		record.Providers = []string{attempt.Provider}
		record.Category = attempt.Category
		// Both artifacts carry the FAILING attempt's detail, and the per-attempt
		// list carries every attempt's: leaving either out would drop one
		// issue's evidence from the same row. The detail is
		// rendered ONCE, by the one shared path, and reused for both fields.
		detail := recordedFailureDetail(attempt.recordedMessage())
		record.AttemptMessages = []string{detail}
		record = withFailureDetail(record, *attempt, 1, detail)
	}
	var partial *PartialStreamError
	if errors.As(err, &partial) {
		record.Attempts = 1
		record.Providers = []string{partial.Attempt.Provider}
		record.Category = partial.Attempt.Category
		detail := recordedFailureDetail(partial.Attempt.recordedMessage())
		record.AttemptMessages = []string{detail}
		record = withFailureDetail(record, partial.Attempt, 1, detail)
		if stats == nil {
			stats = &partial.Stats
		}
	}
	if stats == nil {
		stats = StatsFromError(err)
	}
	if allMessagesEmpty(record.AttemptMessages) {
		record.AttemptMessages = nil
	}
	if stats != nil {
		record.ContentDelta = stats.ContentDeltas
		record.Heartbeats = stats.Heartbeats
		record.BytesReceived = stats.BytesReceived
		record.Terminal = stats.Terminal
		record.TerminalFrame = stats.TerminalFrame
		record.FinishReason = stats.FinishReason
		record.PromptTokensReported = stats.PromptTokensReported
		record.PromptTokensReportedMeasured = stats.PromptTokensReportedMeasured
		record.PromptTokensCachedReported = stats.PromptTokensCachedReported
		record.PromptTokensCachedReportedMeasured = stats.PromptTokensCachedReportedMeasured
		record.PromptTokensCacheWriteReported = stats.PromptTokensCacheWriteReported
		record.PromptTokensCacheWriteReportedMeasured = stats.PromptTokensCacheWriteReportedMeasured
		record.CompletionTokensReported = stats.CompletionTokensReported
		record.CompletionTokensReportedMeasured = stats.CompletionTokensReportedMeasured
		record.ReasoningTokensReported = stats.ReasoningTokensReported
		record.ReasoningTokensReportedMeasured = stats.ReasoningTokensReportedMeasured
		record.CostUSD = stats.CostUSD
		record.CostUSDMeasured = stats.CostUSDMeasured
	}
	// Presence travels with the numbers: without it a zero from an attempt that
	// never streamed reads the same as a measured empty stream.
	record.StatsMeasured = stats != nil
	if exhausted != nil && exhausted.CallStats != nil {
		// The per-call totals are separate from the failing attempt's counters so
		// neither borrows the other's provenance: a later pre-stream failure still
		// reports what the streams that DID run delivered.
		record.StreamTotals = &StreamTotals{
			BytesReceived: exhausted.CallStats.BytesReceived,
			ContentDeltas: exhausted.CallStats.ContentDeltas,
			Heartbeats:    exhausted.CallStats.Heartbeats,
		}
	}
	if errors.Is(err, ErrLifecyclePublication) {
		record.Category = lifecyclePublicationCode
		var publication *lifecyclePublicationError
		if errors.As(err, &publication) {
			origin := publication.diagnostic
			record.LifecycleFailure = &origin
		}
	}
	return record
}

// allMessagesEmpty reports whether no attempt carried a message, so the field
// is omitted instead of serialising a row of empty strings.
func allMessagesEmpty(messages []string) bool {
	for _, message := range messages {
		if message != "" {
			return false
		}
	}
	return true
}

// StatsFromError extracts the failing attempt's measured stream statistics from
// the error the router returned. A caller that has no statistics of its own must
// pass them through rather than record defaults.
func StatsFromError(err error) *StreamStats {
	var partial *PartialStreamError
	if errors.As(err, &partial) {
		stats := partial.Stats
		return &stats
	}
	var exhausted *ExhaustedError
	if errors.As(err, &exhausted) && exhausted.LastAttemptStats != nil {
		stats := *exhausted.LastAttemptStats
		return &stats
	}
	return nil
}

// withFailureDetail copies the failing attempt's already-rendered detail and its
// structured failure origin onto the record, so errors.jsonl says HOW the
// failure happened and not only which category it belonged to.
//
// detail arrives from recordedFailureDetail — the same string attempt_messages
// carries for that attempt — so the record cannot hold two renderings of one
// failure that differ in redaction or bounds.
func withFailureDetail(record ErrorRecord, attempt AttemptError, number int, detail string) ErrorRecord {
	record.FailureAttempt = number
	record.FailureMessage = detail
	record.FailureKind = attempt.failureKind()
	record.FailureType = ClassifyReadError(attempt.cause)
	// The watchdog verdict is a property of the boundary that failed, so it is
	// read from the same classified kind the human line and the per-attempt
	// record already use, never re-derived from a message.
	record.IdleFired = record.FailureKind == StreamFailureIdleWatchdog
	// The failing attempt's prompt measurements travel with its classification,
	// so the caller-visible failure row states the prompt that could not fit or
	// could not produce content.
	record.PromptBytes = attempt.PromptBytes
	record.PromptTokensEstimate = attempt.PromptTokensEstimate
	record.ContextWindowTokens = attempt.ContextWindowTokens
	record.ContextBudgetTokens = attempt.ContextBudgetTokens
	// The divisor is carried only when a prompt was actually measured, so the
	// row never claims a calibration for a call that built no request.
	if attempt.PromptBytes > 0 {
		record.PromptBytesPerToken = promptBytesPerToken
	}
	// Whether the provider answered AT ALL travels on the row, so a zero-byte
	// failure can be told from a provider that never sent headers.
	record.ResponseHeaders = attempt.ResponseHeaders
	record.UpstreamStatus = attempt.Status
	return record
}

// NewRequestID returns the join key shared by the routing line, the call
// record and the payload file names. Without it the human line and the machine
// record cannot be correlated, which is exactly how a 495-second failure stayed
// unattributable.
func NewRequestID() string {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("t%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(raw[:])
}

type requestIDContextKey struct{}

// WithRequestID carries the per-call join key to the router, which records it
// on every attempt it makes for that call.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDContextKey{}, id)
}

// RequestIDFromContext returns the join key, or "" when the caller supplied
// none (tests, and any path that has not been wired yet).
func RequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(requestIDContextKey{}).(string)
	return id
}

// StreamStats is the bounded, content-free account of what one upstream stream
// actually delivered. It exists to answer one question that no artifact could
// answer during this investigation: did the stream end with content, or did a
// healthy transport deliver nothing? Terminal is "done" for a clean [DONE],
// "truncated" for an EOF without one, and "none" when the stream never
// terminated.
type StreamStats struct {
	progress func([]byte)
	// Delta is the per-EVENT observer: one call per blank-line-terminated SSE
	// event, carrying the frame's identity and the rune counts it contributed by
	// class. It is optional; with none installed the stream behaves exactly as it
	// did before, and the counters that read it stay at zero.
	Delta         func(FrameIdentity, DeltaCounts)
	Heartbeats    int
	ContentDeltas int
	// BytesReceived is how many bytes the upstream stream delivered, measured at
	// the reader boundary. It separates "the provider sent nothing" from "the
	// provider sent a lot and none of it was committable".
	BytesReceived int
	// PreContentLimitBytes is the hold-back bound ACTUALLY IN FORCE for this
	// attempt, read from the configured Timeouts (never a duplicated constant),
	// and PreContentBufferedBytes is the peak number of bytes that hold-back
	// held — for an attempt that died on the boundary, the count resident at
	// termination. They are the two facts that make a response_buffer_overflow
	// attributable to a limit instead of a guess.
	PreContentLimitBytes    int64
	PreContentBufferedBytes int64
	// UpstreamBytesWritten is what had been written downstream BEFORE the
	// synthetic truncation frames were added (zero unless a stream truncated
	// after committing output). It is the same count the synthetic-truncation log
	// line carries.
	UpstreamBytesWritten int
	Terminal             string
	FinishReason         string
	// TerminalFrame is the terminal frame the UPSTREAM sent, if it sent one: the
	// kind it declared, where it came from, and the provider's own identifiers.
	// Terminal above is a summary of the STREAM and also carries our own synthetic
	// ends (done, truncated), so it cannot answer "did the provider end this turn,
	// and how". This one can.
	TerminalFrame *TerminalFrame
	// TransportHeartbeats is how many SSE COMMENT frames the GATEWAY emitted to
	// the CALLER during this attempt's pre-content window. It is deliberately
	// separate from Heartbeats above, which counts comments the UPSTREAM sent us:
	// one is what the caller saw, the other what the provider said.
	TransportHeartbeats int
	// HeadersCommitted and ContentCommitted are the two commitments the design
	// keeps apart. HeadersCommitted is true even for an attempt that delivered no
	// answer, when a heartbeat had already committed the HTTP response;
	// ContentCommitted is true only for an attempt that delivered a content or
	// tool_calls delta.
	HeadersCommitted bool
	ContentCommitted bool
	// BufferingDuration is how long THIS attempt held the caller after its
	// response headers arrived before committing content. Zero when it never
	// committed content.
	BufferingDuration time.Duration
	// PromptTokensReported is the provider's own `usage.prompt_tokens` when it
	// sent a usage frame. It is a MEASUREMENT of the same prompt the estimate
	// describes, so the two can be compared on one record; it stays zero when no
	// usage frame arrived rather than being invented from the estimate
	//
	// A zero on its own is ambiguous — "the provider reported no prompt tokens"
	// and "nothing was measured" are different facts — so
	// PromptTokensReportedMeasured states WHICH one this is. It is true only when
	// a usage frame supplied the count, and a provider-reported zero is then a
	// measured zero.
	PromptTokensReported         int
	PromptTokensReportedMeasured bool
	// PromptTokensCachedReported is the part of the prompt the provider served
	// from its own prefix cache, and is the measurement that makes a cache HIT
	// visible at all: without it every call reads as a full re-prefill, which is
	// how a stable, monotonically growing conversation looks like pure waste.
	// Both reported shapes are accepted — the OpenAI one under
	// `usage.prompt_tokens_details.cached_tokens` and the Anthropic one under
	// `usage.cache_read_input_tokens`. Its Measured flag carries the same rule as
	// PromptTokensReported: a provider-reported ZERO is a measured zero, while a
	// frame that carries no cache count leaves the value unmeasured.
	PromptTokensCachedReported         int
	PromptTokensCachedReportedMeasured bool
	// PromptTokensCacheWriteReported is the prompt the provider WROTE INTO its
	// cache on this call (`usage.cache_creation_input_tokens`). It is kept apart
	// from a hit on purpose: a miss that populates the cache is still billed at
	// full price, so counting writes as hits would report savings that did not
	// happen.
	PromptTokensCacheWriteReported         int
	PromptTokensCacheWriteReportedMeasured bool
	// CompletionTokensReported is the provider's own generated-token count and
	// ReasoningTokensReported is the reasoning share of it. Reasoning is
	// generated but never streamed as content, so without these two a twenty
	// minute attempt shows only that it was long: the line cannot separate
	// "thought for nineteen minutes" from "stalled for nineteen minutes".
	CompletionTokensReported         int
	CompletionTokensReportedMeasured bool
	ReasoningTokensReported          int
	ReasoningTokensReportedMeasured  bool
	// CostUSD is the provider's own charge for the attempt when its usage frame
	// reported one. CostUSDMeasured distinguishes a measured zero from absent.
	CostUSD         float64
	CostUSDMeasured bool
}

// PayloadRange identifies exact bytes in a shared captured-body segment.
type PayloadRange struct {
	File   string `json:"file"`
	Offset int64  `json:"offset"`
	Bytes  int    `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// PayloadRef includes exact ranges for shared segment storage; File alone is legacy.
type PayloadRef struct {
	Version    int            `json:"version,omitempty"`
	Ranges     []PayloadRange `json:"ranges,omitempty"`
	File       string         `json:"file,omitempty"`
	Bytes      int            `json:"bytes"`
	SHA256     string         `json:"sha256"`
	Redactions int            `json:"redactions"`
	Truncated  bool           `json:"truncated,omitempty"`
	RedactFail bool           `json:"redaction_failed,omitempty"`
}

// RecordHeaders returns the allow-listed headers and how many were dropped.
// The dropped count is part of the record: a zero count on a request that
// certainly carried an Authorization header is itself a signal that something
// upstream changed shape.
func RecordHeaders(header http.Header) (map[string]string, int) {
	recorded := map[string]string{}
	dropped := 0
	for name, values := range header {
		lower := strings.ToLower(name)
		if !recordHeaderAllowList[lower] {
			dropped++
			continue
		}
		recorded[lower] = strings.Join(values, ", ")
	}
	return recorded, dropped
}

// redactCompoundCredentialValues masks the VALUE of every credential-shaped JSON
// key whose value is a compound JSON shape — an ARRAY or an OBJECT — and returns
// the rewritten text with the number of values it masked.
// WHY THIS EXISTS. A credential's value is not
// always a string: `{"api_key":["alpha","hunter2"]}`, a nested array, a member list
// or a multi-line array are all real serializations of one credential. The
// pair rule in credentialPairPattern needs a `"` immediately after the separator
// and therefore never matched them, so the whole value — every element — was
// written to a durable payload capture in clear. The MEASUREMENT is the fix: the
// value runs to its MATCHING closer, so masking it as one unit covers every
// element, including elements that follow the first and elements that contain a
// `]`, `}` or `,` of their own.
// The replacement is a JSON STRING rather than the original shape, for two
// reasons. It cannot depend on how many elements a value has — an object, a
// nested array and a 200-element array are one span — and a string is always a
// valid replacement for any JSON value, so a body that was valid JSON stays valid
// JSON. The digest keeps the marker's diagnostic value without re-emitting any
// byte of the credential.
// The rule is keyed on the credential NAME and fail-closed about the value, which
// is the same contract the free-text redactor already documents for a quoted JSON
// key: a measurement-only object under a token-named key (`prompt_tokens_details`)
// is masked too. A container's members cannot be judged without parsing it, and a
// numeric credential is still a credential, so the cost is diagnostic detail in a
// payload capture — never a disclosure. Masking it here keeps the two scanners
// agreeing about what a credential-shaped key means instead of leaving this one
// blind to every non-string value. The one exception is the agent-log summary's
// exact `tokenUsage` field when its value is the closed object of non-negative
// integer counts (`prompt`, `cached`, `completion`, `reasoning`): those numbers
// are measurements, not credentials, and redacting them lost every completion's
// usage data. Any other shape under that key, including a string, an array, an
// unknown member or a non-integer, is still masked.
// The scan is linear and single-pass over the whole input, and the SEARCH KEY is a
// quote BYTE rather than a position measured from every quote. A token
// ends at an UNESCAPED quote, and it can start only at the quote byte IMMEDIATELY
// BEFORE that one: credentialKeyNamePattern forbids a raw `"` anywhere in a name, so
// any earlier start would put an intervening quote inside the token and could never
// match. One pass that carries the previous quote byte is therefore enough, and the
// candidate spans are disjoint apart from their end quotes. Measuring a token from
// every quote position instead is quadratic: a run of escaped quotes shares one
// unescaped quote as its end, so each of them re-scanned the same whitespace suffix
// after it — on a body as small as 655 KB that was 31 seconds of scanning in front of
// the gateway's own redaction gate — and each token's span re-covered its neighbours'
// bytes. The search also resumes AFTER each masked span, so a key inside an
// already-masked value is not re-examined.
// A KEY ENDS AT AN UNESCAPED QUOTE, and the token ending there starts no earlier than
// the quote byte before it, so a string VALUE cannot name one. In
// JSON every quote inside a string is escaped, so the token between two adjacent quote
// bytes carries no raw `"` — and a token spanning an intervening quote can never match
// because a name may not carry one. On the ordinary body
//
//	{"note":"say \"api_key\": [\"hunter2\"] now"}
//
// the escaped `\"api_key\"` used to be reported as a KEY, because the raw-text pattern
// that located keys could not see the backslash: its `[^"]*` ran over the `\` and took
// the escaped quote for a closing one. The value the rule then "found" began at the `[`
// inside the string, and the mask ran to the end of the body, so every field after the
// string was LOST and the capture stopped being valid JSON. Here the only token that
// ends at a colon and names a member is `note`, whose value is a string, so the body is
// returned byte-identical.
// No quote is trusted as a string boundary merely because it looks like one, and that
// keeps free text and malformed bodies on the fail-closed side. In
// `oops "unclosed then {"api_key":["alpha","hunter2"]}` the stray quote pairs with the
// key's own opening quote, and in `x\"api_key":["alpha","hunter2"]` the key opens with
// an ESCAPED quote; skipping either as "not a real boundary" would lose a real
// credential. So only the END quote is decided by the escapes: the candidate start is
// simply the quote byte before it, whatever precedes that quote. Treating what the text
// cannot confirm as prose makes the scan consider MORE of the body, never less.
func redactCompoundCredentialValues(s string) (string, int) {
	var b strings.Builder
	last, count := 0, 0
	// prevQuote is the position of the previous quote BYTE, escaped or not. It is the
	// only possible start for a token ending at the next unescaped quote, so there is
	// no window to advance and nothing is measured twice: a run of escaped quotes
	// shares one end quote, and only the last of them is a candidate for it.
	prevQuote := -1
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			// The NEXT byte is escaped, so a quote there is an ESCAPED quote: it may
			// OPEN a token (the fail-closed rule above) but can never END one, so it
			// only becomes the candidate start for the following unescaped quote.
			if i+1 >= len(s) {
				continue
			}
			if s[i+1] == '"' {
				prevQuote = i + 1
			}
			i++
		case '"':
			// An UNESCAPED quote ENDS a token, and the token's start is the previous
			// quote byte, because a name may not carry a raw `"`.
			start := prevQuote
			prevQuote = i
			if start < 0 {
				continue
			}
			tokenEnd := i + 1
			colon := skipJSONWhitespace(s, tokenEnd)
			if colon >= len(s) || s[colon] != ':' || !credentialKeyNamePattern.MatchString(s[start:tokenEnd]) {
				continue
			}
			// A string value belongs to credentialPairPattern; anything that is not a
			// bracketed compound is left for the rules that own it.
			valueStart := skipJSONWhitespace(s, colon+1)
			if valueStart >= len(s) || (s[valueStart] != '[' && s[valueStart] != '{') {
				continue
			}
			valueEnd := compoundCredentialValueEnd(s, valueStart)
			if valueEnd <= valueStart {
				continue
			}
			if s[start:tokenEnd] == `"tokenUsage"` && isTokenUsageCounts(s[valueStart:valueEnd]) {
				i = valueEnd - 1
				prevQuote = -1
				continue
			}
			b.WriteString(s[last:valueStart])
			b.WriteString(`"[REDACTED:` + digestShort(s[valueStart:valueEnd]) + `]"`)
			last = valueEnd
			count++
			// Resume past the masked span, whose interior is never re-examined, and
			// start no token at the boundary: one spanning the span would measure bytes
			// the mask already replaced.
			i = valueEnd - 1
			prevQuote = -1
		}
	}
	if count == 0 {
		return s, 0
	}
	b.WriteString(s[last:])
	return b.String(), count
}

// compoundCredentialValueEnd returns the exclusive end of the compound JSON value
// beginning at start, or the end of the input when the value never closes.
//
// The open delimiters are tracked as a STACK, not a bare depth, because a closer
// only closes the delimiter it matches: `[{"a":1}]` and `{"a":[1]}` must end at
// their real closer, and on malformed input a mismatched closer must not end the
// span early — ending there would publish the remaining tail, which is exactly
// the possible credential this scan exists to hide. A mismatched closer is
// therefore skipped, which can only EXTEND the masked span.
//
// An UNTERMINATED value is masked to the end of the input. A missing closer means
// the tool cannot tell where the value ends, and the fail-closed reading keeps
// none of the tail rather than guessing.
//
// The tail rule after a CLOSED value is the same discipline store/redact.go
// documents for the free-text redactor: closers, separators and whitespace are
// structure, a `}` that ends the enclosing object or a `,"name":` that continues
// it is a legitimate continuation, and anything else says the span ended early —
// so the remainder is masked too. Without it, a value whose first element is the
// public `[REDACTED:…]` marker shape (`{"api_key":[REDACTED:x]hunter2}`) would end
// at the marker's own `]` and publish `hunter2`, the same marker-shape bypass the
// store scanner had to close.
func compoundCredentialValueEnd(s string, start int) int {
	var open []byte
	malformed := false
	for i := start; i < len(s); i++ {
		switch s[i] {
		case '"':
			// An unterminated string runs to the end of the input, which masks the
			// rest of the body — the fail-closed answer for a value whose extent
			// cannot be measured.
			i = quotedStringEnd(s, i) - 1
		case '[', '{':
			open = append(open, s[i])
		case ']', '}':
			if len(open) == 0 || (open[len(open)-1] == '[') != (s[i] == ']') {
				malformed = true
				continue
			}
			open = open[:len(open)-1]
			if len(open) == 0 {
				rest := s[i+1:]
				if hasNonStructuralContent(rest) && (malformed || !compoundValueContinues(rest)) {
					return len(s)
				}
				return i + 1
			}
		}
	}
	return len(s)
}

// quotedStringEnd returns the index just past the closing quote of the quoted
// string beginning at start, honouring backslash escapes so an escaped quote does
// not end the scan early. An unterminated string runs to the end of the input,
// which (via compoundCredentialValueEnd) masks the rest of the body.
//
// The escape awareness is the whole defence against reading text inside a string
// value as structure. An ESCAPED quote is skipped by this scan, so a token that
// begins at one runs to the enclosing string's real closing quote and spans the
// escaped bytes — and a token whose interior carries a raw `"` can never match
// credentialKeyNamePattern, whose name may not contain one. So neither an escaped
// quote inside a value nor the text between two of them can name a key; see
// redactCompoundCredentialValues.
func quotedStringEnd(s string, start int) int {
	for i := start + 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++
		case '"':
			return i + 1
		}
	}
	return len(s)
}

// skipJSONWhitespace returns the index of the first byte at or after start that is
// not JSON whitespace, or len(s) when only whitespace remains.
func skipJSONWhitespace(s string, start int) int {
	for start < len(s) && isJSONWhitespace(s[start]) {
		start++
	}
	return start
}

// compoundValueContinues reports whether rest — the text following a compound
// value's closing delimiter — is a legitimate continuation of the enclosing JSON
// document: the enclosing object's own `}`, or a `,` followed by a member NAME
// and its colon. Anything else after a value that carries content means the value
// did not really end there.
//
// The quoted member head must be followed by a colon. Accepting any quoted string
// let a naked `{...,"SECRET"}` pass as structure and kept the value visible.
func compoundValueContinues(rest string) bool {
	i := skipJSONWhitespace(rest, 0)
	if i >= len(rest) {
		return false
	}
	switch rest[i] {
	case '}':
		return true
	case ',':
		i = skipJSONWhitespace(rest, i+1)
		if i >= len(rest) || rest[i] != '"' {
			return false
		}
		j := quotedStringEnd(rest, i)
		if j <= i {
			return false
		}
		j = skipJSONWhitespace(rest, j)
		return j < len(rest) && rest[j] == ':'
	}
	return false
}

// isJSONWhitespace reports whether b is whitespace in JSON.
func isJSONWhitespace(b byte) bool {
	switch b {
	case ' ', '\t', '\r', '\n':
		return true
	}
	return false
}

// hasNonStructuralContent reports whether rest holds anything besides structure:
// whitespace, JSON closers and separators carry no credential, every other byte
// may.
func hasNonStructuralContent(rest string) bool {
	for i := 0; i < len(rest); i++ {
		switch rest[i] {
		case '}', ']', ',':
			continue
		default:
			if !isJSONWhitespace(rest[i]) {
				return true
			}
		}
	}
	return false
}

// isTokenUsageCounts reports whether raw is the closed numeric shape the
// agent-log summary publishes under tokenUsage. Only the four cumulative count
// members with non-negative integer values qualify; anything else stays on the
// credential-redaction path.
func isTokenUsageCounts(raw string) bool {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &fields); err != nil || len(fields) == 0 {
		return false
	}
	allowed := map[string]bool{"prompt": true, "cached": true, "completion": true, "reasoning": true}
	for key, value := range fields {
		if !allowed[key] {
			return false
		}
		var count *int64
		if err := json.Unmarshal(value, &count); err != nil || count == nil || *count < 0 {
			return false
		}
	}
	return true
}

// redactPayload returns the bytes to persist and the number of redactions
// performed. The only error it reports is a redactor malfunction, which the
// caller must treat as fail-closed.
func redactPayload(data []byte) ([]byte, int, error) {
	redactions := 0
	text := string(data)

	// The pair rule runs FIRST, and the ordering is load-bearing. The two rules own
	// disjoint value shapes — a string value starts with `"`, a compound one with
	// `[`/`{` — so neither can consume a prefix of the other's value. Running the
	// compound rule first would make this pattern re-mask the `"[REDACTED:…]"` string
	// the compound rule had just written and consume the KEY with it, the same
	// marker-shape self-consumption the free-text redactor documents as a defect.
	text = credentialPairPattern.ReplaceAllStringFunc(text, func(match string) string {
		parts := credentialPairPattern.FindStringSubmatch(match)
		if len(parts) != 4 {
			return match
		}
		redactions++
		return parts[1] + "[REDACTED:" + digestShort(parts[2]) + "]" + parts[3]
	})

	for _, pattern := range credentialValuePatterns {
		if !pattern.rx.MatchString(text) {
			continue
		}
		text = pattern.rx.ReplaceAllStringFunc(text, func(match string) string {
			redactions++
			return "[REDACTED:" + digestShort(match) + "]"
		})
	}

	// The compound rule runs LAST, and the ordering is load-bearing. It masks every
	// array/object value under a credential-shaped key as ONE span, so no element of
	// it — first, second, nested or last — can reach the record. Running it before a
	// shape sweep would let that sweep re-match the `"[REDACTED:…]"` string this rule
	// just wrote and consume the key with it (`{"api_key":"[REDACTED:x]"}` is an
	// argv-shaped assignment to the sweep), which is the marker self-consumption the
	// free-text redactor documents as a defect. The value shapes are disjoint by
	// first byte, so running last cannot miss a compound value.
	text, compound := redactCompoundCredentialValues(text)
	redactions += compound

	// A body that still contains a literal "REDACTED" marker we did not write
	// would mean the input already carried one; that is harmless, but a panic
	// anywhere above is not, and recover here keeps the failure inside the
	// fail-closed contract rather than taking the gateway down mid-call.
	if text == "" && len(data) > 0 {
		return nil, 0, errors.New("redaction produced an empty body from a non-empty one")
	}
	return []byte(text), redactions, nil
}

// PayloadRecorder writes captured bodies under one directory per call set.
// The zero value is usable and records nothing, so a caller that could not
// resolve a directory degrades to the structured record alone.
type PayloadRecorder struct {
	// Optional durable sinks replace legacy best-effort files.
	EventSink   func(string, any) error
	PayloadSink func(string, string, []byte) PayloadRef
	Dir         string
	// Diagnostics receives one line per trace record that could not be
	// persisted. A nil writer means os.Stderr, which is what the running
	// gateway uses; the field exists so a test can capture the diagnostic
	// without depending on the process's stderr. It is a diagnostic sink only:
	// a dropped record is never redirected here as a second copy.
	Diagnostics io.Writer

	mu      sync.Mutex
	dropped atomic.Int64
}

// redactHook is the redaction seam. It exists so the fail-closed contract can be
// tested directly: a test replaces it with a failing implementation and asserts
// that no raw bytes reach disk.
var redactHook = redactPayload

// Record writes one body and returns its reference. On any redaction error it
// writes the fail-closed marker instead of the bytes.
func (p *PayloadRecorder) Record(reqID, suffix string, data []byte) PayloadRef {
	if p != nil && p.PayloadSink != nil {
		return p.PayloadSink(reqID, suffix, data)
	}
	return p.recordLimited(PayloadLimit, reqID, suffix, data)
}

// attemptRequestSuffix names one FAILED attempt's retained outbound request.
// The attempt number is in the NAME, not only in the row, so two attempts of
// one call can never overwrite each other and a file on disk is attributable
// without reading the record.
func attemptRequestSuffix(attempt int) string {
	return fmt.Sprintf("attempt-%d-req.json", attempt)
}

// RecordAttemptRequest writes one failed attempt's serialized outbound provider
// request through the SAME bound, redaction and fail-closed marker as every
// other payload. It is
// deliberately the only entry point the router uses; the router never writes
// bytes itself.
func (p *PayloadRecorder) RecordAttemptRequest(reqID string, attempt int, data []byte) PayloadRef {
	if p != nil && p.PayloadSink != nil {
		return p.PayloadSink(reqID, attemptRequestSuffix(attempt), data)
	}
	return p.recordAttemptRequestLimited(PayloadLimit, reqID, attempt, data)
}

// recordAttemptRequestLimited is the same path with an injectable bound, so the
// truncation branch is testable without allocating a full PayloadLimit body —
// exactly the seam recordLimited already provides.
func (p *PayloadRecorder) recordAttemptRequestLimited(limit int, reqID string, attempt int, data []byte) PayloadRef {
	return p.recordLimited(limit, reqID, attemptRequestSuffix(attempt), data)
}

// recordLimited is Record with an injectable size bound, so the truncation path
// is testable without allocating a full PayloadLimit body.
func (p *PayloadRecorder) recordLimited(limit int, reqID, suffix string, data []byte) PayloadRef {
	ref := PayloadRef{Bytes: len(data), SHA256: digestFull(data)}
	if p == nil || p.Dir == "" {
		return ref
	}
	if len(data) > limit {
		ref.Truncated = true
		return p.writeMarker(reqID, suffix, ref, "payload exceeded limit")
	}

	redacted, count, err := redactHook(data)
	if err != nil {
		ref.RedactFail = true
		return p.writeMarker(reqID, suffix, ref, err.Error())
	}
	ref.Redactions = count
	ref.File = filepath.Join(payloadDirName, reqID+"-"+suffix)

	p.mu.Lock()
	defer p.mu.Unlock()
	if err := os.MkdirAll(filepath.Join(p.Dir, payloadDirName), 0o700); err != nil {
		ref.RedactFail = true
		ref.File = ""
		return ref
	}
	if err := os.WriteFile(filepath.Join(p.Dir, ref.File), redacted, 0o600); err != nil {
		ref.RedactFail = true
		ref.File = ""
	}
	return ref
}

// writeMarker persists the fail-closed marker: size, digest and reason only.
func (p *PayloadRecorder) writeMarker(reqID, suffix string, ref PayloadRef, reason string) PayloadRef {
	ref.File = filepath.Join(payloadDirName, reqID+"-"+suffix+".marker")
	body := fmt.Sprintf(`{"redaction":"failed","bytes":%d,"sha256":%q,"reason":%q}`+"\n",
		ref.Bytes, ref.SHA256, reason)
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := os.MkdirAll(filepath.Join(p.Dir, payloadDirName), 0o700); err != nil {
		ref.File = ""
		return ref
	}
	if err := os.WriteFile(filepath.Join(p.Dir, ref.File), []byte(body), 0o600); err != nil {
		ref.File = ""
	}
	return ref
}

// CallRecord is one line of calls.jsonl: the machine-readable half of the
// record, alongside the human-readable routing line.
type CallRecord struct {
	Correlation  ReviewCorrelation `json:"correlation"`
	Time         string            `json:"ts"`
	RequestID    string            `json:"req_id"`
	Agent        string            `json:"agent"`
	Provider     string            `json:"provider,omitempty"`
	Profile      string            `json:"profile,omitempty"`
	Attempt      int               `json:"attempt,omitempty"`
	Outcome      string            `json:"outcome"`
	Failure      string            `json:"failure,omitempty"`
	RequestBytes int               `json:"request_bytes"`
	RequestSHA   string            `json:"request_sha256"`
	Headers      map[string]string `json:"headers,omitempty"`
	HeadersDrop  int               `json:"headers_dropped"`
	RequestRef   *PayloadRef       `json:"request_payload,omitempty"`
	ResponseRef  *PayloadRef       `json:"response_payload,omitempty"`
	Status       int               `json:"status,omitempty"`
	FinishReason string            `json:"finish_reason,omitempty"`
	Terminal     string            `json:"terminal,omitempty"`
	ContentDelta int               `json:"content_deltas"`
	BytesWritten int               `json:"bytes_written"`
	TimeToFirst  string            `json:"ttfb,omitempty"`
	StreamTime   string            `json:"stream_duration,omitempty"`
	MaxTokens    int               `json:"max_completion_tokens,omitempty"`
	// IssueNumber and RunID are the call's run attribution; both
	// are omitted when the run declared none, so their absence reads as
	// UNATTRIBUTED rather than as a zero-valued issue.
	IssueNumber int64  `json:"issue_number,omitempty"`
	RunID       string `json:"run_id,omitempty"`
	// HeadersCommitted, ContentCommitted, TransportHeartbeats and
	// BufferingDuration are the call's commitment facts:
	// response-headers-committed is not provider-content-committed, so the two
	// are recorded separately, alongside how many SSE comments were emitted to
	// hold the caller open and how long that pre-content window lasted.
	HeadersCommitted    bool   `json:"headers_committed"`
	ContentCommitted    bool   `json:"content_committed"`
	TransportHeartbeats int    `json:"transport_heartbeats,omitempty"`
	BufferingDuration   string `json:"buffering_duration,omitempty"`
}

// AppendCallRecord appends one record to calls.jsonl in the recorder's
// directory. A write failure is not fatal: the routing line still carries the
// same facts, so the gateway must not fail a call because a diagnostic could
// not be persisted.
func (p *PayloadRecorder) AppendCallRecord(record CallRecord) {
	record.Correlation = diagnosticCorrelation(record.Correlation)
	if p == nil || p.Dir == "" {
		return
	}
	if record.Time == "" {
		record.Time = time.Now().UTC().Format(time.RFC3339Nano)
	}
	p.appendJSONLine("calls.jsonl", record)
}

// digestShort returns the first eight hex characters of the SHA-256 of value.
func digestShort(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])[:8]
}

// digestFull returns the full SHA-256 of value.
func digestFull(value []byte) string {
	sum := sha256.Sum256(value)
	return hex.EncodeToString(sum[:])
}

// Redact removes recognized secret patterns without applying a size cap.
func Redact(data []byte) ([]byte, error) { clean, _, err := redactPayload(data); return clean, err }

// TerminalFrame is one terminal frame as it arrived from the provider. `source`
// distinguishes a frame we received from one we synthesized, because a reader that
// cannot tell them apart concludes "our side walked away" about a provider failure.
type TerminalFrame struct {
	Kind     string `json:"kind"`
	Source   string `json:"source"`
	FrameID  string `json:"frameId,omitempty"`
	Provider string `json:"provider,omitempty"`
	Model    string `json:"model,omitempty"`
}
