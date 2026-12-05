// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

// attribution.go — WHO a gateway run was serving, recorded where the run dies.
//
// THE FAILURE THIS CLOSES. Ingesting this host's trace root on
// 2026-11-04 returned `total=54 502s=50 trace_dirs=3 unattributed=54`: fifty
// upstream 502s with timestamps, providers and elapsed times, and not one row
// answering "which issue did this break". A trace directory is keyed by the
// GATEWAY process, not by the run it serves — measured on this host, three of
// the directories served two different agents each — so an error row carries an
// agent and a request id but no issue identity. The review that died was
// findable only by hand-joining a session id against an artifact timestamp.
//
// WHAT IS RECORDED, AND WHY IT IS SHAPED THIS WAY.
//
// - attribution.jsonl, one line per (issue, work path, entry point, run) the
// gateway has served. Written BEFORE the first attributed request is
// dispatched, so a run that dies mid-call — the case where attribution
// matters most — has already left its trace reference behind. A launcher
// pre-writes that line before ANY request exists, so it carries no join key
// yet; the run's first attributed call appends ONE refinement line for the
// same run carrying first_request_id, and the readers keep the newest line
// per run. Without that refinement the pre-write would make the run's join
// key permanently unrecordable (review finding).
// - request-ids.jsonl, one line per request id the gateway ISSUES, written at
// issuance rather than at completion, so a call killed mid-flight still
// names its join key. Together the two files make the join from an ingested
// error row (trace_dir, req_id) to an issue an exact lookup.
//
// ATTRIBUTION IS EXPLICIT AND OPT-IN. A zero-value Attribution (no issue)
// records NOTHING: there is no default issue, no "unknown" placeholder and no
// inference from a path, an agent name or a timestamp. An entry point that does
// not know its issue leaves the run unattributed and says so, because a wrong
// attribution is worse than an absent one — it puts a failure in front of a
// reviewer who did not cause it.
//
// IDENTITY, NOT A NAME. Every record
// carries the PRODUCING process identity — pid, /proc start ticks and boot id —
// captured at write time. An agent name like `reviewer` is reused on
// every run; `pgrep -f` matched a probe's own shell on 2026-11-04 and reported a
// completed run as still running. A triple recorded by the producer cannot be
// re-derived incorrectly later, and reading it needs no process table. No
// attribution path here shells out to ps, pgrep or pkill.
package modelrouter

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// AttributionFileName is the per-run attribution record inside a trace
	// directory. JSON Lines, append-only: a gateway that serves several runs
	// writes one line per run rather than overwriting the previous one.
	AttributionFileName = "attribution.jsonl"
	// RequestIDFileName is the issuance log: one line per request id the
	// gateway minted, written BEFORE the call is dispatched.
	RequestIDFileName = "request-ids.jsonl"

	// attributionVersion is the record-format version. A reader that does not
	// know a version must skip the line rather than guess at its fields.
	attributionVersion = 1
)

// Attribution slots. A slot names a role in the record; which request header
// carries it is the launcher's choice, declared with --attribution-header. This
// package names no header itself, so a caller cannot drift from a second copy
// of its own vocabulary held here.
const (
	// AttributionSlotIssue is the issue number the call serves. REQUIRED for
	// any per-request attribution: the other slots are context for it.
	AttributionSlotIssue = "issue"
	// AttributionSlotEntryPoint is the entry point serving the issue
	// (run_pr_review, run_cross_check, docs-readiness, …).
	AttributionSlotEntryPoint = "entry-point"
	// AttributionSlotWorkPath is the caller's position in its own work hierarchy.
	AttributionSlotWorkPath = "work-path"
	// AttributionSlotRun is the caller's run/session id, when it has one.
	AttributionSlotRun = "run"
)

// AttributionHeaders maps each attribution slot to the request header that
// carries it. The empty mapping is the explicit "this gateway reads no
// per-request attribution" state: it will not guess a header name, and a call
// then carries only the launch-scoped attribution.
type AttributionHeaders struct {
	Issue      string
	EntryPoint string
	WorkPath   string
	Run        string
}

// Empty reports whether the launcher configured no header at all.
func (h AttributionHeaders) Empty() bool { return h == AttributionHeaders{} }

// headerToken is an RFC 9110 field-name: a token, which excludes the spaces and
// separators that would let one configured value smuggle in a second header.
var headerToken = regexp.MustCompile(`^[!#$%&'*+.^_` + "`" + `|~0-9A-Za-z-]+$`)

// reservedAttributionHeaders are the headers the gateway itself sets or reads,
// so none of them may also carry an attribution: configuring one would make the
// gateway overwrite or misread its own traffic.
var reservedAttributionHeaders = map[string]bool{
	"Authorization":            true,
	"Content-Type":             true,
	"Content-Length":           true,
	"Host":                     true,
	"X-Modelrouter-Request-Id": true,
	"X-Klipspringer-Call-Id":   true,
}

// ParseAttributionHeaders builds the slot-to-header mapping from "<slot>=<header>"
// pairs. All four slots must be declared together: a partial mapping leaves a
// slot silently unread, which is the failure this configuration exists to make
// impossible. No pairs is valid and means no per-request attribution is read.
func ParseAttributionHeaders(pairs []string) (AttributionHeaders, error) {
	var headers AttributionHeaders
	if len(pairs) == 0 {
		return headers, nil
	}
	slots := map[string]bool{}
	names := map[string]string{}
	for _, pair := range pairs {
		slot, name, found := strings.Cut(strings.TrimSpace(pair), "=")
		slot, name = strings.TrimSpace(slot), strings.TrimSpace(name)
		if !found || name == "" {
			return headers, fmt.Errorf("attribution header %q is not <slot>=<header>", pair)
		}
		assign := map[string]*string{
			AttributionSlotIssue:      &headers.Issue,
			AttributionSlotEntryPoint: &headers.EntryPoint,
			AttributionSlotWorkPath:   &headers.WorkPath,
			AttributionSlotRun:        &headers.Run,
		}
		field, known := assign[slot]
		if !known {
			return headers, fmt.Errorf("unknown attribution slot %q; expected %s, %s, %s or %s",
				slot, AttributionSlotIssue, AttributionSlotEntryPoint, AttributionSlotWorkPath, AttributionSlotRun)
		}
		if slots[slot] {
			return headers, fmt.Errorf("attribution slot %q declared twice", slot)
		}
		slots[slot] = true
		if !headerToken.MatchString(name) {
			return headers, fmt.Errorf("attribution header %q for slot %q is not a valid header name", name, slot)
		}
		canonical := http.CanonicalHeaderKey(name)
		if owner, taken := names[canonical]; taken {
			return headers, fmt.Errorf("attribution header %q would carry both %q and %q", canonical, owner, slot)
		}
		if reservedAttributionHeaders[canonical] {
			return headers, fmt.Errorf("attribution header %q is set by the gateway and cannot carry attribution", canonical)
		}
		names[canonical] = slot
		*field = canonical
	}
	if len(slots) != 4 {
		return headers, fmt.Errorf("attribution headers must declare all four slots (%s, %s, %s, %s); got %d",
			AttributionSlotIssue, AttributionSlotEntryPoint, AttributionSlotWorkPath, AttributionSlotRun, len(slots))
	}
	return headers, nil
}

// Common attribution entry-point names. Callers may supply other names without
// changing Blesbok; this vocabulary is intentionally open.
const (
	EntryPointRunPRReview   = "run_pr_review"
	EntryPointRunCrossCheck = "run_cross_check"
	EntryPointDocsReadiness = "docs-readiness"
)

// Where a record's attribution came from. It is part of the record because a
// launch-scoped attribution (one gateway, one run) and a request-scoped one
// (standing gateway, many runs) age differently: the first is true for the whole
// process, the second only for the request that declared it.
const (
	// AttributionSourceLauncher is a `-attribution-*` flag on the gateway.
	AttributionSourceLauncher = "launcher"
	// AttributionSourceRequest is a per-request attribution header.
	AttributionSourceRequest = "request"
)

// ErrAttributionEntryPointRequired is returned when an issue number is supplied
// without the entry point it belongs to. The pair is what makes a row useful:
// an issue alone still leaves "which entry point failed" unanswered, and the
// gateway refuses at startup rather than writing a half-attributed record.
var ErrAttributionEntryPointRequired = errors.New("attribution requires an entry point (run_pr_review, run_cross_check, docs-readiness, …); refusing to record a half-attributed trace")

// Attribution is the identity of the run a call belongs to. Its ZERO VALUE IS
// THE EXPLICIT "NOT ATTRIBUTED" STATE: IssueNumber <= 0 means no row is written.
type Attribution struct {
	IssueNumber int64  `json:"issue_number"`
	WorkPath    string `json:"work_path,omitempty"`
	EntryPoint  string `json:"entry_point"`
	RunID       string `json:"run_id,omitempty"`
}

// Known reports whether this attribution names an issue. Everything else is
// context, so this single test decides whether anything is recorded at all.
func (a Attribution) Known() bool { return a.IssueNumber > 0 }

// Normalized returns the attribution with its free-text fields trimmed and the
// entry point lower-cased, so `Run_PR_Review ` and `run_pr_review` are one
// entry point rather than two rows a reader has to reconcile.
func (a Attribution) Normalized() Attribution {
	a.WorkPath = strings.TrimSpace(a.WorkPath)
	a.EntryPoint = strings.ToLower(strings.TrimSpace(a.EntryPoint))
	a.RunID = strings.TrimSpace(a.RunID)
	return a
}

// Validate refuses an attribution that cannot produce a usable row. A negative
// issue number is a caller bug, not an unknown issue: unknown is 0.
func (a Attribution) Validate() error {
	if a.IssueNumber < 0 {
		return fmt.Errorf("issue number %d is not a valid GitHub issue number", a.IssueNumber)
	}
	if !a.Known() {
		return nil
	}
	if a.EntryPoint == "" {
		return ErrAttributionEntryPointRequired
	}
	return validateWorkPath(a.WorkPath)
}

// A work path is the caller's position in its own work hierarchy, for example
// "fleet-a/train-7/car-3". It is opaque provenance: recorded, compared and never
// interpreted here, so this gateway never learns what a level means. The bounds
// exist so a path cannot become a place to smuggle a payload or a traversal.
const (
	// WorkPathMaxLevels bounds how many levels a work path may name.
	WorkPathMaxLevels = 8
	// WorkPathMaxBytes bounds the whole work path, separators included.
	WorkPathMaxBytes = 512
)

// workPathLevel is one level: an identifier that cannot be empty, "." or "..".
var workPathLevel = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// validateWorkPath checks the caller's work path. An absent path is valid: the
// work path is optional provenance, unlike the issue and entry point pair that
// makes a row exist at all.
func validateWorkPath(path string) error {
	if path == "" {
		return nil
	}
	if len(path) > WorkPathMaxBytes {
		return fmt.Errorf("work path is %d bytes; the limit is %d", len(path), WorkPathMaxBytes)
	}
	levels := strings.Split(path, "/")
	if len(levels) > WorkPathMaxLevels {
		return fmt.Errorf("work path has %d levels; the limit is %d", len(levels), WorkPathMaxLevels)
	}
	for _, level := range levels {
		if !workPathLevel.MatchString(level) {
			return fmt.Errorf("work path level %q is not an identifier (letters, digits, dot, dash, underscore; 64 bytes at most)", level)
		}
	}
	return nil
}

// key is the dedupe identity of one run's attribution. Two calls in one run
// share it, so the file carries one line per run rather than one per call.
//
// A standing gateway serves run after run, and a request-scoped attribution
// that omits the run header names no run at all: its key would be identical
// for every distinct run the gateway serves, so the second run's first call
// would be swallowed as "already recorded" and its facts would never reach the
// file (review finding). WithRequestRunIdentity therefore gives such a call a
// run identity of its own BEFORE this key is computed; the empty run id this
// function can still see belongs to a LAUNCH-scoped attribution, where the run
// IS the process and the trace directory is per launch.
func (a Attribution) key() string {
	return fmt.Sprintf("%d|%s|%s|%s", a.IssueNumber, a.WorkPath, a.EntryPoint, a.RunID)
}

// WithRequestRunIdentity returns the attribution with a run identity that can
// never merge two distinct runs of a standing gateway. A request-scoped
// attribution that omits the run header names no run, so the call itself is
// the run: the request id the gateway is about to mint becomes the run id. A
// caller whose run makes several calls must send the run header; without it
// there is no evidence the calls belong together, and guessing would be worse
// than recording each call as its own run. A launcher-scoped attribution is
// already one process's run and is returned unchanged.
func (a Attribution) WithRequestRunIdentity(source, requestID string) Attribution {
	if source != AttributionSourceRequest || strings.TrimSpace(a.RunID) != "" {
		return a
	}
	a.RunID = strings.TrimSpace(requestID)
	return a
}

// ProducerIdentity is the process that WROTE the record — the same triple
// register_conductor requires (pid, /proc start ticks, boot id), so a recycled
// pid cannot be mistaken for the original process, and two runs of one agent are
// distinguishable from their records alone.
type ProducerIdentity struct {
	PID        int    `json:"pid"`
	StartTicks uint64 `json:"start_ticks"`
	BootID     string `json:"boot_id"`
}

// RunAttribution is one line of attribution.jsonl: the durable reference a
// dying run leaves behind.
type RunAttribution struct {
	Version     int    `json:"version"`
	TraceDir    string `json:"trace_dir"`
	IssueNumber int64  `json:"issue_number"`
	WorkPath    string `json:"work_path,omitempty"`
	EntryPoint  string `json:"entry_point"`
	RunID       string `json:"run_id,omitempty"`
	// Agent is the gateway role the run's calls resolved to. It is a LABEL,
	// never the identity: the producer triple below is the identity.
	Agent string `json:"agent,omitempty"`
	// Source says whether the launcher declared this run or a request did.
	Source string `json:"source"`
	// FirstRequestID is the join key of the call that caused this record to be
	// written, so the reference is traceable even before any call completes.
	FirstRequestID string           `json:"first_request_id,omitempty"`
	Producer       ProducerIdentity `json:"producer"`
	RecordedAt     string           `json:"recorded_at"`
}

// runKey is the dedupe identity of the run this record describes, spelled
// exactly as Attribution.key() spells it so a record written by one code path
// and refined by the other can never land in two identities. It is what lets a
// REFINEMENT (the same run, now with its first request id) supersede its
// pre-write instead of reading as a second run (review finding).
func (r RunAttribution) runKey() string {
	return Attribution{
		IssueNumber: r.IssueNumber,
		WorkPath:    strings.TrimSpace(r.WorkPath),
		EntryPoint:  strings.ToLower(strings.TrimSpace(r.EntryPoint)),
		RunID:       strings.TrimSpace(r.RunID),
	}.key()
}

// IssuedRequestID is one line of request-ids.jsonl: a request id the gateway
// minted, written at issuance.
type IssuedRequestID struct {
	Version     int    `json:"version"`
	RequestID   string `json:"req_id"`
	IssueNumber int64  `json:"issue_number"`
	WorkPath    string `json:"work_path,omitempty"`
	EntryPoint  string `json:"entry_point"`
	RunID       string `json:"run_id,omitempty"`
	Agent       string `json:"agent,omitempty"`
	// Producer is repeated on every request line on purpose: an error row is
	// joined to an issue through its request id ALONE, and that join must also
	// yield a process identity rather than a reused agent name.
	Producer ProducerIdentity `json:"producer"`
	IssuedAt string           `json:"issued_at"`
}

// ReadProducerIdentity reads the producing process's identity. procRoot is a
// test seam (production passes "/proc"); the default is "/proc" when empty. An
// error is returned rather than a zero identity: a record claiming pid 0 would
// be an identity that can never be verified.
func ReadProducerIdentity(procRoot string, pid int) (ProducerIdentity, error) {
	if procRoot == "" {
		procRoot = "/proc"
	}
	if pid <= 0 {
		return ProducerIdentity{}, fmt.Errorf("producer identity requires a positive pid, got %d", pid)
	}
	startTicks, err := readStartTicks(procRoot, pid)
	if err != nil {
		return ProducerIdentity{}, err
	}
	bootBytes, err := os.ReadFile(filepath.Join(procRoot, "sys", "kernel", "random", "boot_id"))
	if err != nil {
		return ProducerIdentity{}, fmt.Errorf("producer identity: read boot id: %w", err)
	}
	bootID := strings.TrimSpace(string(bootBytes))
	if bootID == "" {
		return ProducerIdentity{}, errors.New("producer identity: empty boot id")
	}
	return ProducerIdentity{PID: pid, StartTicks: startTicks, BootID: bootID}, nil
}

// readStartTicks returns field 22 of /proc/<pid>/stat. The comm field is
// parenthesised and may itself contain spaces or parentheses, so parsing starts
// AFTER the LAST ")" — a naive whitespace split shifts every later field when it
// does (measured: a process whose comm is "(NFSv4 callback)").
func readStartTicks(procRoot string, pid int) (uint64, error) {
	data, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "stat"))
	if err != nil {
		return 0, fmt.Errorf("producer identity: read /proc/%d/stat: %w", pid, err)
	}
	line := string(data)
	end := strings.LastIndex(line, ")")
	if end < 0 {
		return 0, fmt.Errorf("producer identity: malformed /proc/%d/stat", pid)
	}
	fields := strings.Fields(line[end+1:])
	// After the closing paren, field 3 (state) is fields[0], so starttime
	// (field 22) is fields[19].
	if len(fields) < 20 {
		return 0, fmt.Errorf("producer identity: short /proc/%d/stat (%d fields)", pid, len(fields))
	}
	ticks, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("producer identity: non-numeric starttime for pid %d: %w", pid, err)
	}
	return ticks, nil
}

// AttributionRecorder writes a run's attribution and its request ids into the
// trace directory. The zero value records nothing, so a caller that could not
// resolve a directory degrades to the structured record alone — the same
// posture PayloadRecorder takes.
type AttributionRecorder struct {
	EventSink func(string, any) error
	// Dir is the trace directory. Empty records nothing.
	Dir string
	// ProcRoot is the /proc tree used to capture the producing identity
	// (test seam; production leaves it empty for "/proc").
	ProcRoot string
	// PID is the producing process (test seam; production sets os.Getpid()).
	PID int
	// Now is the clock (test seam; production leaves it nil for time.Now).
	Now func() time.Time

	mu sync.Mutex
	// written maps one run's dedupe key to the first request id the run's newest
	// record carries. A present key with "" is the LAUNCHER'S PRE-WRITE: the run
	// reference exists but was written before any call existed, so the first
	// request is still allowed to REFINE that same run with its join key. A
	// present key with a value is a complete record and is never rewritten.
	written  map[string]string
	identity ProducerIdentity
	haveID   bool
}

// RecordAttribution writes one run-attribution line and returns the record. The
// boolean reports whether a line was written.
//
// A run gets ONE line, plus at most ONE refinement line, and the refinement is
// what makes the launcher's pre-write safe. The launcher writes the run
// reference BEFORE its listener exists, which is the only state in which a run
// that dies at startup is attributable — but no request exists yet, so that line
// cannot carry first_request_id. The first attributed call is the only event
// that can supply it. Treating the pre-written line as final therefore made the
// run's join key unrecordable forever (review finding); instead, a later call
// whose run key matches a record that has NO join key appends one refinement
// line carrying it, and the readers keep the newest line per run.
//
// A zero-value attribution — one that does not name an issue — returns
// (zero, false, nil): nothing is recorded and nothing is pretended.
func (r *AttributionRecorder) RecordAttribution(a Attribution, agent, source, firstRequestID string) (RunAttribution, bool, error) {
	a = a.Normalized()
	if !a.Known() {
		return RunAttribution{}, false, nil
	}
	if err := a.Validate(); err != nil {
		return RunAttribution{}, false, err
	}
	if r == nil || r.Dir == "" {
		return RunAttribution{}, false, nil
	}
	firstRequestID = strings.TrimSpace(firstRequestID)
	// A request-scoped attribution that omitted the run header must never be
	// written with an empty run id: its key would then be shared by every distinct
	// run the gateway serves, and the second run's first call would be swallowed as
	// "already recorded" (review finding). The call itself is the run, so its
	// request id becomes the run identity. A launcher-scoped attribution is one
	// process's run and keeps whatever run id it declared.
	a = a.WithRequestRunIdentity(source, firstRequestID)

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.written == nil {
		r.written = map[string]string{}
	}
	key := a.key()
	if recorded, present := r.written[key]; present {
		// Already recorded. The one thing that may still be missing is the join
		// key: a pre-written (launcher) record stays upgradeable EXACTLY once,
		// and a record that already carries one is final.
		if recorded != "" || firstRequestID == "" {
			return RunAttribution{}, false, nil
		}
	}
	identity, err := r.producerIdentityLocked()
	if err != nil {
		return RunAttribution{}, false, err
	}
	record := RunAttribution{
		Version:        attributionVersion,
		TraceDir:       r.Dir,
		IssueNumber:    a.IssueNumber,
		WorkPath:       a.WorkPath,
		EntryPoint:     a.EntryPoint,
		RunID:          a.RunID,
		Agent:          agent,
		Source:         source,
		FirstRequestID: firstRequestID,
		Producer:       identity,
		RecordedAt:     r.now().UTC().Format(time.RFC3339Nano),
	}
	if err := r.appendRecord(AttributionFileName, record); err != nil {
		return RunAttribution{}, false, err
	}
	r.written[key] = firstRequestID
	return record, true, nil
}

// RecordRequestID appends one issued request id. A zero-value attribution
// records nothing, exactly as RecordAttribution does: an unattributed request id
// cannot be joined to an issue, so recording it here would only imply it could.
func (r *AttributionRecorder) RecordRequestID(a Attribution, requestID, agent string) error {
	a = a.Normalized()
	if !a.Known() || strings.TrimSpace(requestID) == "" {
		return nil
	}
	if r == nil || r.Dir == "" {
		return nil
	}
	if err := a.Validate(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	identity, err := r.producerIdentityLocked()
	if err != nil {
		return err
	}
	record := IssuedRequestID{
		Version:     attributionVersion,
		RequestID:   requestID,
		IssueNumber: a.IssueNumber,
		WorkPath:    a.WorkPath,
		EntryPoint:  a.EntryPoint,
		RunID:       a.RunID,
		Agent:       agent,
		Producer:    identity,
		IssuedAt:    r.now().UTC().Format(time.RFC3339Nano),
	}
	return r.appendRecord(RequestIDFileName, record)
}

// producerIdentityLocked captures the identity once: it cannot change during a
// process's life, and a transient read failure must not produce two different
// identities for one run.
func (r *AttributionRecorder) producerIdentityLocked() (ProducerIdentity, error) {
	if r.haveID {
		return r.identity, nil
	}
	pid := r.PID
	if pid <= 0 {
		pid = os.Getpid()
	}
	identity, err := ReadProducerIdentity(r.ProcRoot, pid)
	if err != nil {
		return ProducerIdentity{}, err
	}
	r.identity = identity
	r.haveID = true
	return identity, nil
}

func (r *AttributionRecorder) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// appendJSONLine appends one marshalled record and flushes it to stable storage.
// The write is SYNCHRONOUS INCLUDING fsync on purpose: the whole point of this
// file is that a run which is killed a moment later still left its trace
// reference behind, which a buffered write would lose.
func appendJSONLine(dir, name string, record any) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("attribution: create trace directory %s: %w", dir, err)
	}
	line, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("attribution: marshal %s record: %w", name, err)
	}
	line = append(line, '\n')
	file, err := os.OpenFile(filepath.Join(dir, name), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("attribution: open %s: %w", name, err)
	}
	defer file.Close()
	if _, err := file.Write(line); err != nil {
		return fmt.Errorf("attribution: write %s: %w", name, err)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("attribution: sync %s: %w", name, err)
	}
	return nil
}

// ReadRunAttributions returns one record per run in a trace directory, in the
// order each run first appeared. A malformed line — including a partly-written
// trailing line while a gateway is still appending — is SKIPPED and counted
// rather than failing the read, and an absent directory is an empty result,
// never an error: a host whose gateway has not attributed anything yet has
// nothing to report, which is not a fault.
//
// A run may have TWO lines: the launcher's pre-write (no join key yet) and the
// refinement its first call appends (with one). The file is append-only, so the
// NEWEST line for a run supersedes the earlier one and this reader returns that
// one record — a refinement must never be counted as a second run.
func ReadRunAttributions(dir string) (records []RunAttribution, skipped int, err error) {
	lines, skipped, err := readJSONLines(dir, AttributionFileName)
	if err != nil {
		return nil, skipped, err
	}
	index := map[string]int{}
	for _, line := range lines {
		var record RunAttribution
		if err := json.Unmarshal(line, &record); err != nil {
			skipped++
			continue
		}
		if record.Version != attributionVersion || record.IssueNumber <= 0 {
			skipped++
			continue
		}
		if at, present := index[record.runKey()]; present {
			records[at] = record
			continue
		}
		index[record.runKey()] = len(records)
		records = append(records, record)
	}
	return records, skipped, nil
}

// ReadIssuedRequestIDs returns every request-id record in a trace directory,
// with the same tolerance ReadRunAttributions applies.
func ReadIssuedRequestIDs(dir string) (records []IssuedRequestID, skipped int, err error) {
	lines, skipped, err := readJSONLines(dir, RequestIDFileName)
	if err != nil {
		return nil, skipped, err
	}
	for _, line := range lines {
		var record IssuedRequestID
		if err := json.Unmarshal(line, &record); err != nil {
			skipped++
			continue
		}
		if record.Version != attributionVersion || strings.TrimSpace(record.RequestID) == "" || record.IssueNumber <= 0 {
			skipped++
			continue
		}
		records = append(records, record)
	}
	return records, skipped, nil
}

// readJSONLines reads one append-only JSON Lines file. A missing file is an
// empty result (not an error); an unreadable file IS an error, because silence
// there would look like "nothing was attributed" when the truth is unknown.
func readJSONLines(dir, name string) (lines [][]byte, skipped int, err error) {
	path := filepath.Join(dir, name)
	file, openErr := os.Open(path)
	if openErr != nil {
		if errors.Is(openErr, os.ErrNotExist) {
			return nil, 0, nil
		}
		return nil, 0, fmt.Errorf("attribution: read %s: %w", path, openErr)
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	// One record is small, but a caller-supplied run id or entry point is not
	// length-bounded; a larger buffer stops a long value from silently
	// truncating the line into a skipped one.
	scanner.Buffer(make([]byte, 0, 16*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		lines = append(lines, []byte(line))
	}
	if scanErr := scanner.Err(); scanErr != nil {
		return lines, skipped, fmt.Errorf("attribution: scan %s: %w", path, scanErr)
	}
	return lines, skipped, nil
}

// AttributionFromHeaders reads a caller's per-request attribution through the
// header names the launcher configured. A request that carries none returns the
// zero Attribution — the explicit "this caller does not know its issue" case —
// so the caller's own default (if any) applies and an unattributable call
// records nothing. An empty mapping reads nothing at all.
func AttributionFromHeaders(header http.Header, names AttributionHeaders) (Attribution, bool) {
	if names.Empty() {
		return Attribution{}, false
	}
	attribution := Attribution{
		WorkPath:   strings.TrimSpace(header.Get(names.WorkPath)),
		EntryPoint: strings.TrimSpace(header.Get(names.EntryPoint)),
		RunID:      strings.TrimSpace(header.Get(names.Run)),
	}
	rawIssue := strings.TrimSpace(header.Get(names.Issue))
	if rawIssue == "" {
		// Context without an issue cannot attribute anything. Report "headers
		// were present" so a caller can say so out loud, but keep the
		// attribution zero-valued: the issue is the only field that makes a row
		// mean something.
		return attribution, attribution != (Attribution{})
	}
	issue, err := strconv.ParseInt(rawIssue, 10, 64)
	if err != nil || issue <= 0 {
		return Attribution{}, true
	}
	attribution.IssueNumber = issue
	return attribution.Normalized(), true
}

func (r *AttributionRecorder) appendRecord(name string, value any) error {
	if r.EventSink != nil {
		return r.EventSink(strings.ReplaceAll(strings.TrimSuffix(name, ".jsonl"), "-", ""), value)
	}
	return appendJSONLine(r.Dir, name, value)
}
