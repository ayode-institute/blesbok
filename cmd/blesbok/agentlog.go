// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

// The agent log: what one agent INSTANCE did, published into the leaf of a
// Sassaby mount the launcher named.
//
// Three rules shape every line of this file.
//
//  1. Nothing here is inferred. The leaf, the issue, the instance, the step and
//     the pid are supplied at launch; this file never derives an address from a
//     project and an issue number.
//  2. A failure to publish is COUNTED, never fatal to inference (D8). A log that
//     can abort a model call is worse than a log with holes, so every write path
//     here increments logFailures and returns.
//  3. The counters are READS of the gateway's own progress registry, not a second
//     measurement. A row cannot disagree with /v1/progress because both sides
//     read one snapshot.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/ayode-institute/blesbok/modelrouter"
	"github.com/ayode-institute/blesbok/runstore"
	"github.com/ayode-institute/kudu"
)

const (
	// agentLogWindow is the delta-window cadence: one row per request per window.
	agentLogWindow = 5 * time.Second
	// agentLogTick is the liveness cadence. It is a CEILING: a state change emits
	// immediately, so a watchdog reading ._last never needs to wait for a tick.
	agentLogTick = 10 * time.Second
	// agentLogRenew is the Kudu claim-heartbeat cadence. It is independent of
	// the liveness tick so claim renewals do not contend on the agent-log state
	// document every 10 s.
	agentLogRenew = 30 * time.Second
	// agentLogDefaultIdleTimeout is the per-step silence after which the instance
	// is `idle` and its verdict `stalled`. It is a flag, and it has a default only
	// because a launch that omits it must still produce a verdict.
	// Raised from 20 minutes on 2026-12-14: a legitimate single tool call can run
	// longer than that. #8123's delivery sat inside one infrastructure check —
	// blue 35 minutes, then green — producing no agent turn, and the 20-minute
	// window declared the instance stalled three times after the BVT and both
	// checks had already passed. Hartebeest's own --idle-timeout still bounds
	// abandonment, so this is the reply-verdict window, not the route's budget.
	agentLogDefaultIdleTimeout = 90 * time.Minute
	// The storage-v2 local filenames are FIXED for readers: liveness is one
	// atomic object in -state-dir, and provider/summary rows are append-only
	// JSONL in -log-dir.
	livenessSnapshotName  = "liveness.json"
	providerTelemetryName = "provider.jsonl"
	summaryTelemetryName  = "summary.jsonl"
)

// ErrAgentLogClaim classifies a refused live claim, which is the one agent-log
// failure that refuses a launch instead of being counted.
var ErrAgentLogClaim = errors.New("agent-log: live claim refused")

// The deferred-identity declaration is the only transition that opens the
// gateway. Its refusals are classified so the launcher can tell a malformed
// identity from a process that is not its own from a conflict.
var (
	ErrAgentIdentity = errors.New("agent-log: agent identity refused")
	ErrAgentNotOwned = errors.New("agent-log: agent process is not a descendant of the launcher")
	ErrAgentConflict = errors.New("agent-log: agent identity already declared")
)

// agentLogOptions is the identity a launch declares. Every field is EXPLICIT: an
// empty leaf means agent-log mode is off, not that a leaf should be computed.
type agentLogOptions struct {
	leaf         string
	issue        int64
	issueRef     string
	instance     string
	step         string
	agent        string
	observer     bool
	pid          int
	parentPID    int
	controlToken string
	idleTimeout  time.Duration
	root         string // resolved Sassaby mount root
	readyFile    string // the launcher's readiness document, for external supervisors
	envNames     []string
	instructions string
	// The v2 storage layout. Each destination is independent: an absent flag
	// keeps that stream's legacy Sassaby append, so an old launch writes exactly
	// what it wrote before. storageRoot only declares the layout on the ready
	// row; it names no destination by itself.
	storageRoot string
	stateDir    string
	logDir      string
	// claim is the lock client. It is nil in production, where the gateway
	// opens the agent-log lock store; tests inject one over an in-memory backend.
	claim claimClient
}

// enabled reports whether this launch asked for an agent log.
func (o agentLogOptions) enabled() bool { return strings.TrimSpace(o.leaf) != "" }

// validate refuses an incomplete identity. It runs before the router exists, so
// a refused launch writes nothing at all.
func (o agentLogOptions) validate() error {
	if !o.enabled() {
		return nil
	}
	var missing []string
	if o.instance == "" {
		missing = append(missing, "-agent-instance")
	}
	if o.step == "" {
		missing = append(missing, "-agent-step")
	}
	if o.agent == "" {
		missing = append(missing, "-agent-role")
	}
	if o.pid <= 0 {
		// Deferred identity: the agent does not exist yet. The gateway starts
		// closed and accepts the pid only from the launcher, whose process tree
		// it can verify. Without both a verifier root and a control credential
		// there is no one to accept it from, so the launch is refused here rather
		// than serving a gateway that can never open.
		if o.parentPID <= 0 {
			missing = append(missing, "-parent-pid (deferred agent identity)")
		}
		if len(o.controlToken) < 16 {
			missing = append(missing, "-agent-token-env with a token of at least 16 bytes")
		}
	}
	if o.issue <= 0 {
		missing = append(missing, "-agent-issue (or -attribution-issue, or a leaf that carries it)")
	}
	if o.issueRef == "" {
		missing = append(missing, "-agent-issue-ref (owner/repository#number)")
	} else if _, _, err := runstore.ParseIssueRef(o.issueRef); err != nil {
		return err
	}
	if len(missing) > 0 {
		return fmt.Errorf("agent-log mode is on (-agent-leaf) but %s %s required",
			strings.Join(missing, ", "), plural(len(missing)))
	}
	if o.readyFile != "" && (!filepath.IsAbs(o.readyFile) || filepath.Clean(o.readyFile) != o.readyFile) {
		return fmt.Errorf("-agent-ready-file %q must be a clean absolute path", o.readyFile)
	}
	for _, dir := range []struct{ name, value string }{
		{"-storage-root", o.storageRoot}, {"-state-dir", o.stateDir}, {"-log-dir", o.logDir},
	} {
		if dir.value != "" && (!filepath.IsAbs(dir.value) || filepath.Clean(dir.value) != dir.value) {
			return fmt.Errorf("%s %q must be a clean absolute path", dir.name, dir.value)
		}
	}
	if o.idleTimeout <= 0 {
		return errors.New("-agent-idle-timeout must be greater than zero")
	}
	return nil
}

func plural(n int) string {
	if n == 1 {
		return "is"
	}
	return "are"
}

// resolveAgentLogIssue applies the one-instance-one-issue rule (D13): the two
// issue inputs may agree, one may be absent, but they may never disagree, and an
// agent log with no issue at all is refused.
func resolveAgentLogIssue(agentIssue, attributionIssue int64) (int64, error) {
	if agentIssue > 0 && attributionIssue > 0 && agentIssue != attributionIssue {
		return 0, fmt.Errorf("-agent-issue %d and -attribution-issue %d disagree; one instance serves one issue",
			agentIssue, attributionIssue)
	}
	if agentIssue > 0 {
		return agentIssue, nil
	}
	if attributionIssue > 0 {
		return attributionIssue, nil
	}
	return 0, fmt.Errorf("agent-log mode requires exactly one issue: pass -agent-issue or -attribution-issue")
}

// deltaWindow accumulates one request's frames between flushes. The `total`
// fields are the REQUEST's own lifetime counts: the finish row reports them, so
// finish.chars is the sum of that request's windows and never another request's.
type deltaWindow struct {
	reasoning int64
	content   int64
	toolArgs  int64
	frames    int
	deduped   int
	longest   time.Duration
	last      time.Time

	totalReasoning int64
	totalContent   int64
	totalToolArgs  int64
}

// totals is this request's per-class lifetime count.
func (w deltaWindow) totals() (reasoning, content, toolArgs int64) {
	return w.totalReasoning, w.totalContent, w.totalToolArgs
}

// agentLog is one instance's writer. It is safe for concurrent use: the router
// calls ObserveFrame from stream readers while the ticker emits rows.
type agentLog struct {
	store       *runstore.Store
	options     agentLogOptions
	root        string
	leaf        string
	storage     *runstore.StorageRef
	instruction string

	now      func() time.Time
	procRoot string

	// deferred is true when the launch did not know the agent pid yet. The
	// gateway starts closed and opens only after DeclareAgent succeeds.
	deferred bool
	// parent is the launcher identity the deferred agent must descend from.
	// It is read once at startup and never changes.
	parent modelrouter.ProducerIdentity

	mu      sync.Mutex
	windows map[string]*deltaWindow
	chars   runstore.ClassChars
	frames  int64
	state   string
	// lastGrowth is stream activity: every provider frame with output, including
	// argument deltas. It drives the stream-silence verdict only. lastProgress is
	// semantic actual progress: completed assistant turns and completed tool
	// calls. Heartbeats, starts and raw stream deltas never move it.
	lastGrowth         time.Time
	lastProgress       time.Time
	progressSeq        uint64
	lastProgressKind   string
	lastProgressDetail string
	startedAt          time.Time
	turns              int
	// modelCalls counts every provider attempt; turns counts the attempts that
	// concluded a turn rather than falling through to another provider.
	modelCalls  int
	longestTurn time.Duration
	// turnStarted holds the first attempt's start per request, so a turn that
	// fell back through several providers is measured as one turn rather than as
	// its last attempt.
	turnStarted map[string]time.Time
	// longestGap is the largest interval between two changes of P across the
	// whole instance, not just one request window.
	longestGap time.Duration
	// sessionID and model are OBSERVED. The gateway learns the session from the
	// caller's headers and the model from the first attempt; neither is computed
	// here, so both are absent until seen.
	sessionID string
	model     *runstore.ModelRef
	// message is the message-level view of the newest provider request.
	message *runstore.MessageSnapshot
	// tokens are cumulative sums of the provider's own reported counts. The
	// boolean says the provider measured that count at least once; an unmeasured
	// count stays absent rather than being reported as zero.
	promptTokens, cachedTokens, completionTokens, reasoningTokens int64
	promptKnown, cachedKnown, completionKnown, reasoningKnown     bool
	// costUSD is the sum of the charges the provider itself reported, and
	// unpriced groups the measured attempts that reported none so a reader can
	// price them from the catalog.
	costUSD   float64
	costKnown bool
	unpriced  map[string]*runstore.UnpricedUsage
	// The agent process identity is declared after startup in deferred mode, and
	// is fixed once accepted. ticks==0 is the legacy immediate-pid launch, whose
	// liveness check is /proc existence rather than a recorded identity.
	declared bool
	pid      int
	pidTicks uint64
	pidBoot  string
	// progressSource reads the gateway scope's own content sequence: the row
	// reports what the registry measured instead of recomputing it.
	progressSource func() uint64
	// activeSource reads the gateway progress registry's in-flight request
	// count. A pause control request is immediate, but the model request it
	// interrupts may still be active; status exposes that distinction.
	activeSource func() int
	// admit is the gateway's frame-identity gate. The agent log asks it rather
	// than keeping a second gate, so "new work" means one thing in both places.
	admit func(modelrouter.FrameIdentity, modelrouter.DeltaCounts) bool
	// liveKey is the worker or observer slot this instance writes under. It is
	// row identity, not a lock: the lock is the Kudu claim below.
	liveKey string
	claim   claimClient
	// claimID and claimToken are the Kudu lock this writer holds. A lost claim
	// refuses every later write; the lock is never silently re-taken.
	claimID    string
	claimToken string
	claimLost  bool
	claimErr   error
	// started says the cadence goroutine is running, so Stop knows whether there
	// is a goroutine to drain before it publishes the stop row.
	started bool
	// stopping says Stop began teardown; its rows use cached claim admission so
	// a slow registry Verify cannot delay the claim release.
	stopping bool
	// closed says Stop finished publishing and released the claim. A stopped
	// writer refuses every later write even after its claim id is cleared, so a
	// draining request cannot publish beside a successor that already reclaimed
	// the issue's slot.
	closed bool
	// paused is the launcher's deliberate pause of the agent. While paused the
	// instance is reported as state/verdict "paused" for as long as the process
	// is alive, regardless of idle timeout; resume excludes the paused interval
	// from idle accounting so a long pause cannot immediately turn into stalled.
	paused   bool
	pausedAt time.Time

	failures atomic.Int64
	// Tool-lifecycle feed state. endedToolCalls is absent (no pointer) until a
	// feed file is actually readable, so its absence is stated, never
	// zero-filled. The feed is Klipspringer's append-only tools.jsonl; Blesbok
	// reads it for semantic progress only and never needs to own the tool run.
	toolPath     string
	toolOffset   int64
	toolPartial  string
	toolFeedSeen bool
	toolEnded    int
	toolOpen     map[string]toolFeedCall

	stopOnce sync.Once
	stop     chan struct{}
	sample   chan struct{}
	done     chan struct{}
}

// openAgentLog validates the declared locations against THIS run and claims the
// live link. It is the only place a refused launch can come from link state.
func openAgentLog(store *runstore.Store, options agentLogOptions) (*agentLog, error) {
	project, err := runstore.CheckDeclaredLocations(options.root, options.leaf, store.Run)
	if err != nil {
		return nil, err
	}
	digest, err := fileDigest(options.instructions)
	if err != nil {
		return nil, err
	}
	// A worker claims the leaf's single slot. An observer claims a slot scoped to
	// its own instance, so it can log beside a live worker on the same leaf
	// without either being mistaken for the other.
	liveKey := filepath.Base(options.leaf)
	if options.observer {
		// The instance id is launcher-supplied and need not be a filename. A
		// digest keeps the observer's slot stable and safe without changing the
		// identity the rows carry.
		sum := sha256.Sum256([]byte(options.instance))
		liveKey += "-observer-" + hex.EncodeToString(sum[:])[:16]
	}
	log := &agentLog{
		store:       store,
		options:     options,
		root:        options.root,
		leaf:        options.leaf,
		instruction: digest,
		now:         time.Now,
		procRoot:    "/proc",
		windows:     map[string]*deltaWindow{},
		turnStarted: map[string]time.Time{},
		state:       "starting",
		startedAt:   time.Now(),
		toolOpen:    map[string]toolFeedCall{},
		liveKey:     liveKey,
		stop:        make(chan struct{}),
		sample:      make(chan struct{}, 1),
		done:        make(chan struct{}),
	}
	if options.pid > 0 {
		// The legacy immediate declaration: the pid was supplied at launch and
		// there is nothing to gate.
		log.declared = true
		log.pid = options.pid
	} else {
		log.deferred = true
		parent, parentErr := modelrouter.ReadProducerIdentity(log.procRoot, options.parentPID)
		if parentErr != nil {
			return nil, fmt.Errorf("agent-log deferred identity: read launcher %d: %w", options.parentPID, parentErr)
		}
		log.parent = parent
	}
	log.lastGrowth = log.startedAt
	log.lastProgress = log.startedAt
	if strings.TrimSpace(options.logDir) != "" {
		log.toolPath = filepath.Join(options.logDir, "tools.jsonl")
	} else if strings.TrimSpace(options.leaf) != "" {
		log.toolPath = filepath.Join(options.leaf, "@tools")
	}
	if project == "" {
		return nil, fmt.Errorf("%w: leaf %q names no project", runstore.ErrAgentLogRow, options.leaf)
	}
	// The canonical issue comes from the launcher, the project and number from
	// the leaf. They must name one issue: a row that cites another repository's
	// owner while landing in this leaf is the two-addresses failure in a string.
	if err = runstore.CheckIssueRef(options.issueRef, project, options.issue); err != nil {
		return nil, err
	}
	if options.storageRoot != "" {
		storage, storageErr := storageRefs(options.storageRoot, options.leaf, options.stateDir, options.logDir, store.Run)
		if storageErr != nil {
			return nil, storageErr
		}
		log.storage = storage
	}
	if options.claim == nil {
		options.claim, err = openClaimClient(options.root)
		if err != nil {
			return nil, err
		}
	}
	log.claim = options.claim
	if err = log.claimLock(); err != nil {
		return nil, err
	}
	return log, nil
}

// storageRefs derives the ready row's storage block. root and the leaf address
// locate the issue; a run log directory the launcher named
// (`<issue>/logs/<run-id>/telemetry`) supplies the contract's run id. Without
// one, the block names this gateway's own run leaf so every member is still a
// real, issue-scoped path rather than an invented sibling.
//
// `logDir` in the block is the run's log root (the contract's runDir), not the
// telemetry subdirectory this launch passes as -log-dir.
func storageRefs(root, leaf, stateDir, logDir, run string) (*runstore.StorageRef, error) {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root {
		return nil, fmt.Errorf("-storage-root %q must be a clean absolute path", root)
	}
	project, err := runstore.CheckLeaf(leaf)
	if err != nil {
		return nil, err
	}
	issue, err := runstore.LeafIssue(leaf)
	if err != nil {
		return nil, err
	}
	issueDir := filepath.Join(root, project, strconv.FormatInt(issue, 10))
	logsRoot := filepath.Join(issueDir, "logs")
	runDir := ""
	if logDir != "" {
		candidate := logDir
		if filepath.Base(candidate) == "telemetry" {
			candidate = filepath.Dir(candidate)
		}
		if filepath.Dir(candidate) == logsRoot {
			runDir = candidate
		}
	}
	if runDir == "" {
		name := strings.ReplaceAll(run, string(filepath.Separator), "-")
		if name == "" || name == "." {
			name = "run"
		}
		runDir = filepath.Join(logsRoot, name)
	}
	name := filepath.Base(runDir)
	if stateDir == "" {
		stateDir = filepath.Join(issueDir, "state")
	}
	ref := &runstore.StorageRef{
		Root:        root,
		IssueDir:    issueDir,
		RunDir:      runDir,
		LogDir:      runDir,
		PlansDir:    filepath.Join(issueDir, "plans", name),
		EvidenceDir: filepath.Join(issueDir, "evidence", name),
		StateDir:    stateDir,
	}
	if err = ref.Validate(); err != nil {
		return nil, err
	}
	return ref, nil
}

// header is the identity every row this writer emits carries. `run` and `host`
// name the WRITER; the instance and step already name what the row is about.
func (l *agentLog) header(now time.Time) runstore.RowHeader {
	return runstore.NewRowHeader(now, runstore.RowIdentity{
		Issue: l.options.issueRef, Run: l.store.Run, Host: l.store.Host(),
		Step: l.options.step, Instance: l.options.instance, Agent: l.options.agent,
	})
}

// fileDigest is the instruction bundle's identity as loaded: the bytes, not a
// re-rendered form.
func fileDigest(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	sum := sha256.New()
	if _, err = io.Copy(sum, file); err != nil {
		return "", err
	}
	return hex.EncodeToString(sum.Sum(nil)), nil
}

// ready writes the @session ready row: what this instance is, where it writes,
// and which collections it covers.
func (l *agentLog) ready() error {
	row := runstore.SessionReadyRow{
		RowHeader:         l.header(l.now()),
		Kind:              "ready",
		PID:               l.pid,
		Leaf:              l.leaf,
		ReadyFile:         l.options.readyFile,
		Collections:       runstore.RowCoverNames(),
		LiveLink:          l.claimHeld(),
		LiveKey:           l.liveKey,
		InstructionDigest: l.instruction,
		EnvNames:          append([]string(nil), l.options.envNames...),
		SassabyRoot:       l.root,
		Storage:           l.storage,
	}
	if err := row.Validate(); err != nil {
		return err
	}
	return l.emit("session", row)
}

// emit journals one row marked, then publishes it to the destination this
// launch selected. The journal is the source of truth, and a row the journal
// refused is never published (D4). @session always stays in the leaf: it is the
// identity every reader addresses. Provider and summary rows go to the
// append-only telemetry JSONL when -log-dir is set; liveness rows replace
// state/liveness.json when -state-dir is set. An absent flag keeps that stream's
// legacy Sassaby append.
func (l *agentLog) emit(collection string, row any) error {
	// Admission comes first: a broken lock refuses every later write, including
	// the journal row below. This is the check that makes the lock real. The
	// storage-v2 liveness snapshot and the teardown rows emitted while stopping
	// are local state, so they use the cached claim state rather than a registry
	// Verify that can delay the claim release; a lost claim still refuses them.
	l.mu.Lock()
	closed, stopping := l.closed, l.stopping
	l.mu.Unlock()
	if closed {
		l.recordFailure()
		return errAgentLogStopped
	}
	admission := l.verifyClaim
	if stopping || (collection == "liveness" && l.options.stateDir != "") {
		admission = l.localClaimAdmission
	}
	if err := admission(); err != nil {
		l.recordFailure()
		return err
	}
	payload, err := json.Marshal(row)
	if err != nil {
		l.recordFailure()
		return err
	}
	seq, canonical, err := l.store.RecordRaw(collection, payload)
	if err != nil {
		l.recordFailure()
		return err
	}
	leafRow, err := runstore.BuildLeafRow(canonical, seq)
	if err != nil {
		l.recordFailure()
		return err
	}
	switch {
	case collection == "session":
		err = runstore.AppendCollection(l.root, l.leaf, collection, leafRow)
	case collection == "summary":
		// The completion total belongs in the leaf: Oribi and every other reader
		// of the fleet can sum usage and cost without opening a journal. The
		// telemetry copy stays for the per-instance log.
		err = runstore.AppendCollection(l.root, l.leaf, collection, leafRow)
		if l.options.logDir != "" {
			if telemetryErr := appendTelemetryRow(l.options.logDir, summaryTelemetryName, leafRow); err == nil {
				err = telemetryErr
			}
		}
	case collection == "liveness" && l.options.stateDir != "":
		err = writeLivenessSnapshot(l.options.stateDir, canonical)
	case telemetryFilename(collection) != "" && l.options.logDir != "":
		err = appendTelemetryRow(l.options.logDir, telemetryFilename(collection), leafRow)
	default:
		err = runstore.AppendCollection(l.root, l.leaf, collection, leafRow)
	}
	if err != nil {
		l.recordFailure()
	}
	return err
}

// writeLivenessSnapshot replaces state/liveness.json with one complete JSON
// object. SyncWrite writes a temporary sibling, fsyncs it, renames it over the
// target and syncs the directories, so a reader sees the previous snapshot or
// the next one and never a partial file.
func writeLivenessSnapshot(dir string, payload []byte) error {
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
		return fmt.Errorf("liveness directory %q must be a clean absolute path", dir)
	}
	data := append(append([]byte(nil), payload...), '\n')
	return runstore.SyncWrite(filepath.Join(dir, livenessSnapshotName), data)
}

// telemetryFilename is the fixed file a routed collection appends to. The set
// is closed: a collection without a local file takes the legacy Sassaby path.
func telemetryFilename(collection string) string {
	switch collection {
	case "provider":
		return providerTelemetryName
	case "summary":
		return summaryTelemetryName
	}
	return ""
}

// appendTelemetryRow appends one journal-linked row to <dir>/<fixed>.jsonl.
// The file is append-only and every write is one complete line, so concurrent
// emit calls cannot interleave a row.
func appendTelemetryRow(dir, filename string, row []byte) error {
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
		return fmt.Errorf("telemetry directory %q must be a clean absolute path", dir)
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	path := filepath.Join(dir, filename)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	line := append(append([]byte(nil), row...), '\n')
	written, writeErr := f.Write(line)
	if writeErr == nil && written != len(line) {
		writeErr = io.ErrShortWrite
	}
	if writeErr == nil {
		writeErr = f.Sync()
	}
	return errors.Join(writeErr, f.Close())
}

// boundRow states every deferred fact known at now, or nil when none is known.
// A later row restates the earlier facts, so the newest bound row is the one a
// reader needs.
func (l *agentLog) boundRow(now time.Time) *runstore.SessionBoundRow {
	l.mu.Lock()
	pid, sessionID := l.pid, l.sessionID
	var model *runstore.ModelRef
	if l.model != nil {
		value := *l.model
		model = &value
	}
	l.mu.Unlock()
	if pid == 0 && sessionID == "" && model == nil {
		return nil
	}
	return &runstore.SessionBoundRow{
		RowHeader: l.header(now), Kind: "bound", LiveKey: l.liveKey,
		PID: pid, SessionID: sessionID, Model: model,
	}
}

// publishBound appends the deferred facts that are known now. A failure is
// counted, never fatal: the inference path must not stop for a log write.
func (l *agentLog) publishBound(now time.Time) {
	row := l.boundRow(now)
	if row == nil {
		return
	}
	if err := row.Validate(); err != nil {
		l.recordFailure()
		return
	}
	_ = l.emit("session", row)
}

// recordFailure counts one lost write. It never calls Store.Fail and never
// returns anything a caller could treat as fatal.
func (l *agentLog) recordFailure() {
	l.failures.Add(1)
}

// Failures reports how many writes have been lost.
func (l *agentLog) Failures() int64 { return l.failures.Load() }

// ObserveRequest records what an incoming provider request states about the
// native session: its id from the caller's headers and the message-level view of
// the conversation from the body. It runs inside the audit handler, after the
// request was authenticated and read; a value the caller did not send is never
// guessed at.
func (l *agentLog) ObserveRequest(headers http.Header, body []byte) {
	if l == nil {
		return
	}
	// The plugin and Klipspringer both name the session; either is the caller's
	// own statement about which session this request belongs to.
	changed := false
	for _, name := range []string{"X-Klipspringer-Session-Id", "X-Opencode-Session-Id", "X-Opencode-Session"} {
		value := strings.TrimSpace(headers.Get(name))
		if value == "" || len(value) > 512 || !utf8.ValidString(value) {
			continue
		}
		l.mu.Lock()
		if l.sessionID != value {
			l.sessionID = value
			changed = true
		}
		l.mu.Unlock()
		break
	}
	if changed {
		l.publishBound(l.now())
	}
	if snapshot, ok := messageSnapshot(body); ok {
		l.mu.Lock()
		l.message = snapshot
		l.mu.Unlock()
	}
}

// messageSnapshot measures the messages array the provider request carried. It
// is the message-level view the gateway actually received, not a re-read of the
// agent's own store; a body without messages leaves the snapshot absent.
func messageSnapshot(body []byte) (*runstore.MessageSnapshot, bool) {
	var envelope struct {
		Messages json.RawMessage `json:"messages"`
	}
	if len(body) == 0 || json.Unmarshal(body, &envelope) != nil || len(envelope.Messages) == 0 {
		return nil, false
	}
	var messages []map[string]any
	if json.Unmarshal(envelope.Messages, &messages) != nil {
		return nil, false
	}
	snapshot := &runstore.MessageSnapshot{Bytes: int64(len(envelope.Messages))}
	for _, message := range messages {
		role, _ := message["role"].(string)
		if role == "assistant" {
			snapshot.Turns++
		}
		// A tool result's content is tool bytes whatever its shape; counting the
		// whole message would also count its role and ids, which are overhead the
		// top-level bytes figure already carries.
		toolRole := strings.EqualFold(role, "tool")
		switch content := message["content"].(type) {
		case string:
			if toolRole {
				snapshot.PartsByType.Tool += int64(len(content))
			} else {
				snapshot.PartsByType.Text += int64(len(content))
			}
		case []any:
			for _, part := range content {
				size := int64(len(encodedJSON(part)))
				class := partClass(part)
				if toolRole {
					class = "tool"
				}
				switch class {
				case "reasoning":
					snapshot.PartsByType.Reasoning += size
				case "tool":
					snapshot.PartsByType.Tool += size
				default:
					snapshot.PartsByType.Text += size
				}
			}
		}
		if calls, present := message["tool_calls"]; present {
			snapshot.PartsByType.Tool += int64(len(encodedJSON(calls)))
		}
		if reasoning, ok := message["reasoning_content"].(string); ok {
			snapshot.PartsByType.Reasoning += int64(len(reasoning))
		}
	}
	return snapshot, true
}

// partClass maps an AI-SDK content part to the three classes the delta view
// uses. A part that names none of them is text: the class set is closed, and a
// fourth bucket would silently absorb what nobody classified.
func partClass(part any) string {
	object, ok := part.(map[string]any)
	if !ok {
		return "text"
	}
	kind, _ := object["type"].(string)
	kind = strings.ToLower(kind)
	switch {
	case strings.Contains(kind, "reasoning"), strings.Contains(kind, "thinking"):
		return "reasoning"
	case strings.Contains(kind, "tool"):
		return "tool"
	default:
		return "text"
	}
}

func encodedJSON(value any) []byte {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil
	}
	return encoded
}

// ObserveFrame is the router's delta observer: one call per completed SSE event.
func (l *agentLog) ObserveFrame(identity modelrouter.FrameIdentity, counts modelrouter.DeltaCounts) {
	l.mu.Lock()
	closed := l.closed
	l.mu.Unlock()
	if closed {
		return
	}
	now := l.now()
	// The gate is installed once, before the listener exists, but it is read here
	// under the same lock it is written with: stream readers run concurrently with
	// the cadences, and an unguarded field read is a race whatever the ordering
	// happened to be in practice.
	l.mu.Lock()
	admit := l.admit
	l.mu.Unlock()
	admitted := true
	if admit != nil {
		admitted = admit(identity, counts)
	}
	l.mu.Lock()
	// EVERY frame is a frame, including a repeat of one already counted: the audit
	// counts the block too, and a frame count that disagreed with it would make the
	// two records disagree about the stream itself.
	l.frames++
	window := l.windows[identity.RequestID]
	if window == nil {
		window = &deltaWindow{last: now}
		l.windows[identity.RequestID] = window
	}
	if !window.last.IsZero() {
		if gap := now.Sub(window.last); gap > window.longest {
			window.longest = gap
		}
	}
	window.last = now
	window.frames++
	if !admitted {
		// The same frame again is not new work: its characters are already in the
		// counters, and the window states how many repeats it dropped.
		window.deduped++
		l.mu.Unlock()
		return
	}
	l.chars.Reasoning += counts.Reasoning
	l.chars.Content += counts.Content
	l.chars.ToolArgs += counts.ToolArgs
	window.reasoning += counts.Reasoning
	window.content += counts.Content
	window.toolArgs += counts.ToolArgs
	window.totalReasoning += counts.Reasoning
	window.totalContent += counts.Content
	window.totalToolArgs += counts.ToolArgs
	changed := false
	if counts.Output() > 0 {
		// The summary's longestGapMs is the largest interval between changes of
		// P, so keep-alive frames must not close a gap they never filled.
		if !l.lastGrowth.IsZero() {
			if gap := now.Sub(l.lastGrowth); gap > l.longestGap {
				l.longestGap = gap
			}
		}
		l.lastGrowth = now
		if l.state != "stopping" {
			// The class that grew tells the state: tool arguments are `tool_input`,
			// model prose is `thinking`. `tool_run` belongs to the tool-lifecycle
			// feed, which this repository does not own (D3), so nothing here invents
			// it.
			next := "thinking"
			if counts.ToolArgs > 0 && counts.ToolArgs >= counts.Content+counts.Reasoning {
				next = "tool_input"
			}
			if l.state != next {
				l.state = next
				changed = true
			}
		}
	}
	l.mu.Unlock()
	if changed {
		// A state change is published immediately as well as on the tick: a
		// watchdog reading the last row must not wait a full cadence to learn the
		// agent started working.
		select {
		case l.sample <- struct{}{}:
		default:
		}
	}
}

// flush emits one delta row per request that has accumulated anything, and
// resets those windows. It is called on the window cadence.
func (l *agentLog) flush() {
	now := l.now()
	l.mu.Lock()
	type pending struct {
		request string
		window  deltaWindow
		chars   runstore.ClassChars
	}
	var rows []pending
	for request, window := range l.windows {
		if window.frames == 0 {
			continue
		}
		rows = append(rows, pending{request: request, window: *window, chars: l.chars})
		*window = deltaWindow{last: window.last, totalReasoning: window.totalReasoning,
			totalContent: window.totalContent, totalToolArgs: window.totalToolArgs}
	}
	l.mu.Unlock()
	for _, row := range rows {
		class, chars := dominantClass(row.window)
		delta := runstore.ProviderDeltaRow{
			RowHeader:  l.header(now),
			Kind:       "delta",
			ReqID:      row.request,
			Class:      class,
			Frames:     row.window.frames,
			Chars:      chars,
			Deduped:    row.window.deduped,
			Cumulative: row.chars,
		}
		if err := delta.Validate(); err != nil {
			l.recordFailure()
			continue
		}
		_ = l.emit("provider", delta)
	}
}

// dominantClass names the class a window mostly carried. A window with no output
// at all (keep-alives only) is still a window: it reports `content` with zero
// characters, because a class outside the three would be a fourth bucket.
func dominantClass(window deltaWindow) (string, int64) {
	switch {
	case window.reasoning >= window.content && window.reasoning >= window.toolArgs:
		return "reasoning", window.reasoning
	case window.toolArgs >= window.content:
		return "tool_args", window.toolArgs
	default:
		return "content", window.content
	}
}

// Attempt is called once per provider attempt, when its facts exist. It emits
// the attempt row and the finish row for that attempt.
func (l *agentLog) Attempt(record modelrouter.AttemptRecord) {
	if record.RequestID == "" {
		return
	}
	l.mu.Lock()
	closed := l.closed
	l.mu.Unlock()
	if closed {
		return
	}
	now := l.now()
	attempt := runstore.ProviderAttemptRow{
		RowHeader: l.header(now),
		Kind:      "attempt",
		Attempt:   record.Attempt,
		Provider:  record.Provider,
		ReqID:     record.RequestID,
		Route:     record.Route,
		Model:     record.Model,
		Profile:   record.Profile,
		Effort:    record.Effort,
	}
	if record.PromptTokensReportedMeasured {
		tokens := int64(record.PromptTokensReported)
		attempt.PromptTokens = &tokens
	}
	if err := attempt.Validate(); err != nil {
		l.recordFailure()
	} else {
		_ = l.emit("provider", attempt)
	}
	l.mu.Lock()
	window := l.windows[record.RequestID]
	var chars runstore.ClassChars
	if window != nil {
		chars.Reasoning, chars.Content, chars.ToolArgs = window.totals()
	}
	l.mu.Unlock()
	terminal := runstore.TerminalSummary{Kind: record.Terminal, Source: "gateway"}
	if record.TerminalFrame != nil {
		terminal = runstore.TerminalSummary{
			Kind: record.TerminalFrame.Kind, Source: record.TerminalFrame.Source,
			FrameID: record.TerminalFrame.FrameID, Provider: record.TerminalFrame.Provider,
			Model: record.TerminalFrame.Model,
		}
	}
	finish := runstore.ProviderFinishRow{
		RowHeader: l.header(now),
		Kind:      "finish",
		ReqID:     record.RequestID,
		Chars:     chars,
		Terminal:  terminal,
	}
	if err := finish.Validate(); err != nil {
		l.recordFailure()
	} else {
		_ = l.emit("provider", finish)
	}
	// A fallback attempt is not a completed turn: the model call moved on to
	// another provider. It still counts as a model call and is visible in
	// @provider; @summary is the turn-level total.
	completed := record.Outcome != "fallback" && record.Outcome != "cooldown_probed"
	l.mu.Lock()
	modelChanged := false
	if record.Provider != "" && record.Model != "" {
		next := &runstore.ModelRef{Provider: record.Provider, Model: record.Model, Effort: record.Effort}
		modelChanged = l.model == nil || *l.model != *next
		l.model = next
	}
	l.modelCalls++
	if completed {
		l.turns++
		at := now
		if ended, err := time.Parse(time.RFC3339Nano, record.EndedAt); err == nil && !ended.IsZero() {
			at = ended
		}
		l.markProgressLocked(at, "turn.completed", record.RequestID)
	}
	if _, present := l.turnStarted[record.RequestID]; !present {
		if started, err := time.Parse(time.RFC3339Nano, record.StartedAt); err == nil {
			l.turnStarted[record.RequestID] = started
		}
	}
	if completed {
		var duration time.Duration
		if started := l.turnStarted[record.RequestID]; !started.IsZero() {
			if ended, err := time.Parse(time.RFC3339Nano, record.EndedAt); err == nil {
				duration = ended.Sub(started)
			}
		}
		if duration <= 0 {
			if parsed, err := time.ParseDuration(record.Duration); err == nil {
				duration = parsed
			}
		}
		if duration > l.longestTurn {
			l.longestTurn = duration
		}
		delete(l.turnStarted, record.RequestID)
	}
	if record.PromptTokensReportedMeasured {
		l.promptTokens += int64(record.PromptTokensReported)
		l.promptKnown = true
	}
	if record.CompletionTokensReportedMeasured {
		l.completionTokens += int64(record.CompletionTokensReported)
		l.completionKnown = true
	}
	if record.ReasoningTokensReportedMeasured {
		l.reasoningTokens += int64(record.ReasoningTokensReported)
		l.reasoningKnown = true
	}
	if record.PromptTokensCachedReportedMeasured {
		l.cachedTokens += int64(record.PromptTokensCachedReported)
		l.cachedKnown = true
	}
	if record.CostUSDMeasured && !math.IsNaN(record.CostUSD) && !math.IsInf(record.CostUSD, 0) {
		l.costUSD += record.CostUSD
		l.costKnown = true
	} else if record.PromptTokensReportedMeasured || record.PromptTokensCachedReportedMeasured || record.CompletionTokensReportedMeasured {
		if l.unpriced == nil {
			l.unpriced = map[string]*runstore.UnpricedUsage{}
		}
		key := record.Provider + "\x00" + record.Model
		entry := l.unpriced[key]
		if entry == nil {
			entry = &runstore.UnpricedUsage{Provider: record.Provider, Model: record.Model}
			l.unpriced[key] = entry
		}
		if record.PromptTokensReportedMeasured {
			entry.Prompt += int64(record.PromptTokensReported)
		}
		if record.PromptTokensCachedReportedMeasured {
			entry.Cached += int64(record.PromptTokensCachedReported)
		}
		if record.CompletionTokensReportedMeasured {
			entry.Completion += int64(record.CompletionTokensReported)
		}
	}
	turns, modelCalls := l.turns, l.modelCalls
	longestTurn, longestGap := l.longestTurn, l.longestGap
	tokens := l.tokenTotalsLocked()
	var cost *string
	if l.costKnown {
		text := strconv.FormatFloat(l.costUSD, 'f', -1, 64)
		cost = &text
	}
	unpriced := make([]runstore.UnpricedUsage, 0, len(l.unpriced))
	for _, item := range l.unpriced {
		unpriced = append(unpriced, *item)
	}
	l.mu.Unlock()
	sort.Slice(unpriced, func(i, j int) bool {
		if unpriced[i].Provider != unpriced[j].Provider {
			return unpriced[i].Provider < unpriced[j].Provider
		}
		return unpriced[i].Model < unpriced[j].Model
	})
	if modelChanged {
		l.publishBound(now)
	}
	if !completed {
		return
	}
	summary := runstore.SummaryRow{
		RowHeader:     l.header(now),
		Turns:         turns,
		ModelCalls:    modelCalls,
		LongestTurnMs: longestTurn.Milliseconds(),
		LongestGapMs:  longestGap.Milliseconds(),
		TokenUsage:    tokens,
		CostUSD:       cost,
		Unpriced:      unpriced,
	}
	if err := summary.Validate(); err != nil {
		l.recordFailure()
	} else {
		_ = l.emit("summary", summary)
	}
}

// tokenTotalsLocked renders the cumulative provider counts. A count the
// provider never measured is absent, never zero.
func (l *agentLog) tokenTotalsLocked() *runstore.TokenTotals {
	if !l.promptKnown && !l.cachedKnown && !l.completionKnown && !l.reasoningKnown {
		return nil
	}
	totals := &runstore.TokenTotals{}
	if l.promptKnown {
		value := l.promptTokens
		totals.Prompt = &value
	}
	if l.cachedKnown {
		value := l.cachedTokens
		totals.Cached = &value
	}
	if l.completionKnown {
		value := l.completionTokens
		totals.Completion = &value
	}
	if l.reasoningKnown {
		value := l.reasoningTokens
		totals.Reasoning = &value
	}
	return totals
}

// verdictFor is the ONE liveness rule: process liveness first, then a
// controller-requested pause, then silence. Both the row this file publishes and
// the summary row written at a turn boundary ask it, so the two cannot disagree
// about the same instant.
func verdictFor(alive bool, state string, idle, timeout time.Duration) string {
	switch {
	case !alive:
		return "dead"
	case state == "paused":
		return "paused"
	case state == "idle" && idle >= timeout:
		return "stalled"
	}
	return "working"
}

// idleLocked is the silence duration with any deliberate pause interval
// excluded. While paused it is frozen at the idle value when the pause began,
// so an unlimited pause never accumulates toward the idle timeout. The caller
// holds l.mu.
func (l *agentLog) idleLocked(now time.Time) time.Duration {
	if l.paused {
		if l.lastGrowth.After(l.pausedAt) {
			return 0
		}
		return l.pausedAt.Sub(l.lastGrowth)
	}
	return now.Sub(l.lastGrowth)
}

// Pause marks the agent deliberately paused at now. It is idempotent and does
// not override stopping.
func (l *agentLog) Pause() {
	now := l.now()
	l.mu.Lock()
	if !l.paused && l.state != "stopping" {
		l.paused = true
		l.pausedAt = now
	}
	l.mu.Unlock()
}

// Resume ends a deliberate pause, shifting the progress baseline by the paused
// interval so idle time excludes it. It is idempotent.
func (l *agentLog) Resume() {
	now := l.now()
	l.mu.Lock()
	if l.paused {
		if pausedFor := now.Sub(l.pausedAt); pausedFor > 0 {
			l.lastGrowth = l.lastGrowth.Add(pausedFor)
			if l.lastGrowth.After(now) {
				l.lastGrowth = now
			}
			l.lastProgress = l.lastProgress.Add(pausedFor)
			if l.lastProgress.After(now) {
				l.lastProgress = now
			}
		}
		l.paused = false
		l.pausedAt = time.Time{}
	}
	l.mu.Unlock()
}

// agentStatus is the control-route view of one live agent. It carries the same
// liveness fields the published row carries, plus the controller's explicit
// paused and process-alive answers so a reader never has to infer either from
// state alone.
type agentStatus struct {
	runstore.LivenessRow
	Alive          bool `json:"alive"`
	Paused         bool `json:"paused"`
	ActiveRequests int  `json:"activeRequests"`
}

// Status returns the current liveness snapshot without publishing a row. It is
// read-only: a status request must not count as a publication tick or mutate
// the observer's idle accounting.
func (l *agentLog) Status() agentStatus {
	now := l.now()
	alive := l.processAlive()
	l.refreshToolFeed(now)
	l.mu.Lock()
	idle := l.idleLocked(now)
	semanticIdle := l.semanticIdleLocked(now)
	state := l.state
	if !alive {
		state = "idle"
	} else if l.paused && state != "stopping" {
		state = "paused"
	}
	verdict := verdictFor(alive, state, idle, l.options.idleTimeout)
	var streamSeq uint64
	if l.progressSource != nil {
		streamSeq = l.progressSource()
	}
	activeRequests := 0
	if l.activeSource != nil {
		activeRequests = l.activeSource()
	}
	snapshot := runstore.SinceStart{
		ReasoningChars: l.chars.Reasoning, ContentChars: l.chars.Content,
		ToolArgChars: l.chars.ToolArgs, Frames: l.frames,
		EndedToolCalls: l.endedToolCallsLocked(), Turns: l.turns,
	}
	pid := l.pid
	lastGrowth, lastProgress := l.lastGrowth, l.lastProgress
	progressSeq, kind, detail := l.progressSeq, l.lastProgressKind, l.lastProgressDetail
	openTool, openStarted := l.openToolLocked()
	sessionID := l.sessionID
	paused := l.paused && alive && l.state != "stopping"
	var model *runstore.ModelRef
	if l.model != nil {
		value := *l.model
		model = &value
	}
	var message *runstore.MessageSnapshot
	if l.message != nil {
		value := *l.message
		message = &value
	}
	l.mu.Unlock()
	return agentStatus{
		LivenessRow: runstore.LivenessRow{
			RowHeader:          l.header(now),
			PID:                pid,
			SessionID:          sessionID,
			State:              state,
			Verdict:            verdict,
			ProgressSeq:        progressSeq,
			LastProgressAt:     lastProgress.UTC().Format(time.RFC3339Nano),
			LastProgressKind:   kind,
			LastProgressDetail: detail,
			LastActivityAt:     lastGrowth.UTC().Format(time.RFC3339Nano),
			StreamSeq:          streamSeq,
			OpenTool:           openTool,
			OpenToolStartedAt:  formatOptionalInstant(openStarted),
			SinceStart:         snapshot,
			Message:            message,
			Model:              model,
			IdleMs:             idle.Milliseconds(),
			SemanticIdleMs:     semanticIdle.Milliseconds(),
			LogFailures:        l.failures.Load(),
		},
		Alive: alive, Paused: paused, ActiveRequests: activeRequests,
	}
}

// verdictNow reads the verdict for the current instant.
func (l *agentLog) verdictNow(now time.Time) string {
	alive := l.processAlive()
	l.mu.Lock()
	state, idle := l.state, l.idleLocked(now)
	if l.paused && alive && state != "stopping" {
		state = "paused"
	}
	l.mu.Unlock()
	return verdictFor(alive, state, idle, l.options.idleTimeout)
}

// Declared reports whether the agent identity has been accepted. It is the gate
// the HTTP handler consults before every request.
func (l *agentLog) Declared() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.declared
}

// Deferred reports whether this instance started without a pid and therefore
// carries the declaration endpoint. A launch that supplied -agent-pid has nothing
// to wait for.
func (l *agentLog) Deferred() bool { return l.deferred }

// processAlive reports whether the agent process is still the process that was
// declared. Before a deferred declaration the answer is "alive": the agent has
// not started, and a pid-less record is not evidence of death.
//
// A declared identity is compared by (pid, start ticks, boot id), not by /proc
// existence: a recycled pid must never be read as the same agent. The legacy
// immediate-pid launch has no ticks, so it keeps the /proc-existence rule and
// treats an unreadable entry as alive, as before.
func (l *agentLog) processAlive() bool {
	l.mu.Lock()
	declared, pid, ticks, boot := l.declared, l.pid, l.pidTicks, l.pidBoot
	l.mu.Unlock()
	if !declared || pid <= 0 {
		return true
	}
	if ticks == 0 {
		_, err := os.Stat(filepath.Join(l.procRoot, fmt.Sprintf("%d", pid)))
		return err == nil || !errors.Is(err, os.ErrNotExist)
	}
	current, err := modelrouter.ReadProducerIdentity(l.procRoot, pid)
	if err != nil {
		// A vanished process is dead; an unreadable one is not evidence.
		return !errors.Is(err, os.ErrNotExist)
	}
	return current.StartTicks == ticks && current.BootID == boot
}

// DeclareAgent accepts the agent identity after startup. It is the one
// transition that opens the gateway gate, and it refuses a pid that is not a
// descendant of the launcher that started this gateway. The identity is fixed
// once accepted: the same declaration is idempotent, a different one conflicts.
func (l *agentLog) DeclareAgent(identity modelrouter.ProducerIdentity) error {
	if !l.deferred {
		return fmt.Errorf("%w: this launch supplied -agent-pid", ErrAgentIdentity)
	}
	if identity.PID <= 0 || identity.StartTicks == 0 || strings.TrimSpace(identity.BootID) == "" {
		return fmt.Errorf("%w: pid, start ticks and boot id are required", ErrAgentIdentity)
	}
	l.mu.Lock()
	if l.declared {
		same := l.pid == identity.PID && l.pidTicks == identity.StartTicks && l.pidBoot == identity.BootID
		declaredPID := l.pid
		l.mu.Unlock()
		if same {
			return nil
		}
		return fmt.Errorf("%w: this instance already declared pid %d", ErrAgentConflict, declaredPID)
	}
	l.mu.Unlock()
	if err := l.verifyAgent(identity); err != nil {
		return err
	}
	l.mu.Lock()
	if l.declared {
		same := l.pid == identity.PID && l.pidTicks == identity.StartTicks && l.pidBoot == identity.BootID
		declaredPID := l.pid
		l.mu.Unlock()
		if same {
			return nil
		}
		return fmt.Errorf("%w: this instance already declared pid %d", ErrAgentConflict, declaredPID)
	}
	l.pid, l.pidTicks, l.pidBoot = identity.PID, identity.StartTicks, identity.BootID
	l.declared = true
	l.mu.Unlock()
	// The ready row was written before the pid existed; this row states it.
	l.publishBound(l.now())
	return nil
}

// verifyAgent compares the declared identity with the process table and proves
// the process is a descendant of the launcher identity read at startup. Ancestry
// is walked from the agent's ppid upward; the agent may be a grandchild (the
// launcher's guardian process sits between them).
func (l *agentLog) verifyAgent(identity modelrouter.ProducerIdentity) error {
	if l.parent.PID <= 0 {
		return fmt.Errorf("%w: no launcher identity to verify against", ErrAgentIdentity)
	}
	if identity.PID == l.parent.PID {
		return fmt.Errorf("%w: the pid is the launcher, not its agent", ErrAgentNotOwned)
	}
	current, err := modelrouter.ReadProducerIdentity(l.procRoot, identity.PID)
	if err != nil {
		return fmt.Errorf("%w: read pid %d: %v", ErrAgentIdentity, identity.PID, err)
	}
	if current.StartTicks != identity.StartTicks || current.BootID != identity.BootID {
		return fmt.Errorf("%w: pid %d is not the process the declaration names", ErrAgentIdentity, identity.PID)
	}
	pid := identity.PID
	for depth := 0; depth < 64; depth++ {
		parent, err := processParent(l.procRoot, pid)
		if err != nil {
			return fmt.Errorf("%w: walk pid %d: %v", ErrAgentIdentity, pid, err)
		}
		if parent == l.parent.PID {
			launcher, err := modelrouter.ReadProducerIdentity(l.procRoot, parent)
			if err != nil {
				return fmt.Errorf("%w: read launcher %d: %v", ErrAgentIdentity, parent, err)
			}
			if launcher.StartTicks != l.parent.StartTicks || launcher.BootID != l.parent.BootID {
				return fmt.Errorf("%w: the launcher identity changed", ErrAgentIdentity)
			}
			return nil
		}
		if parent <= 1 || parent == pid {
			break
		}
		pid = parent
	}
	return fmt.Errorf("%w: pid %d is not a descendant of launcher %d", ErrAgentNotOwned, identity.PID, l.parent.PID)
}

// processParent returns field 4 (ppid) of /proc/<pid>/stat. The comm field is
// parenthesised and may contain spaces or parentheses, so parsing starts after
// the last ")".
func processParent(procRoot string, pid int) (int, error) {
	data, err := os.ReadFile(filepath.Join(procRoot, fmt.Sprintf("%d", pid), "stat"))
	if err != nil {
		return 0, err
	}
	line := string(data)
	end := strings.LastIndex(line, ")")
	if end < 0 {
		return 0, errors.New("malformed stat")
	}
	fields := strings.Fields(line[end+1:])
	if len(fields) < 2 {
		return 0, errors.New("short stat")
	}
	parent, err := strconv.Atoi(fields[1])
	if err != nil {
		return 0, errors.New("non-numeric ppid")
	}
	return parent, nil
}

// Sample recomputes the state and emits one liveness row. It is called on the
// tick and immediately on a state change, so a watchdog never waits for a tick.
func (l *agentLog) Sample() error {
	now := l.now()
	alive := l.processAlive()
	l.refreshToolFeed(now)
	l.mu.Lock()
	idle := l.idleLocked(now)
	semanticIdle := l.semanticIdleLocked(now)
	// The observer's state is PRESERVED: it is the only place that knows whether
	// the growth was model prose (`thinking`) or tool arguments (`tool_input`).
	// Sampling overrides it only for the facts it owns: silence and death. A
	// deliberate pause holds the internal state so resuming continues from it;
	// the published row reports `paused` while the process is alive.
	state := l.state
	if !alive {
		if state != "stopping" {
			state = "idle"
		}
	} else if state != "stopping" {
		if l.paused {
			// Keep the internal pre-pause state; the published state is paused.
		} else if idle >= l.options.idleTimeout {
			state = "idle"
		} else if state == "starting" && l.frames > 0 {
			state = "thinking"
		}
	}
	l.state = state
	displayState := state
	if l.paused && alive && state != "stopping" {
		displayState = "paused"
	}
	verdict := verdictFor(alive, displayState, idle, l.options.idleTimeout)
	var streamSeq uint64
	if l.progressSource != nil {
		streamSeq = l.progressSource()
	}
	snapshot := runstore.SinceStart{
		ReasoningChars: l.chars.Reasoning, ContentChars: l.chars.Content,
		ToolArgChars: l.chars.ToolArgs, Frames: l.frames,
		EndedToolCalls: l.endedToolCallsLocked(), Turns: l.turns,
	}
	pid := l.pid
	lastGrowth, lastProgress := l.lastGrowth, l.lastProgress
	progressSeq, kind, detail := l.progressSeq, l.lastProgressKind, l.lastProgressDetail
	openTool, openStarted := l.openToolLocked()
	sessionID := l.sessionID
	var model *runstore.ModelRef
	if l.model != nil {
		value := *l.model
		model = &value
	}
	var message *runstore.MessageSnapshot
	if l.message != nil {
		value := *l.message
		message = &value
	}
	l.mu.Unlock()
	row := runstore.LivenessRow{
		RowHeader:          l.header(now),
		PID:                pid,
		SessionID:          sessionID,
		State:              displayState,
		Verdict:            verdict,
		ProgressSeq:        progressSeq,
		LastProgressAt:     lastProgress.UTC().Format(time.RFC3339Nano),
		LastProgressKind:   kind,
		LastProgressDetail: detail,
		LastActivityAt:     lastGrowth.UTC().Format(time.RFC3339Nano),
		StreamSeq:          streamSeq,
		OpenTool:           openTool,
		OpenToolStartedAt:  formatOptionalInstant(openStarted),
		SinceStart:         snapshot,
		Message:            message,
		Model:              model,
		IdleMs:             idle.Milliseconds(),
		SemanticIdleMs:     semanticIdle.Milliseconds(),
		LogFailures:        l.failures.Load(),
	}
	if err := row.Validate(); err != nil {
		l.recordFailure()
		return err
	}
	return l.emit("liveness", row)
}

// markProgressLocked records one SEMANTIC progress event. Heartbeats, stream
// deltas and call starts must never call it. The caller holds l.mu.
func (l *agentLog) markProgressLocked(at time.Time, kind, detail string) {
	if at.IsZero() {
		at = l.now()
	}
	l.progressSeq++
	if l.lastProgress.IsZero() || at.After(l.lastProgress) {
		l.lastProgress = at
	}
	l.lastProgressKind = kind
	l.lastProgressDetail = detail
}

// semanticIdleLocked measures silence since the last semantic progress event.
func (l *agentLog) semanticIdleLocked(now time.Time) time.Duration {
	if l.paused {
		return 0
	}
	if l.lastProgress.IsZero() {
		return 0
	}
	idle := now.Sub(l.lastProgress)
	if idle < 0 {
		return 0
	}
	return idle
}

// endedToolCallsLocked returns a fresh copy of the completed-tool counter only
// after the tool feed has actually been observed. The verdict never depends on
// it; its absence is stated rather than zero-filled.
func (l *agentLog) endedToolCallsLocked() *int {
	if !l.toolFeedSeen {
		return nil
	}
	value := l.toolEnded
	return &value
}

// openToolLocked names the newest still-open tool call, if any.
func (l *agentLog) openToolLocked() (string, time.Time) {
	var tool string
	var started time.Time
	for _, call := range l.toolOpen {
		if call.Tool == "" && call.Started.IsZero() {
			continue
		}
		if started.IsZero() || call.Started.After(started) {
			tool, started = call.Tool, call.Started
		}
	}
	return tool, started
}

func formatOptionalInstant(at time.Time) string {
	if at.IsZero() {
		return ""
	}
	return at.UTC().Format(time.RFC3339Nano)
}

type toolFeedCall struct {
	Tool    string
	Started time.Time
}

// refreshToolFeed incrementally reads Klipspringer's append-only tool feed and
// converts completed tool calls into semantic progress. A missing feed is not an
// error; an unreadable or malformed line is skipped so telemetry never breaks
// inference.
func (l *agentLog) refreshToolFeed(now time.Time) {
	if strings.TrimSpace(l.toolPath) == "" {
		return
	}
	file, err := os.Open(l.toolPath)
	if err != nil {
		return
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return
	}
	l.mu.Lock()
	offset := l.toolOffset
	if info.Size() < offset {
		offset = 0
		l.toolPartial = ""
	}
	l.mu.Unlock()
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return
	}
	body, err := io.ReadAll(io.LimitReader(file, 4<<20))
	if err != nil || len(body) == 0 {
		return
	}
	l.mu.Lock()
	l.toolOffset = offset + int64(len(body))
	l.toolFeedSeen = true
	text := l.toolPartial + string(body)
	lines := strings.Split(text, "\n")
	l.toolPartial = lines[len(lines)-1]
	l.mu.Unlock()
	for _, raw := range lines[:len(lines)-1] {
		l.observeToolFeedLine(strings.TrimSpace(raw), now)
	}
}

func (l *agentLog) observeToolFeedLine(line string, now time.Time) {
	if line == "" || strings.HasPrefix(line, "{") == false {
		return
	}
	var row struct {
		Instance string `json:"instance"`
		CallID   string `json:"callId"`
		Tool     string `json:"tool"`
		Phase    string `json:"phase"`
		TS       string `json:"ts"`
	}
	if json.Unmarshal([]byte(line), &row) != nil || strings.TrimSpace(row.CallID) == "" {
		return
	}
	if row.Instance != "" && l.options.instance != "" && row.Instance != l.options.instance {
		return
	}
	var at time.Time
	if parsed, err := time.Parse(time.RFC3339Nano, row.TS); err == nil {
		at = parsed
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	switch row.Phase {
	case "start", "input":
		call := l.toolOpen[row.CallID]
		if call.Tool == "" {
			call.Tool = row.Tool
		}
		if call.Started.IsZero() && !at.IsZero() {
			call.Started = at
		}
		if call.Started.IsZero() {
			call.Started = now
		}
		l.toolOpen[row.CallID] = call
	case "end":
		delete(l.toolOpen, row.CallID)
		l.toolEnded++
		if row.Tool == "" {
			row.Tool = "tool"
		}
		l.markProgressLocked(at, "tool.completed", row.Tool)
	}
}

// SetFrameGate installs the gateway's frame-identity gate and the reader for its
// content sequence.
func (l *agentLog) SetFrameGate(admit func(modelrouter.FrameIdentity, modelrouter.DeltaCounts) bool, sequence func() uint64) {
	l.mu.Lock()
	l.admit = admit
	l.progressSource = sequence
	l.mu.Unlock()
}

// SetActiveRequestSource installs the reader for the gateway's in-flight model
// request count. Status reports it beside paused so a caller can tell a pause
// still waiting on a running model request from an effective pause.
func (l *agentLog) SetActiveRequestSource(source func() int) {
	l.mu.Lock()
	l.activeSource = source
	l.mu.Unlock()
}

// SetProgressSource installs the reader for the gateway scope's content sequence.
// It is a source rather than a value because the sequence moves while the run is
// in progress.
func (l *agentLog) SetProgressSource(source func() uint64) {
	l.mu.Lock()
	l.progressSource = source
	l.mu.Unlock()
}

// run drives the window, liveness and claim-renewal cadences until Stop closes
// the writer.
func (l *agentLog) run() {
	l.runCadences(agentLogWindow, agentLogTick, agentLogRenew)
}

// runCadences is run with explicit durations so tests can prove the liveness
// tick and the Kudu renewal heartbeat are independent.
func (l *agentLog) runCadences(windowEvery, tickEvery, renewEvery time.Duration) {
	l.mu.Lock()
	l.started = true
	l.mu.Unlock()
	defer close(l.done)
	window := time.NewTicker(windowEvery)
	defer window.Stop()
	tick := time.NewTicker(tickEvery)
	defer tick.Stop()
	renew := time.NewTicker(renewEvery)
	defer renew.Stop()
	for {
		select {
		case <-window.C:
			l.flush()
		case <-tick.C:
			_ = l.Sample()
		case <-renew.C:
			l.renewClaim()
		case <-l.sample:
			_ = l.Sample()
		case <-l.stop:
			return
		}
	}
}

// claimClient is the slice of Kudu the agent log needs.
type claimClient interface {
	Acquire(context.Context, kudu.AcquireRequest) (kudu.Grant, error)
	Renew(context.Context, kudu.RenewRequest) (kudu.RenewResult, error)
	Verify(context.Context, kudu.VerifyRequest) (kudu.VerifyResult, error)
	Release(context.Context, kudu.ReleaseRequest) (kudu.ReleaseResult, error)
}

// errAgentLogClaimLost is the write refusal after the lock was broken.
var errAgentLogClaimLost = errors.New("agent-log: the lock was broken; refusing to write")

// errAgentLogStopped is the write refusal after the instance stopped and
// released its claim; a draining handler must not publish beside a successor.
var errAgentLogStopped = errors.New("agent-log: the instance is stopped; refusing to write")

// openClaimClient opens the agent-log lock store at
// <sassaby-root>/agentlog-fleet. It is deliberately separate from the route's
// <sassaby-root>/fleet store: a lock row is not a lease row, and every fleet
// consumer must otherwise understand the new schema and share a document with
// this writer's 30 s heartbeat. The agent log's only reader is Blesbok.
func openClaimClient(root string) (claimClient, error) {
	fleet := filepath.Join(root, "agentlog-fleet")
	if err := os.MkdirAll(fleet, 0700); err != nil {
		return nil, fmt.Errorf("agent-log: claim store %s: %w", fleet, err)
	}
	client, err := kudu.OpenSassaby(fleet, kudu.Options{HistoryDir: kuduHistoryDir(fleet)})
	if err != nil {
		return nil, fmt.Errorf("agent-log: claim store %s: %w", fleet, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := client.Init(ctx); err != nil && !errors.Is(err, kudu.ErrAlreadyInitialized) {
		return nil, fmt.Errorf("agent-log: init claim store %s: %w", fleet, err)
	}
	return client, nil
}

// claimResource is the Kudu resource this instance claims. The issue is the
// mutual-exclusion unit; an observer claims a slot scoped to its own instance so
// it can log beside a live worker.
func (l *agentLog) claimResource() string {
	resource := "agentlog:" + strings.ToLower(strings.TrimSpace(l.options.issueRef))
	if l.options.observer {
		sum := sha256.Sum256([]byte(l.options.instance))
		resource += "#observer-" + hex.EncodeToString(sum[:])[:16]
	}
	return resource
}

// claimLock acquires the issue's agent-log lock. A refused live claim is the one
// fatal agent-log outcome; Kudu's error names the holder.
func (l *agentLog) claimLock() error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	base := kudu.AcquireRequest{
		Resources: []string{l.claimResource()},
		Mode:      kudu.ModeLock,
		Holder: kudu.HolderInput{
			Producer: "blesbok",
			Subject:  l.options.issueRef,
			Run:      l.store.Run,
			Instance: l.options.instance,
			Labels: map[string]string{
				"leaf":     l.leaf,
				"step":     l.options.step,
				"agent":    l.options.agent,
				"observer": strconv.FormatBool(l.options.observer),
			},
		},
		Purpose: "agent log",
	}
	var lastErr error
	// A dead holder is reclaimed with proof; a reclaim can race the holder's own
	// release, leaving no suspect lock for the next attempt. Retry a fresh
	// acquire rather than turning that transient race into a launch refusal.
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				lastErr = ctx.Err()
				attempt = 3
				continue
			case <-time.After(100 * time.Millisecond):
			}
		}
		request := base
		grant, err := l.claim.Acquire(ctx, request)
		if err != nil && errors.Is(err, kudu.ErrDenied) {
			// A lock left by a crashed holder is reclaimed only with proof. A live
			// holder on this host, or one on another host, has no proof here and
			// stays refused.
			var denied *kudu.DeniedError
			if errors.As(err, &denied) {
				for _, blocker := range denied.Blockers {
					if blocker.Mode != kudu.ModeLock {
						continue
					}
					evidence, ok := l.reclaimEvidence(blocker.Holder)
					if !ok {
						continue
					}
					request.Reclaim = &kudu.Reclaim{LeaseID: blocker.LeaseID, Evidence: evidence}
					grant, err = l.claim.Acquire(ctx, request)
					break
				}
			}
		}
		if err == nil {
			l.mu.Lock()
			l.claimID, l.claimToken = grant.Lease.ID, grant.Token
			l.mu.Unlock()
			return nil
		}
		lastErr = err
		// Reclaim-refused / lock-not-suspect mean the blocker changed under us
		// (usually the dead or draining holder released); retry a fresh acquire.
		if errors.Is(err, kudu.ErrReclaim) || errors.Is(err, kudu.ErrLockNotSuspect) {
			continue
		}
		break
	}
	if lastErr != nil {
		if errors.Is(lastErr, kudu.ErrDenied) || errors.Is(lastErr, kudu.ErrQueueRequired) ||
			errors.Is(lastErr, kudu.ErrLockNotSuspect) || errors.Is(lastErr, kudu.ErrReclaim) {
			return fmt.Errorf("%w: %v", ErrAgentLogClaim, lastErr)
		}
		return fmt.Errorf("agent-log: claim %s: %w", l.claimResource(), lastErr)
	}
	return fmt.Errorf("agent-log: claim %s: refused", l.claimResource())
}

// reclaimEvidence is the proof this host can offer for a dead holder: a changed
// boot, or a PID whose process is gone or reused. A holder on another host, a
// live holder, and a record without a boot id are not proof.
func (l *agentLog) reclaimEvidence(holder kudu.Holder) (kudu.Evidence, bool) {
	self, err := modelrouter.ReadProducerIdentity(l.procRoot, os.Getpid())
	if err != nil {
		return kudu.Evidence{}, false
	}
	if holder.Process.Host == "" || holder.Process.Host != l.store.Host() {
		return kudu.Evidence{}, false
	}
	if holder.Process.BootID != "" && self.BootID != "" && holder.Process.BootID != self.BootID {
		return kudu.Evidence{
			Kind:   kudu.EvidenceBootChanged,
			Detail: fmt.Sprintf("holder boot %s, this host is boot %s", holder.Process.BootID, self.BootID),
		}, true
	}
	if holder.Process.BootID == "" || holder.Process.BootID != self.BootID ||
		holder.Process.PID <= 0 || holder.Process.StartTicks == 0 {
		return kudu.Evidence{}, false
	}
	current, err := modelrouter.ReadProducerIdentity(l.procRoot, holder.Process.PID)
	if err != nil || current.StartTicks != holder.Process.StartTicks {
		return kudu.Evidence{
			Kind:   kudu.EvidenceProcessGone,
			Detail: fmt.Sprintf("pid %d is gone on %s", holder.Process.PID, holder.Process.Host),
		}, true
	}
	return kudu.Evidence{}, false
}

// claimHeld reports whether this writer still owns the lock. It is the ready
// row's liveLink value.
func (l *agentLog) claimHeld() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.claimID != "" && !l.claimLost
}

func (l *agentLog) markClaimLost(err error) {
	l.mu.Lock()
	if !l.claimLost {
		l.claimLost, l.claimErr = true, err
	}
	l.mu.Unlock()
}

// claimGone reports an error that proves the lock is no longer this writer's.
// A store that cannot be read is not proof of loss and is retried.
func claimGone(err error) bool {
	return errors.Is(err, kudu.ErrLeaseNotFound) ||
		errors.Is(err, kudu.ErrLeaseExpired) ||
		errors.Is(err, kudu.ErrTokenMismatch)
}

// localClaimAdmission is the cached admission check for the local storage-v2
// liveness snapshot. It refuses after the renewal heartbeat or another write
// has recorded a lost claim, without making registry I/O part of the liveness
// publication path.
func (l *agentLog) localClaimAdmission() error {
	l.mu.Lock()
	lost := l.claimLost
	l.mu.Unlock()
	if lost {
		return errAgentLogClaimLost
	}
	return nil
}

// verifyClaim is the writer's admission check. It runs before every write; a
// suspect lock is renewed first, and a broken lock refuses the write for good.
func (l *agentLog) verifyClaim() error {
	l.mu.Lock()
	id, token, lost := l.claimID, l.claimToken, l.claimLost
	l.mu.Unlock()
	if lost {
		return errAgentLogClaimLost
	}
	if id == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := l.claim.Verify(ctx, kudu.VerifyRequest{LeaseID: id})
	if err != nil {
		if claimGone(err) {
			l.markClaimLost(err)
			return fmt.Errorf("%w: %v", errAgentLogClaimLost, err)
		}
		return err
	}
	if !result.Verified {
		l.markClaimLost(errors.New(result.Reason))
		return fmt.Errorf("%w: %s", errAgentLogClaimLost, result.Reason)
	}
	if result.Suspect {
		if _, err := l.claim.Renew(ctx, kudu.RenewRequest{LeaseID: id, Token: token}); err != nil {
			if claimGone(err) {
				l.markClaimLost(err)
			}
			return err
		}
	}
	return nil
}

// renewClaim is the lock heartbeat. It runs on the independent 30 s renewal
// cadence even when no liveness row is emitted.
func (l *agentLog) renewClaim() {
	l.mu.Lock()
	id, token, lost := l.claimID, l.claimToken, l.claimLost
	l.mu.Unlock()
	if lost || id == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := l.claim.Renew(ctx, kudu.RenewRequest{LeaseID: id, Token: token}); err != nil {
		if claimGone(err) {
			l.markClaimLost(err)
			l.recordFailure()
		}
	}
}

// releaseClaim gives the lock back. A lock a successor already broke is not an
// error: the token proves this writer may release it.
func (l *agentLog) releaseClaim() {
	l.mu.Lock()
	id, token := l.claimID, l.claimToken
	l.mu.Unlock()
	if id == "" || l.claim == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for attempt := 0; attempt < 3; attempt++ {
		if _, err := l.claim.Release(ctx, kudu.ReleaseRequest{LeaseID: id, Token: token}); err == nil || claimGone(err) {
			l.mu.Lock()
			l.claimID, l.claimToken = "", ""
			l.mu.Unlock()
			return
		}
		if attempt < 2 {
			time.Sleep(100 * time.Millisecond)
		}
	}
	l.recordFailure()
}

// Stop marks the instance stopping, emits the stop row and releases the claim.
func (l *agentLog) Stop(reason string, exitCode int) {
	l.stopOnce.Do(func() {
		close(l.stop)
		l.mu.Lock()
		l.stopping = true
		l.mu.Unlock()
		// The cadences stop FIRST: a tick that landed after the stop row would
		// publish the instance as live again.
		l.mu.Lock()
		started := l.started
		l.mu.Unlock()
		if started {
			<-l.done
		}
		l.mu.Lock()
		l.state = "stopping"
		l.mu.Unlock()
		_ = l.Sample()
		l.flush()
		row := runstore.SessionStopRow{
			RowHeader:   l.header(l.now()),
			Kind:        "stop",
			LiveKey:     l.liveKey,
			Reason:      reason,
			ExitCode:    exitCode,
			WallMs:      l.now().Sub(l.startedAt).Milliseconds(),
			LogFailures: l.failures.Load(),
		}
		if err := row.Validate(); err != nil {
			l.recordFailure()
		} else {
			_ = l.emit("session", row)
		}
		l.mu.Lock()
		l.closed = true
		l.mu.Unlock()
		l.releaseClaim()
	})
}

// agentScopeKey derives the instance's progress scope key. An instance id is
// launcher-supplied and need not satisfy the scope grammar, so the key is a stable
// digest of the id: the same instance always resolves to the same scope, and no id
// can carry a character the header grammar refuses.
func agentScopeKey(instance string) string {
	sum := sha256.Sum256([]byte(instance))
	return "agent-" + hex.EncodeToString(sum[:])[:24]
}

// sortedEnvNames renders the environment variable NAMES the gateway reads. Names
// only: a value never reaches a row.
func sortedEnvNames(names ...string) []string {
	seen := map[string]bool{}
	var out []string
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}
