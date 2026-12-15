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
)

const (
	// agentLogWindow is the delta-window cadence: one row per request per window.
	agentLogWindow = 5 * time.Second
	// agentLogTick is the liveness cadence. It is a CEILING: a state change emits
	// immediately, so a watchdog reading ._last never needs to wait for a tick.
	agentLogTick = 10 * time.Second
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

	mu         sync.Mutex
	windows    map[string]*deltaWindow
	chars      runstore.ClassChars
	frames     int64
	state      string
	lastGrowth time.Time
	startedAt  time.Time
	turns      int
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
	// admit is the gateway's frame-identity gate. The agent log asks it rather
	// than keeping a second gate, so "new work" means one thing in both places.
	admit    func(modelrouter.FrameIdentity, modelrouter.DeltaCounts) bool
	liveLink bool
	link     string
	liveRoot string
	// started says the cadence goroutine is running, so Stop knows whether there
	// is a goroutine to drain before it publishes the stop row.
	started bool

	failures atomic.Int64
	// endedToolCalls is nil until a tool-lifecycle feed exists. The verdict never
	// depends on it (D3), so its absence is stated, never zero-filled.
	endedToolCalls *int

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
		liveRoot:    filepath.Join(options.root, "_locks"),
		link:        filepath.Join(options.root, "_locks", liveKey),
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
	log.link, err = filepath.Abs(log.link)
	if err != nil {
		return nil, err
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
	if err = log.claim(); err != nil {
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
		LiveLink:          l.liveLink,
		LiveKey:           filepath.Base(l.link),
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
		RowHeader: l.header(now), Kind: "bound", LiveKey: filepath.Base(l.link),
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

// verdictFor is the ONE liveness rule: process liveness first, then silence.
// Both the row this file publishes and the summary row written at a turn boundary
// ask it, so the two cannot disagree about the same instant.
func verdictFor(alive bool, state string, idle, timeout time.Duration) string {
	switch {
	case !alive:
		return "dead"
	case state == "idle" && idle >= timeout:
		return "stalled"
	}
	return "working"
}

// verdictNow reads the verdict for the current instant.
func (l *agentLog) verdictNow(now time.Time) string {
	alive := l.processAlive()
	l.mu.Lock()
	state, idle := l.state, now.Sub(l.lastGrowth)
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
	l.mu.Lock()
	idle := now.Sub(l.lastGrowth)
	// The observer's state is PRESERVED: it is the only place that knows whether
	// the growth was model prose (`thinking`) or tool arguments (`tool_input`).
	// Sampling overrides it only for the two facts it owns: silence and death.
	state := l.state
	if !alive {
		state = "idle"
	} else if state != "stopping" {
		if idle >= l.options.idleTimeout {
			state = "idle"
		} else if state == "starting" && l.frames > 0 {
			state = "thinking"
		}
	}
	l.state = state
	verdict := verdictFor(alive, state, idle, l.options.idleTimeout)
	var sequence uint64
	if l.progressSource != nil {
		sequence = l.progressSource()
	}
	snapshot := runstore.SinceStart{
		ReasoningChars: l.chars.Reasoning, ContentChars: l.chars.Content,
		ToolArgChars: l.chars.ToolArgs, Frames: l.frames,
		EndedToolCalls: l.endedToolCalls, Turns: l.turns,
	}
	pid := l.pid
	lastGrowth := l.lastGrowth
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
		RowHeader:      l.header(now),
		PID:            pid,
		SessionID:      sessionID,
		State:          state,
		Verdict:        verdict,
		ProgressSeq:    sequence,
		LastProgressAt: lastGrowth.UTC().Format(time.RFC3339Nano),
		SinceStart:     snapshot,
		Message:        message,
		Model:          model,
		IdleMs:         idle.Milliseconds(),
		LogFailures:    l.failures.Load(),
	}
	if err := row.Validate(); err != nil {
		l.recordFailure()
		return err
	}
	return l.emit("liveness", row)
}

// SetFrameGate installs the gateway's frame-identity gate and the reader for its
// content sequence.
func (l *agentLog) SetFrameGate(admit func(modelrouter.FrameIdentity, modelrouter.DeltaCounts) bool, sequence func() uint64) {
	l.mu.Lock()
	l.admit = admit
	l.progressSource = sequence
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

// run drives the two cadences until Stop closes the writer.
func (l *agentLog) run() {
	l.mu.Lock()
	l.started = true
	l.mu.Unlock()
	defer close(l.done)
	window := time.NewTicker(agentLogWindow)
	defer window.Stop()
	tick := time.NewTicker(agentLogTick)
	defer tick.Stop()
	for {
		select {
		case <-window.C:
			l.flush()
		case <-tick.C:
			_ = l.Sample()
		case <-l.sample:
			_ = l.Sample()
		case <-l.stop:
			return
		}
	}
}

// claim takes the live link, refusing only when another LIVE instance holds it.
func (l *agentLog) claim() error {
	if err := os.MkdirAll(l.liveRoot, 0700); err != nil {
		l.recordFailure()
		return nil
	}
	target, err := filepath.Rel(filepath.Dir(l.link), l.leaf)
	if err != nil {
		l.recordFailure()
		return nil
	}
	if info, err := os.Lstat(l.link); err == nil {
		switch {
		case info.Mode()&os.ModeSymlink == 0:
			return fmt.Errorf("%w: %s is not a link", ErrAgentLogClaim, l.link)
		case !l.staleClaim():
			return fmt.Errorf("%w: %s is held by a live instance", ErrAgentLogClaim, l.link)
		default:
			if err := os.Remove(l.link); err != nil {
				return fmt.Errorf("%w: %v", ErrAgentLogClaim, err)
			}
		}
	}
	if err := os.Symlink(target, l.link); err != nil {
		l.recordFailure()
		return nil
	}
	l.mu.Lock()
	l.liveLink = true
	l.mu.Unlock()
	return nil
}

// staleClaim reports whether the existing claim's target has stopped. An
// unreadable or absent target is stale: a claim nobody can resolve is a claim
// nobody is honouring. The owner record names the instance that took the claim,
// so the liveness verdict read here is that instance's, not whichever instance
// wrote the shared state last.
func (l *agentLog) staleClaim() bool {
	target := l.linkTarget()
	if target == "" {
		return true
	}
	key := filepath.Base(l.link)
	kind, instance, stateDir, host, pid := sessionClaimProcess(target, key)
	if kind == "" {
		// An older claim, or a claim whose session row has scrolled out of the
		// tail. Fall back to the collection's last verdict; a claim that cannot
		// name its instance must not be replaced while the leaf still looks live.
		data, err := readTail(filepath.Join(target, "@liveness"))
		if err != nil {
			return true
		}
		verdict := lastVerdict(data)
		return verdict != "working" && verdict != "stalled"
	}
	if kind == "stop" {
		return true
	}
	if instance == "" {
		// A ready row that names no instance is not proof of death.
		return false
	}
	if stateDir != "" {
		// A v2 claim's liveness lives in state/liveness.json. The snapshot is
		// shared by every instance on the issue, so only a row naming THIS
		// instance can decide the claim; anything else is not evidence of death.
		// The ready/bound row still proves the instance started, so a missing
		// snapshot leaves the claim live.
		row, ok := readLivenessSnapshot(filepath.Join(stateDir, "liveness.json"))
		if !ok || row.Instance != instance {
			// The snapshot cannot speak for this holder. Its session row can, but
			// only from the host that wrote it: an instance that died before
			// publishing would otherwise hold the leaf against every later step,
			// while a pid that lives on another machine proves nothing here.
			if claimHolderGone(l.procRoot, host, l.store.Host(), pid) {
				return true
			}
			return false
		}
		return !livenessClaimLive(row, time.Now())
	}
	data, err := readTail(filepath.Join(target, "@liveness"))
	if err != nil {
		return true
	}
	verdict := lastInstanceVerdict(data, instance)
	return verdict != "working" && verdict != "stalled"
}

// livenessSnapshot is the single JSON object state/liveness.json holds.
type livenessSnapshot struct {
	Instance string `json:"instance"`
	Verdict  string `json:"verdict"`
	TS       string `json:"ts"`
}

// claimLivenessStaleAfter is how old a working liveness snapshot may be before
// it stops proving that its claim is live. The snapshot is written on a short
// background cadence, so a much older one belongs to a process that stopped
// without a stop row (a killed step) and must not pin the leaf's claim forever.
const claimLivenessStaleAfter = 90 * time.Second

// claimHolderGone reports whether a claim's session row proves its holder
// stopped: the row named a pid, was written on this host, and /proc carries no
// process with that pid. A pid from another host cannot be judged from this
// host's table, and a row that names no pid proves nothing, so both stay live.
// A pid that exists is alive by this test even if the number was recycled, which
// keeps the rule the conservative one: only absence reaps.
func claimHolderGone(procRoot, host, localHost string, pid int) bool {
	if pid <= 0 || host == "" || localHost == "" || host != localHost {
		return false
	}
	if procRoot == "" {
		procRoot = "/proc"
	}
	_, err := os.Stat(filepath.Join(procRoot, strconv.Itoa(pid)))
	return errors.Is(err, os.ErrNotExist)
}

// livenessClaimLive reports whether a snapshot still proves a live claim. A
// terminal verdict is never live; a working or stalled verdict is live only
// while its snapshot is fresh. A snapshot with no readable timestamp cannot
// prove liveness.
func livenessClaimLive(row livenessSnapshot, now time.Time) bool {
	if row.Verdict != "working" && row.Verdict != "stalled" {
		return false
	}
	stamp, err := time.Parse(time.RFC3339Nano, row.TS)
	if err != nil {
		return false
	}
	return now.Sub(stamp) <= claimLivenessStaleAfter
}

// readLivenessSnapshot reads a complete snapshot. A partial, absent or
// unexpected file is not evidence: the caller treats it as unknown rather than
// dead.
func readLivenessSnapshot(path string) (livenessSnapshot, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return livenessSnapshot{}, false
	}
	var row livenessSnapshot
	if json.Unmarshal(data, &row) != nil || row.Verdict == "" {
		return livenessSnapshot{}, false
	}
	return row, true
}

// sessionClaim returns the newest session row written by the holder of one claim
// key, including the storage block that says where its liveness lives. The
// @session collection is shared by the worker and its observers, so the row is
// selected by liveKey rather than by position.
func sessionClaim(leaf, key string) (kind, instance, stateDir string) {
	kind, instance, stateDir, _, _ = sessionClaimProcess(leaf, key)
	return kind, instance, stateDir
}

// sessionClaimProcess is sessionClaim and the facts that can settle a claim the
// snapshot cannot speak for: the pid the holder recorded, and the host that
// recorded it. A pid is only meaningful on the machine whose table it came from,
// so the host travels with it. An instance that binds and dies before publishing
// has no snapshot of its own, and the shared file would keep its claim alive for
// ever.
func sessionClaimProcess(leaf, key string) (kind, instance, stateDir, host string, pid int) {
	data, err := readTail(filepath.Join(leaf, "@session"))
	if err != nil {
		// An ordinary directory fixture writes the selector literally; a Sassaby
		// mount serves the collection under `@session`. Both are the same file.
		data, err = readTail(filepath.Join(leaf, "@session[_count]"))
	}
	if err != nil {
		return "", "", "", "", 0
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	found := false
	for index := len(lines) - 1; index >= 0; index-- {
		var row struct {
			Kind     string `json:"kind"`
			Host     string `json:"host"`
			LiveKey  string `json:"liveKey"`
			Instance string `json:"instance"`
			PID      int    `json:"pid"`
			Storage  *struct {
				StateDir string `json:"stateDir"`
			} `json:"storage"`
		}
		if json.Unmarshal([]byte(strings.TrimSpace(lines[index])), &row) != nil || row.LiveKey != key {
			continue
		}
		if !found {
			// The kind, instance, host and pid come from the NEWEST row for this
			// claim; the storage block may sit on an older ready row, because a
			// bound row restates only the deferred facts.
			kind, instance, host, pid, found = row.Kind, row.Instance, row.Host, row.PID, true
		}
		if row.Storage != nil && row.Storage.StateDir != "" {
			return kind, instance, row.Storage.StateDir, host, pid
		}
	}
	return kind, instance, "", host, pid
}

// readTail reads the bounded end of a collection. Claim checks run at startup,
// and the newest rows they need are at the end of a collection that grows for
// the life of the issue.
func readTail(path string) ([]byte, error) {
	const window = 64 << 10
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	start := info.Size() - window
	if start < 0 {
		start = 0
	}
	if _, err := file.Seek(start, io.SeekStart); err != nil {
		return nil, err
	}
	return io.ReadAll(io.LimitReader(file, window))
}

func (l *agentLog) linkTarget() string {
	current, err := os.Readlink(l.link)
	if err != nil {
		return ""
	}
	if !filepath.IsAbs(current) {
		current = filepath.Join(filepath.Dir(l.link), current)
	}
	return filepath.Clean(current)
}

// lastVerdict reads the verdict of the last liveness row in a collection's
// bytes.
func lastVerdict(data []byte) string {
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	for index := len(lines) - 1; index >= 0; index-- {
		var row struct {
			Verdict string `json:"verdict"`
		}
		if json.Unmarshal([]byte(lines[index]), &row) == nil && row.Verdict != "" {
			return row.Verdict
		}
	}
	return ""
}

// lastInstanceVerdict reads the newest liveness row belonging to one instance.
// A shared leaf interleaves instances; the newest row as a whole may belong to
// an observer, so the claim must select by identity rather than by position.
func lastInstanceVerdict(data []byte, instance string) string {
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	for index := len(lines) - 1; index >= 0; index-- {
		var row struct {
			Instance string `json:"instance"`
			Verdict  string `json:"verdict"`
		}
		if json.Unmarshal([]byte(lines[index]), &row) != nil {
			continue
		}
		if row.Instance == instance && row.Verdict != "" {
			return row.Verdict
		}
	}
	return ""
}

// Stop marks the instance stopping, emits the stop row and releases the claim.
func (l *agentLog) Stop(reason string, exitCode int) {
	l.stopOnce.Do(func() {
		close(l.stop)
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
			LiveKey:     filepath.Base(l.link),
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
		if l.linkTarget() == l.leaf {
			if err := os.Remove(l.link); err != nil {
				l.recordFailure()
			}
		}
		l.mu.Lock()
		l.liveLink = false
		l.mu.Unlock()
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
