// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

// cmd/blesbok is the loopback gateway every agent reaches for inference
// . It has two modes:
//
// - gateway: serve POST /v1/chat/completions, GET /v1/models and GET
// /healthz on a loopback listener, with a bearer token, an atomic ready
// file and a parent-process watchdog.
// - resolver (`-resolve-choice`): print one role's selected choice with no
// paid-inference call. A `price` role reads its providers' own model catalogs,
// because that is what the mode selects on; no prompt is sent to a model.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ayode-institute/blesbok/durableroot"
	"github.com/ayode-institute/blesbok/modelrouter"
	"github.com/ayode-institute/blesbok/records"
	"github.com/ayode-institute/blesbok/runstore"
)

const (
	defaultTokenEnv   = "MODELROUTER_AUTH_TOKEN"
	alternateTokenEnv = "MODELROUTER_API_KEY"
	tokenMinLength    = 16
)

// buildDate and buildRevision are stamped at link time by
// scripts/build.sh via
// `go build -ldflags "-X 'main.buildDate=…' -X 'main.buildRevision=…'"`.
//
// They MUST remain package-level `var`s under exactly these names: a `const`
// cannot be set by -ldflags -X, and renaming either one silently reverts the
// stamp to "unknown" with no build error. The gateway stamps every diagnostic
// record with them, so a recorded failure can be attributed to the build that
// produced it.
var (
	buildDate     = "unknown"
	buildRevision = "unknown"
)

// gatewayBuildIdentity reports what this binary is, for every record it writes.
// The path is the RUNNING binary, not an assumed install location: a stale
// binary is one of the hypotheses a record has to be able to settle.
func gatewayBuildIdentity() modelrouter.BuildIdentity {
	path, err := os.Executable()
	if err != nil {
		path = ""
	}
	return modelrouter.BuildIdentity{
		Gateway: "modelrouter", Path: path,
		BuildDate: buildDate, BuildRevision: buildRevision, PID: os.Getpid(),
	}
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "blesbok: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("blesbok", flag.ContinueOnError)
	configPath := flags.String("config", "agents.json", "policy configuration path")
	listen := flags.String("listen", "127.0.0.1:0", "loopback listen address")
	readyFile := flags.String("ready-file", "", "write {url,pid,start_ticks} here atomically (0600)")
	reportPath := flags.String("report", ".build/model-validation-report.json", "validation report the gateway binds to")
	parentPID := flags.Int("parent-pid", 0, "exit when this process is gone")
	tokenEnv := flags.String("token-env", defaultTokenEnv, "environment variable holding the bearer token")
	resolveChoice := flags.Bool("resolve-choice", false, "resolve one role's choice and exit (no inference call; a `price` role reads its providers' model catalogs)")
	role := flags.String("role", "", "role to resolve (with -resolve-choice)")
	format := flags.String("format", "selector", "resolve-choice output: selector|fields|flags|json")
	service := flags.Bool("service", false, "internal: serve after -resolve-choice validation")
	_ = service
	// Run attribution. Every one of these is EXPLICIT and has NO
	// default: a gateway that is not told which issue it serves records no
	// attribution at all rather than inventing one.
	attributionIssue := flags.Int64("attribution-issue", 0, "GitHub issue number this run serves (0 = not attributed; nothing is recorded)")
	attributionEntryPoint := flags.String("attribution-entry-point", "", "coordinator entry point serving the issue (run_pr_review, run_cross_check, docs-readiness, …)")
	attributionWorkPath := flags.String("attribution-work-path", "", "optional caller work path (fleet/train/car) for the attributed run")
	attributionRunID := flags.String("attribution-run-id", "", "optional caller run/session id for the attributed run")
	attributionHeaderFlags := repeatedFlag{}
	flags.Var(&attributionHeaderFlags, "attribution-header", "repeatable <slot>=<header>: the request header that carries a slot (issue, entry-point, work-path, run). Declare all four or none; none reads no per-request attribution.")
	// Agent log. Every one of these is EXPLICIT, and an absent -agent-leaf is the
	// off state: a gateway that was not told which leaf it writes records no agent
	// log rather than deriving one.
	agentLeaf := flags.String("agent-leaf", "", "absolute issue leaf inside the Sassaby mount; enables agent-log mode")
	agentReadyFile := flags.String("agent-ready-file", "", "absolute readiness document the launcher wrote for this instance (agent-log mode)")
	agentIssue := flags.Int64("agent-issue", 0, "issue this agent instance serves (agent-log mode)")
	agentIssueRef := flags.String("agent-issue-ref", "", "canonical issue this instance serves: owner/repository#number (agent-log mode)")
	agentInstance := flags.String("agent-instance", "", "instance id of this agent (agent-log mode)")
	agentPID := flags.Int("agent-pid", 0, "pid of the agent process this gateway serves (agent-log mode; omit to accept it after startup)")
	agentStep := flags.String("agent-step", "", "route step this agent is executing (agent-log mode)")
	agentRole := flags.String("agent-role", "", "agent role this instance runs (agent-log mode)")
	agentObserver := flags.Bool("agent-observer", false, "this instance is an observer and claims a slot scoped to its instance (agent-log mode)")
	agentTokenEnv := flags.String("agent-token-env", "", "environment variable holding the bearer token that may declare a deferred agent identity and pause/resume the agent liveness (agent-log mode)")
	agentIdle := flags.Duration("agent-idle-timeout", agentLogDefaultIdleTimeout, "silence after which the instance is idle and its verdict stalled (agent-log mode)")
	instructions := flags.String("instructions", "", "required instruction-bundle manifest (serve mode)")
	stateRoot := flags.String("state-root", "", "persistent root containing raw and sassaby trees")
	resumeRoot := flags.String("resume-root", "", "tree POST /v1/resume resolves recorded runs beneath (default <state-root>/raw; empty disables the endpoint)")
	sassabyRoot := flags.String("sassaby-root", "", "Sassaby mount (default <state-root>/sassaby)")
	storageRoot := flags.String("storage-root", "", "storage v2 root (<root>/<project>/<issue>/…); declares the ready row's storage block")
	stateDir := flags.String("state-dir", "", "state directory for state/liveness.json (default: legacy @liveness append)")
	logDir := flags.String("log-dir", "", "append-only telemetry directory for provider/summary JSONL (default: legacy Sassaby append)")
	redactEnv := flags.String("redact-env", "", "comma-separated extra secret environment variable names")
	recordSink := flags.String("record-sink", "", "optional http(s) endpoint that receives each committed journal line as a versioned, digested JSON body; any client may implement it")
	recordSinkTokenEnv := flags.String("record-sink-token-env", "", "environment variable holding the bearer token sent to -record-sink (never a literal)")
	traceDir := flags.String("trace-dir", "", "trace directory (default MODELROUTER_TRACE_DIR, else durable state root/traces/<pid>)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}

	cfg, err := modelrouter.LoadFile(*configPath)
	if err != nil {
		return err
	}
	if *resolveChoice {
		return resolveAndPrint(cfg, *role, *format)
	}
	if *traceDir != "" {
		return errors.New("-trace-dir is replaced by -state-root")
	}
	attributionHeaders, err := modelrouter.ParseAttributionHeaders(attributionHeaderFlags)
	if err != nil {
		return err
	}
	attribution := modelrouter.Attribution{
		IssueNumber: *attributionIssue,
		WorkPath:    *attributionWorkPath,
		EntryPoint:  *attributionEntryPoint,
		RunID:       *attributionRunID,
	}.Normalized()
	if err := attribution.Validate(); err != nil {
		return err
	}
	if *instructions == "" {
		return errors.New("-instructions <manifest.json> is required when serving")
	}
	agentLogs := agentLogOptions{
		leaf: *agentLeaf, issue: *agentIssue, issueRef: *agentIssueRef, readyFile: *agentReadyFile,
		instance: *agentInstance, step: *agentStep,
		agent: *agentRole, observer: *agentObserver,
		pid: *agentPID, parentPID: *parentPID, idleTimeout: *agentIdle,
		instructions: *instructions, storageRoot: *storageRoot, stateDir: *stateDir, logDir: *logDir,
	}
	if *agentTokenEnv != "" {
		agentLogs.controlToken = os.Getenv(*agentTokenEnv)
	}
	if agentLogs.enabled() {
		// The deferred-identity launch is handed the leaf alone; the issue it
		// serves is the number the supplied address already carries.
		if agentLogs.issue == 0 && attribution.IssueNumber == 0 {
			issue, leafErr := runstore.LeafIssue(agentLogs.leaf)
			if leafErr != nil {
				return leafErr
			}
			agentLogs.issue = issue
		}
		// ONE instance serves exactly ONE issue. Two different issues are a caller
		// bug, and no issue at all is an unattributable log, so both are refused
		// before the router exists and before any write.
		issue, err := resolveAgentLogIssue(agentLogs.issue, attribution.IssueNumber)
		if err != nil {
			return err
		}
		agentLogs.issue = issue
		// The canonical ref is the issue every row carries; its number is the
		// same issue, checked rather than assumed. The leaf check in openAgentLog
		// proves the ref against the address itself.
		if _, refIssue, refErr := runstore.ParseIssueRef(agentLogs.issueRef); refErr == nil && refIssue != issue {
			return fmt.Errorf("-agent-issue-ref %q carries #%d but this instance serves #%d; one instance serves one issue",
				agentLogs.issueRef, refIssue, issue)
		}
		names := []string{*tokenEnv, *recordSinkTokenEnv, *agentTokenEnv, defaultTokenEnv, alternateTokenEnv}
		names = append(names, strings.Split(*redactEnv, ",")...)
		for _, provider := range cfg.Providers {
			names = append(names, provider.APIKeyEnv)
		}
		agentLogs.envNames = sortedEnvNames(names...)
		if err := agentLogs.validate(); err != nil {
			return err
		}
	}
	return serve(serveOptions{
		instructions: *instructions, stateRoot: *stateRoot, sassabyRoot: *sassabyRoot, redactEnv: *redactEnv,
		resumeRoot:         *resumeRoot,
		config:             cfg,
		listen:             *listen,
		readyFile:          *readyFile,
		reportPath:         *reportPath,
		parentPID:          *parentPID,
		tokenEnv:           *tokenEnv,
		traceDir:           *traceDir,
		attribution:        attribution,
		attributionHeaders: attributionHeaders,
		recordSink:         *recordSink,
		recordSinkToken:    *recordSinkTokenEnv,
		agentLog:           agentLogs,
	})
}

// repeatedFlag collects a repeatable string flag in the order it was given.
type repeatedFlag []string

// String renders the accumulated values for help and error output.
func (r *repeatedFlag) String() string { return strings.Join(*r, ",") }

// Set appends one occurrence. An empty value is kept so the parser can refuse
// it by name rather than silently dropping a declaration.
func (r *repeatedFlag) Set(value string) error { *r = append(*r, value); return nil }

// serveOptions carries the gateway's process configuration. It exists so the
// attribution contract has ONE explicit place in the signature:
// an omitted field is the not-attributed state, never a default.
type serveOptions struct {
	instructions, stateRoot, sassabyRoot, redactEnv string
	recordSink, recordSinkToken                     string
	resumeRoot                                      string
	config                                          *modelrouter.Config
	listen                                          string
	readyFile                                       string
	reportPath                                      string
	parentPID                                       int
	tokenEnv                                        string
	traceDir                                        string
	attribution                                     modelrouter.Attribution
	attributionHeaders                              modelrouter.AttributionHeaders
	agentLog                                        agentLogOptions
}

// serviceBrokerEnabled reports whether this process may resolve a provider key
// from the local OpenCode service store when the environment variable is
// absent. It is enabled for serve and resolve modes and can be
// disabled with MODELROUTER_NO_SERVICE_BROKER=1 (tests, and an operator who
// wants env-only resolution).
func serviceBrokerEnabled() bool {
	return os.Getenv("MODELROUTER_NO_SERVICE_BROKER") != "1"
}

// newGatewayRouter builds the router every mode shares, with the broker wired
// in when enabled. A logger is optional (the gateway logs, the resolver stays
// silent). `extra` appends caller options — the resolver's cooldown lookup and
// a test's deterministic random source — after the mode's own.
func newGatewayRouter(cfg *modelrouter.Config, logf func(modelrouter.RoutingEvent), extra ...modelrouter.RouterOption) *modelrouter.Router {
	options := []modelrouter.RouterOption{}
	if serviceBrokerEnabled() {
		options = append(options, modelrouter.WithServiceCredentialBroker())
	}
	if logf != nil {
		options = append(options, modelrouter.WithLogger(logf))
	}
	options = append(options, extra...)
	return modelrouter.NewRouter(cfg, options...)
}

// resolveAndPrint implements the deterministic creation-time resolver. It
// makes NO selection decision of its own: it hands the file-recorded cooldown
// list to the router as a CooldownLookup and prints whatever
// Router.ResolveChoice resolves, so the CLI and the gateway share one
// selection authority and `selection: random` is honoured here too. It contacts
// no provider.
func resolveAndPrint(cfg *modelrouter.Config, role, format string, extra ...modelrouter.RouterOption) error {
	if role == "" {
		return errors.New("-resolve-choice requires -role <role>")
	}
	cooldown := readCooldownFile()
	options := []modelrouter.RouterOption{modelrouter.WithCooldownLookup(func(profile modelrouter.ResolvedProfile) (string, bool) {
		return "provider is cooling down", cooldown[profile.Provider]
	})}
	options = append(options, extra...)
	router := newGatewayRouter(cfg, nil, options...)
	selected, _, err := router.ResolveChoice(role)
	if err != nil {
		return err
	}
	effort := selected.Effort()
	switch format {
	case "selector":
		if effort == "" {
			fmt.Printf("%s/%s\n", selected.Provider, selected.Profile)
		} else {
			fmt.Printf("%s/%s#%s\n", selected.Provider, selected.Profile, effort)
		}
	case "fields":
		fmt.Printf("%s\t%s\t%s\n", selected.Provider, selected.Profile, effort)
	case "flags":
		if effort == "" {
			fmt.Printf("--opencode-model %s/%s\n", selected.Provider, selected.Profile)
		} else {
			fmt.Printf("--opencode-model %s/%s --opencode-variant %s\n", selected.Provider, selected.Profile, effort)
		}
	case "json":
		encoded, err := json.MarshalIndent(map[string]any{
			"role": role, "provider": selected.Provider, "profile": selected.Profile,
			"model": selected.ModelID, "effort": effort,
		}, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(encoded))
	default:
		return fmt.Errorf("unknown -format %q (selector|fields|flags|json)", format)
	}
	return nil
}

// readCooldownFile reads the optional local cooldown list. It is a DATA SOURCE,
// not a decision: the resolver hands the result to the router as a
// CooldownLookup. Absent state means "nothing is cooling down" — there is no
// default path, so an unset or unreadable path yields an empty map and the
// resolver keeps no cross-invocation state of its own.
func readCooldownFile() map[string]bool {
	cooldown := map[string]bool{}
	path := os.Getenv("MODELROUTER_COOLDOWN_FILE")
	if path == "" {
		return cooldown
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return cooldown
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		cooldown[line] = true
	}
	return cooldown
}

func serve(options serveOptions) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if options.parentPID > 0 {
		parent, err := modelrouter.ReadProducerIdentity("", options.parentPID)
		if err != nil {
			return fmt.Errorf("parent %d identity: %w", options.parentPID, err)
		}
		go watchParent(ctx, stop, parent)
	}
	return serveHTTP(ctx, options)
}

// serveHTTP is the testable gateway body: the caller owns the lifecycle
// context, so a test can stop the server without signalling the process.
func serveHTTP(ctx context.Context, options serveOptions) (serveErr error) {
	cfg := options.config
	if err := verifyLaunchBinding(cfg, options.reportPath); err != nil {
		return err
	}
	token, err := gatewayToken(options.tokenEnv)
	if err != nil {
		return err
	}
	var audit *runAudit
	logf := func(format string, args ...any) { fmt.Fprintf(os.Stderr, format+"\n", args...) }
	if options.instructions != "" {
		audit, err = openAudit(options, token)
		if err != nil {
			return err
		}
		defer audit.store.Close()
		defer func() { audit.record("events", map[string]any{"kind": "stopped"}) }()
		options.traceDir = audit.store.Dir
		logf = audit.logf
	}
	// The trace recorder is built BEFORE the router: every attempt is written to
	// attempts.jsonl through it, so the machine-readable artifact can never be
	// poorer than the human line. It writes into the RESOLVED trace
	// directory: `-trace-dir` / MODELROUTER_TRACE_DIR may pin a
	// gateway elsewhere, and the attribution record written below must land in
	// the SAME directory as the calls and errors rows it attributes — otherwise
	// the ingest would join an issue to a directory nothing was traced into.
	//
	// EVERY SOURCE IS VALIDATED HERE. `-trace-dir`
	// used to be accepted as long as it was non-empty, and
	// MODELROUTER_TRACE_DIR was returned unvalidated by the resolver, so either
	// could start a gateway whose calls, errors, attempts and payloads were
	// written to tmpfs — or into a checkout's `.artifacts` tree, which a worktree
	// sweep deletes. The selected directory is therefore run through the shared
	// symlink-aware durability rule no matter which input produced it, and the
	// refusal names that input.
	traceDirectory, traceSource, traceRefusal := modelrouter.ResolveTraceDirectory(os.Getenv)
	if flagTraceDir := strings.TrimSpace(options.traceDir); flagTraceDir != "" {
		traceDirectory, traceSource = filepath.Clean(flagTraceDir), "-trace-dir"
		traceRefusal = modelrouter.ValidateTraceDirectory(traceDirectory)
	}
	if traceRefusal != "" {
		return fmt.Errorf("refusing the %s trace directory %q (%s): a trace is an attribution record, "+
			"so it must survive a reboot; set -trace-dir / %s to an absolute disk-backed directory "+
			"outside tmpfs and outside a checkout's .artifacts tree, or unset it to use the canonical "+
			"durable root's traces/<pid> directory (override the root with %s) (issue #7729)",
			traceSource, traceDirectory, traceRefusal, modelrouter.TraceDirectorySourcePin, durableroot.EnvVar)
	}
	// an unresolvable durable root yields NO trace directory rather
	// than a /tmp fallback. Starting anyway would write an attribution record
	// that cannot survive a reboot — the exact defect this refuses — so the
	// gateway fails closed and names the override that fixes it.
	if traceDirectory == "" {
		return fmt.Errorf("no durable trace root: %s, XDG_STATE_HOME and HOME are all unusable; "+
			"set %s to a disk-backed path (tmpfs is refused)",
			durableroot.EnvVar, durableroot.EnvVar)
	}
	recorder := &modelrouter.PayloadRecorder{Dir: traceDirectory}
	var extra []modelrouter.RouterOption
	if audit != nil {
		raw, e := audit.store.RunReference()
		if e != nil {
			return e
		}
		revision := records.Unknown("build revision unavailable")
		if value := gatewayBuildIdentity().BuildRevision; value != "" && value != "unknown" {
			revision = records.Known(value)
		}
		lifecycle, e := modelrouter.StartGatewayLifecycle(audit.store, raw, records.Known(audit.role), revision)
		if e != nil {
			return e
		}
		defer func() { serveErr = errors.Join(serveErr, lifecycle.CloseWithError(serveErr)) }()
		extra = append(extra, modelrouter.WithLifecycle(lifecycle))
		recorder.EventSink = audit.store.Record
		recorder.PayloadSink = audit.payload
		extra = append(extra, modelrouter.WithTransportDecorator(func(base http.RoundTripper) http.RoundTripper { return &auditedTransport{base: base, audit: audit} }), modelrouter.WithObserver(audit.record))
	}

	// Every provider attempt is projected into the run's `modelrouter` collection,
	// which the store exposes as the @modelrouter table: one JSONL record per
	// attempt, addressable field by field — `@modelrouter[_last].<field>`,
	// `@modelrouter._count`, `@modelrouter[0]` — instead of being readable only by
	// seeking into a journal segment. The raw provider bytes stay in
	// the payload collection; the record references them rather than embedding
	// them, so the table cannot grow into the per-file byte bound.
	attemptRecorder := recorder.AppendAttemptRecord
	if audit != nil {
		attemptRecorder = func(record modelrouter.AttemptRecord) {
			recorder.AppendAttemptRecord(record)
			audit.record("modelrouter", record)
		}
	}
	// The agent log is opened BEFORE the router: its declared locations are
	// validated against this run's own id, its live claim is taken, and its ready
	// row is written, so a launch that cannot address its leaf writes nothing.
	var agent *agentLog
	if options.agentLog.enabled() {
		if audit == nil {
			return errors.New("agent-log mode needs a run store; -agent-leaf requires -instructions")
		}
		opts := options.agentLog
		opts.root = audit.mount
		agent, err = openAgentLog(audit.store, opts)
		if err != nil {
			return err
		}
		defer agent.Stop("shutdown", 0)
		// A row that cannot be published is COUNTED, never fatal (D8): an instance
		// whose leaf is unwritable still serves inference, and its stop row reports
		// how many writes were lost. The one agent-log refusal that does stop a
		// launch is a live claim, taken above.
		if readyErr := agent.ready(); readyErr != nil {
			logf("blesbok: agent log ready row not published: %v", readyErr)
		}
		extra = append(extra, modelrouter.WithDeltaObserver(agent.ObserveFrame))
		previous := attemptRecorder
		attemptRecorder = func(record modelrouter.AttemptRecord) {
			previous(record)
			agent.Attempt(record)
		}
	}
	if audit != nil && agent != nil {
		// The audit handler is built after this and reads the field per request.
		audit.observeRequest = agent.ObserveRequest
	}
	extra = append(extra, modelrouter.WithAttemptRecorder(attemptRecorder), modelrouter.WithAttemptRequestRecorder(recorder.RecordAttemptRequest), modelrouter.WithBuildIdentity(gatewayBuildIdentity()))
	router := newGatewayRouter(cfg, func(event modelrouter.RoutingEvent) {
		logf("%s", event.LogLine())
		if audit != nil {
			audit.record("providers", event)
		}
	}, extra...)
	server, err := modelrouter.NewServer(cfg, router, token)
	if err != nil {
		return err
	}
	if agent != nil {
		if err = server.SetAgentLogScope(agentScopeKey(options.agentLog.instance), audit.role); err != nil {
			return err
		}
		defer server.CloseAgentLogScope()
		agent.SetFrameGate(server.AdmitFrame, func() uint64 { return server.AgentLogSnapshot().Sequence })
		agent.SetActiveRequestSource(func() int { return server.AgentLogSnapshot().Active })
		go agent.run()
	}
	server.SetTrace(recorder)
	// A resume addresses an EARLIER run, so it resolves beneath the tree that
	// holds all runs rather than beneath this run's own recorder directory.
	if options.resumeRoot != "" {
		server.SetResumeRoot(options.resumeRoot)
	} else if options.stateRoot != "" {
		server.SetResumeRoot(filepath.Join(options.stateRoot, "raw"))
	}
	if audit != nil {
		server.SetRole(audit.role)
	}
	// the run's trace reference is written HERE, before the
	// listener exists and therefore before any call can be made. A run that
	// dies — at startup, mid-stream, or in the review harness above this
	// gateway — has already left its issue-attributed trace directory behind,
	// which is the only state in which attribution is worth anything. This
	// pre-write cannot carry a join key (no request exists yet); the first
	// attributed call appends ONE refinement line for the same run carrying its
	// first request id, so the run is both attributable at death AND joinable
	// once it calls. A write failure refuses the launch rather than serving
	// calls that look attributed.
	attributionRecorder := &modelrouter.AttributionRecorder{Dir: traceDirectory}
	if audit != nil {
		attributionRecorder.EventSink = audit.store.Record
	}
	attributionRecorded := false
	if options.attribution.Known() {
		if _, written, recordErr := attributionRecorder.RecordAttribution(
			options.attribution, "", modelrouter.AttributionSourceLauncher, ""); recordErr != nil {
			return recordErr
		} else if written {
			attributionRecorded = true
		}
	} else {
		logf(
			"modelrouter: attribution NOT recorded: this gateway was not told which issue it serves "+
				"(trace directory %s is unattributed; pass -attribution-issue and -attribution-entry-point, "+
				"or declare -attribution-header and let the caller send it per request)", traceDirectory)
	}
	server.SetAttribution(attributionRecorder, options.attribution, func(format string, logArgs ...any) {
		logf("modelrouter: "+format, logArgs...)
	})
	server.SetAttributionHeaders(options.attributionHeaders)
	if options.attributionHeaders.Empty() {
		logf("modelrouter: per-request attribution is OFF: no -attribution-header was declared, so no request header is read")
	}
	listener, err := net.Listen("tcp", options.listen)
	if err != nil {
		return fmt.Errorf("listen %q: %w", options.listen, err)
	}
	defer listener.Close()
	address := listener.Addr().String()
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("listener address %q: %w", address, err)
	}
	if !isLoopbackHost(host) {
		return fmt.Errorf("listener %q is not loopback; the gateway only binds the local machine", address)
	}
	url := "http://" + net.JoinHostPort(host, port)
	if options.readyFile != "" {
		if err := writeReadyFile(options.readyFile, url, traceDirectory, options.attribution, attributionRecorded); err != nil {
			return err
		}
		defer os.Remove(options.readyFile)
	}
	var handler http.Handler = server.Handler()
	if audit != nil {
		handler = audit.handler(handler)
	}
	// The gate is outermost, so an undeclared agent cannot reach the audit
	// handler, the router, the health check or any future route either. It also
	// serves the launcher's pause/resume control for immediate-pid launches.
	if agent != nil {
		handler = agent.gate(handler)
	}
	httpServer := &http.Server{Handler: handler, ReadHeaderTimeout: 15 * time.Second}

	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		// Release the agent-log claim as part of teardown: the next step starts
		// as soon as this gateway exits its body, and it must not wait behind
		// HTTP drain for this instance's issue-scoped lock.
		if agent != nil {
			go agent.Stop("shutdown", 0)
		}
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdown); err != nil {
			_ = httpServer.Close()
		}
	}()
	logf("blesbok: listening on %s", url)
	if err := httpServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	if ctx.Err() != nil {
		<-shutdownDone
	}
	return nil
}

// gatewayToken reads the bearer token. There is no default token and no
// generated one: a gateway without a token would accept any local process.
func gatewayToken(name string) (string, error) {
	for _, candidate := range []string{name, alternateTokenEnv} {
		token := strings.TrimSpace(os.Getenv(candidate))
		if token == "" {
			continue
		}
		if len(token) < tokenMinLength {
			return "", fmt.Errorf("%s must be at least %d characters", candidate, tokenMinLength)
		}
		for _, character := range token {
			if character < 33 || character > 126 {
				return "", fmt.Errorf("%s contains whitespace or control characters", candidate)
			}
		}
		return token, nil
	}
	return "", fmt.Errorf("no bearer token configured; set %s to at least %d characters", name, tokenMinLength)
}

// verifyLaunchBinding refuses a gateway whose validation report is absent,
// stale, mismatched, incomplete or diagnostically failed — unless the operator
// explicitly opted into an offline report (non-CI). There is NO environment
// escape hatch: a test must present a real report, exactly as a production
// launch does.
func verifyLaunchBinding(cfg *modelrouter.Config, reportPath string) error {
	if os.Getenv("MODEL_CATALOG_MODE") == modelrouter.ModeOffline && os.Getenv("CI") == "" && os.Getenv("GITHUB_ACTIONS") == "" {
		fmt.Fprintf(os.Stderr, "WARNING: gateway launch accepted an offline catalog mode by explicit operator override\n")
		return nil
	}
	return modelrouter.VerifyReport(reportPath, cfg.Digest())
}

// writeReadyFile publishes {"url","pid","start_ticks","trace_dir",…} atomically
// at 0600, in a 0700 directory, so a launcher can read a complete document or
// none.
//
// trace_dir and the attribution state are published here because
// the launcher that knows the issue is the process that needs the run's trace
// directory: it is the value a call site records against the issue, and a run
// must not have to guess it from a pid.
func writeReadyFile(path, url, traceDir string, attribution modelrouter.Attribution, attributed bool) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("ready file directory: %w", err)
	}
	startTicks, err := processStartTicks(os.Getpid())
	if err != nil {
		return err
	}
	// the gateway declares its FIRST PARENT's identity, which the
	// daemon verifies against its own /proc read of that hop. The declaration
	// never aims the ownership check; it is only compared. An absent or
	// unreadable parent publishes 0 — never a guess — and the daemon then
	// refuses `gateway_ready_mismatch`, because a successful row must name the
	// gateway's first hop.
	parentPID, parentTicks := readyFileParentIdentity()
	document := map[string]any{"url": url, "pid": os.Getpid(), "start_ticks": startTicks,
		"trace_dir": traceDir, "attribution_recorded": attributed,
		"parent_pid": parentPID, "parent_start_ticks": parentTicks}
	if attributed {
		document["issue_number"] = attribution.IssueNumber
		document["entry_point"] = attribution.EntryPoint
		document["run_id"] = attribution.RunID
	}
	data, err := json.Marshal(document)
	if err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(path), ".ready-*")
	if err != nil {
		return fmt.Errorf("ready file temp: %w", err)
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	if err := temp.Chmod(0o600); err != nil {
		temp.Close()
		return err
	}
	if _, err := temp.Write(append(data, '\n')); err != nil {
		temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempName, path); err != nil {
		return fmt.Errorf("ready file publish: %w", err)
	}
	return nil
}

// readyFileParentIdentity is the FIRST PARENT's declaration for the ready file
// : the parent pid and its /proc start ticks. An absent or
// unreadable parent publishes pid 0 and ticks "0" — never a guess — and the
// daemon then refuses gateway_ready_mismatch, because a successful registration
// must name the gateway's first hop.
func readyFileParentIdentity() (int, string) {
	parentPID := os.Getppid()
	return parentPID, readyFileParentTicks(parentPID)
}

// readyFileParentTicks is readyFileParentIdentity's tick read, split out so the
// unreadable-parent path is directly testable.
func readyFileParentTicks(parentPID int) string {
	ticks, err := processStartTicks(parentPID)
	if err != nil {
		return "0"
	}
	return ticks
}

// processStartTicks reads field 22 of /proc/<pid>/stat, which detects PID
// reuse (the same signal the coordinator uses).
func processStartTicks(pid int) (string, error) {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return "", fmt.Errorf("process start identity: %w", err)
	}
	end := strings.LastIndex(string(data), ")")
	if end < 0 {
		return "", errors.New("process start identity: malformed stat")
	}
	fields := strings.Fields(string(data)[end+1:])
	if len(fields) < 20 {
		return "", errors.New("process start identity: short stat")
	}
	if _, err := strconv.ParseUint(fields[19], 10, 64); err != nil {
		return "", errors.New("process start identity: non-numeric starttime")
	}
	return fields[19], nil
}

// watchParent exits the gateway when the launcher process it was started with
// disappears or its PID is reused, so an orphaned gateway can never hold a
// loopback port or renew the issue's agent-log claim forever.
func watchParent(ctx context.Context, stop context.CancelFunc, parent modelrouter.ProducerIdentity) {
	watchParentEvery(ctx, stop, parent, "/proc", 2*time.Second)
}

func watchParentEvery(ctx context.Context, stop context.CancelFunc, parent modelrouter.ProducerIdentity, procRoot string, interval time.Duration) {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if parentGone(procRoot, parent) {
				fmt.Fprintf(os.Stderr, "modelrouter: parent %d is gone or replaced; shutting down\n", parent.PID)
				stop()
				return
			}
		}
	}
}

// parentGone compares the live process with the identity captured at startup.
// A vanished, recycled (different start ticks or boot id), zombie or unreadable
// parent is gone; PID existence alone is not evidence that the launcher lives.
func parentGone(procRoot string, parent modelrouter.ProducerIdentity) bool {
	if parent.PID <= 0 {
		return false
	}
	current, err := modelrouter.ReadProducerIdentity(procRoot, parent.PID)
	if err != nil {
		return true
	}
	if current.StartTicks != parent.StartTicks || current.BootID != parent.BootID {
		return true
	}
	data, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(parent.PID), "stat"))
	if err != nil {
		return true
	}
	text := string(data)
	end := strings.LastIndex(text, ")")
	if end < 0 || end+2 >= len(text) {
		return true
	}
	switch text[end+2] {
	case 'Z', 'X', 'x':
		return true
	}
	return false
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// randomToken is used by tests and by an operator generating a token; it is
// never used as an implicit default.
func randomToken() (string, error) {
	buffer := make([]byte, 32)
	if _, err := rand.Read(buffer); err != nil {
		return "", err
	}
	return hex.EncodeToString(buffer), nil
}
