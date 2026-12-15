// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ayode-institute/blesbok/modelrouter"
)

func deferredAgentFixture(t *testing.T) *agentLog {
	t.Helper()
	options, store := agentLogFixture(t)
	options.pid = 0
	options.parentPID = os.Getpid()
	options.controlToken = strings.Repeat("k", 32)
	log, err := openAgentLog(store, options)
	if err != nil {
		t.Fatal(err)
	}
	return log
}

func childIdentity(t *testing.T) (*exec.Cmd, modelrouter.ProducerIdentity) {
	t.Helper()
	command := exec.Command("/bin/sleep", "30")
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = command.Process.Kill()
		_ = command.Wait()
	})
	identity, err := modelrouter.ReadProducerIdentity("", command.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	return command, identity
}

// The deferred launch starts closed, accepts its own agent, and refuses a pid
// that is not a descendant of the launcher.
func TestDeferredAgentIdentityAcceptsOnlyTheLaunchersProcess(t *testing.T) {
	log := deferredAgentFixture(t)
	if log.Declared() {
		t.Fatal("a deferred launch reported a declared agent")
	}
	if !log.processAlive() {
		t.Fatal("a deferred launch reported the not-yet-started agent dead")
	}
	command, identity := childIdentity(t)

	// The launcher itself is not its own agent.
	if err := log.DeclareAgent(modelrouter.ProducerIdentity{PID: os.Getpid(),
		StartTicks: 1, BootID: identity.BootID}); !errors.Is(err, ErrAgentIdentity) && !errors.Is(err, ErrAgentNotOwned) {
		t.Fatalf("the launcher pid was not refused: %v", err)
	}

	if err := log.DeclareAgent(identity); err != nil {
		t.Fatalf("a child of the launcher was refused: %v", err)
	}
	if !log.Declared() || !log.processAlive() {
		t.Fatal("the accepted agent is not the live declared process")
	}
	// The ready row could not know the deferred pid; the bound row states it.
	var bound map[string]json.RawMessage
	for _, row := range leafRows(t, log.leaf, "session") {
		if rowString(t, row, "kind") == "bound" {
			bound = row
		}
	}
	if bound == nil {
		t.Fatal("the declared pid was not published as a bound row")
	}
	if pid := rowInt(t, bound, "pid"); pid != int64(identity.PID) {
		t.Fatalf("bound pid = %d, want %d", pid, identity.PID)
	}
	// Same identity is idempotent; a different one is a conflict.
	if err := log.DeclareAgent(identity); err != nil {
		t.Fatalf("the same declaration was not idempotent: %v", err)
	}
	sibling, siblingIdentity := childIdentity(t)
	if err := log.DeclareAgent(siblingIdentity); !errors.Is(err, ErrAgentConflict) {
		t.Fatalf("a second agent was accepted: %v", err)
	}
	_ = sibling

	if err := command.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = command.Wait()
	deadline := time.Now().Add(2 * time.Second)
	for log.processAlive() {
		if time.Now().After(deadline) {
			t.Fatal("the killed agent still read as alive")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The process identity is compared, not just the pid: a declaration whose ticks
// do not name the process is refused.
func TestDeferredAgentIdentityRefusesAChangedProcess(t *testing.T) {
	log := deferredAgentFixture(t)
	_, identity := childIdentity(t)
	identity.StartTicks++
	if err := log.DeclareAgent(identity); !errors.Is(err, ErrAgentIdentity) {
		t.Fatalf("a changed start time was accepted: %v", err)
	}
}

// An observer may log beside a live worker on the same leaf, while the worker's
// single slot still refuses a second worker. The liveness row names the
// instance, so each side's claim reads its own verdict.
func TestObserverClaimSharesTheLeafWithALiveWorker(t *testing.T) {
	worker, _ := openFixture(t)
	if err := os.MkdirAll(worker.leaf, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(worker.leaf+"/@liveness", []byte(`{"instance":"instance-fixture","verdict":"working"}`+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if lastInstanceVerdict(mustRead(t, worker.leaf, "@liveness"), worker.options.instance) != "working" {
		t.Fatal("the worker's liveness row is not attributable to its instance")
	}

	observerOptions, observerStore := agentLogFixtureFor(t, worker)
	observerOptions.instance = "observer-fixture"
	observerOptions.observer = true
	observer, err := openAgentLog(observerStore, observerOptions)
	if err != nil {
		t.Fatalf("an observer was refused beside a live worker: %v", err)
	}
	if observer.link == worker.link {
		t.Fatal("the observer took the worker's claim slot")
	}
	if !observer.liveLink {
		t.Fatal("the observer has no live claim")
	}
	// The observer's own liveness makes its slot live for the duplicate check.
	if err := os.WriteFile(worker.leaf+"/@liveness", append(mustRead(t, worker.leaf, "@liveness"),
		[]byte(`{"instance":"observer-fixture","verdict":"working"}`+"\n")...), 0600); err != nil {
		t.Fatal(err)
	}

	// The worker slot still refuses a second worker.
	secondOptions, secondStore := agentLogFixtureFor(t, worker)
	if _, err := openAgentLog(secondStore, secondOptions); !errors.Is(err, ErrAgentLogClaim) {
		t.Fatalf("a second worker was accepted: %v", err)
	}
	// An observer with the same instance refuses its own live slot.
	sameOptions, sameStore := agentLogFixtureFor(t, worker)
	sameOptions.instance = observerOptions.instance
	sameOptions.observer = true
	if _, err := openAgentLog(sameStore, sameOptions); !errors.Is(err, ErrAgentLogClaim) {
		t.Fatalf("the same observer instance was accepted twice: %v", err)
	}

	observer.Stop("test", 0)
	worker.Stop("test", 0)
}

func mustRead(t *testing.T, leaf, collection string) []byte {
	t.Helper()
	body, err := os.ReadFile(leaf + "/" + collection)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// A stale worker claim is judged by the owner instance's verdict, not by
// whichever instance wrote the shared liveness collection last.
func TestStaleClaimReadsTheOwnerInstance(t *testing.T) {
	rows := `{"instance":"worker-A","verdict":"dead"}
{"instance":"observer-B","verdict":"working"}
`
	if got := lastInstanceVerdict([]byte(rows), "worker-A"); got != "dead" {
		t.Fatalf("worker verdict = %q", got)
	}
	if got := lastInstanceVerdict([]byte(rows), "observer-B"); got != "working" {
		t.Fatalf("observer verdict = %q", got)
	}
	if got := lastInstanceVerdict([]byte(rows), "missing"); got != "" {
		t.Fatalf("a missing instance produced %q", got)
	}
}

// The closed gateway answers only the declaration route until the identity is
// accepted; the declaration credential is not the gateway token.
func TestDeferredGateRefusesEverythingUntilDeclared(t *testing.T) {
	log := deferredAgentFixture(t)
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "gateway")
	})
	gate := log.gate(next)
	_, identity := childIdentity(t)

	request := func(method, path, token string, body any) *httptest.ResponseRecorder {
		var reader io.Reader
		if body != nil {
			encoded, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			reader = bytes.NewReader(encoded)
		}
		r := httptest.NewRequest(method, path, reader)
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		gate.ServeHTTP(w, r)
		return w
	}

	if w := request("GET", "/v1/models", "", nil); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("a closed gateway answered a model request with %d", w.Code)
	}
	if w := request("POST", agentDeclarationPath, "wrong-token", identity); w.Code != http.StatusUnauthorized {
		t.Fatalf("a bad declaration token answered %d", w.Code)
	}
	if w := request("POST", agentDeclarationPath, log.options.controlToken, map[string]any{"version": 1}); w.Code != http.StatusBadRequest {
		t.Fatalf("an incomplete declaration answered %d", w.Code)
	}
	declaration := map[string]any{
		"version": 1, "pid": identity.PID,
		"start_ticks": formatTicks(identity.StartTicks), "boot_id": identity.BootID,
	}
	if w := request("POST", agentDeclarationPath, log.options.controlToken, declaration); w.Code != http.StatusNoContent {
		t.Fatalf("a valid declaration answered %d: %s", w.Code, w.Body.String())
	}
	if w := request("POST", agentDeclarationPath, log.options.controlToken, declaration); w.Code != http.StatusNoContent {
		t.Fatalf("the same declaration was not idempotent: %d", w.Code)
	}
	if w := request("GET", "/v1/models", "", nil); w.Code != http.StatusOK {
		t.Fatalf("the open gateway answered a model request with %d", w.Code)
	}
	if w := request("GET", agentDeclarationPath, "", nil); w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("a GET declaration answered %d", w.Code)
	}
}

// formatTicks renders the /proc token the way the launcher sends it.
func formatTicks(ticks uint64) string {
	return strconv.FormatUint(ticks, 10)
}

// The step is part of the launch identity. Blesbok refuses an agent-log launch
// without it before the router or any writer exists, in both the immediate and
// the deferred pid forms.
func TestAgentLogLaunchRequiresAStep(t *testing.T) {
	options, _ := agentLogFixture(t)
	options.step = ""
	if err := options.validate(); err == nil {
		t.Fatal("an immediate agent-log launch without a step was accepted")
	}
	options.pid = 0
	options.parentPID = os.Getpid()
	options.controlToken = strings.Repeat("k", 32)
	if err := options.validate(); err == nil {
		t.Fatal("a deferred agent-log launch without a step was accepted")
	}
}

// A deferred launch without a credential or a verifier root is refused before
// any state exists.
func TestDeferredAgentLaunchNeedsTokenAndParent(t *testing.T) {
	options, _ := agentLogFixture(t)
	options.pid = 0
	options.parentPID = os.Getpid()
	options.controlToken = ""
	if err := options.validate(); err == nil {
		t.Fatal("a deferred launch without a control token was accepted")
	}
	options.controlToken = strings.Repeat("k", 32)
	options.parentPID = 0
	if err := options.validate(); err == nil {
		t.Fatal("a deferred launch without a launcher pid was accepted")
	}
	options.parentPID = os.Getpid()
	if err := options.validate(); err != nil {
		t.Fatalf("a complete deferred launch was refused: %v", err)
	}
}

// The canonical issue is part of the launch identity: a row that cannot name
// owner/repository#number cannot be joined to its issue.
func TestAgentLogLaunchRequiresACanonicalIssueRef(t *testing.T) {
	options, _ := agentLogFixture(t)
	options.issueRef = ""
	if err := options.validate(); err == nil {
		t.Fatal("an agent-log launch without a canonical issue was accepted")
	}
	for _, ref := range []string{"project#1", "owner/project", "owner/project#0", "owner/project#1x", " owner/project#1"} {
		options.issueRef = ref
		if err := options.validate(); err == nil {
			t.Fatalf("issue ref %q was accepted", ref)
		}
	}
	options.issueRef = "ayode-institute/blesbok#1"
	if err := options.validate(); err != nil {
		t.Fatalf("a canonical issue ref was refused: %v", err)
	}
}

// A working snapshot only proves a live claim while it is fresh. A dead step
// leaves its last working snapshot behind; that must not pin the leaf.
func TestLivenessClaimNeedsAFreshSnapshot(t *testing.T) {
	now := time.Date(2026, 12, 9, 2, 30, 0, 0, time.UTC)
	fresh := livenessSnapshot{Instance: "worker-A", Verdict: "working", TS: now.Add(-10 * time.Second).Format(time.RFC3339Nano)}
	if !livenessClaimLive(fresh, now) {
		t.Fatal("a fresh working snapshot was treated as dead")
	}
	old := livenessSnapshot{Instance: "worker-A", Verdict: "working", TS: now.Add(-5 * time.Minute).Format(time.RFC3339Nano)}
	if livenessClaimLive(old, now) {
		t.Fatal("a five-minute-old working snapshot was treated as live")
	}
	stopped := livenessSnapshot{Instance: "worker-A", Verdict: "dead", TS: now.Format(time.RFC3339Nano)}
	if livenessClaimLive(stopped, now) {
		t.Fatal("a terminal verdict was treated as live")
	}
	noStamp := livenessSnapshot{Instance: "worker-A", Verdict: "working"}
	if livenessClaimLive(noStamp, now) {
		t.Fatal("a snapshot without a timestamp was treated as live")
	}
}

// A holder that bound the claim and died before publishing state/liveness.json
// leaves only its session row: the pid it recorded is the one fact that can
// settle the claim. A pid is only meaningful on the host whose process table
// carries it, so the row's host decides whether this machine may look at all.
// The pid absent from this host's table releases the claim; a pid still present,
// a row written by another host, and a row that names no pid all stay live.
func TestStaleClaimReapsADeadHolderOnlyOnTheHostThatWroteIt(t *testing.T) {
	log, _ := openFixture(t)
	log.procRoot = t.TempDir()
	// A process the fake table says is running (the claim must survive it).
	if err := os.Mkdir(filepath.Join(log.procRoot, "4242"), 0700); err != nil {
		t.Fatal(err)
	}
	target := writeClaimTarget(t, log, `{"verdict":"working"}`)
	if err := os.Remove(filepath.Join(target, "@liveness")); err != nil {
		t.Fatal(err)
	}
	key := filepath.Base(log.link)
	writeSessionRows := func(host string, pid int) {
		t.Helper()
		// No liveness.json: the snapshot cannot speak for this holder.
		stateDir := t.TempDir()
		header := `"v":1,"ts":"2026-12-14T00:00:00Z","issue":"ayode-institute/blesbok#1",` +
			`"run":"run-fixture","host":"` + host + `","step":"planned-13",` +
			`"instance":"dead-instance","agent":"agent-reviewer"`
		ready := `{` + header + `,"kind":"ready","pid":` + strconv.Itoa(pid) +
			`,"liveKey":"` + key + `","storage":{"stateDir":"` + stateDir + `"}}`
		bound := `{` + header + `,"kind":"bound","pid":` + strconv.Itoa(pid) +
			`,"liveKey":"` + key + `"}`
		if err := os.WriteFile(filepath.Join(target, "@session[_count]"), []byte(ready+"\n"+bound+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}

	// The holder ran here and its pid is gone: stale.
	writeSessionRows(log.store.Host(), 4243)
	if !log.staleClaim() {
		t.Fatal("a dead holder's claim was not released on its own host")
	}
	// The same row read here, but written by another host: this table cannot
	// speak for a pid elsewhere, so the claim stays live.
	writeSessionRows("another-host.example", 4243)
	if log.staleClaim() {
		t.Fatal("a claim written by another host was released from this one")
	}
	// The pid still runs here: live.
	writeSessionRows(log.store.Host(), 4242)
	if log.staleClaim() {
		t.Fatal("a running holder's claim was released")
	}
	// No pid recorded: nothing proves death, so live.
	writeSessionRows(log.store.Host(), 0)
	if log.staleClaim() {
		t.Fatal("a claim with no pid was released")
	}
}
