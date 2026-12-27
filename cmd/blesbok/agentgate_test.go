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

// An observer may log beside a live worker on the same leaf: the worker holds
// agentlog:<issue>, the observer holds a slot keyed by its own instance. The
// worker slot still refuses a second worker.
func TestObserverClaimSharesTheLeafWithALiveWorker(t *testing.T) {
	worker, _ := openFixture(t)
	observerOptions, observerStore := agentLogFixtureFor(t, worker)
	observerOptions.instance = "observer-fixture"
	observerOptions.observer = true
	observer, err := openAgentLog(observerStore, observerOptions)
	if err != nil {
		t.Fatalf("an observer was refused beside a live worker: %v", err)
	}
	if observer.claimResource() == worker.claimResource() {
		t.Fatal("the observer took the worker's lock resource")
	}
	if !observer.claimHeld() || !worker.claimHeld() {
		t.Fatal("an instance does not hold its lock")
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

// The launcher's pause/resume control uses the control token, not the gateway
// bearer token, is POST-only, and is unavailable while the deferred agent is
// still undeclared. Pause/resume are idempotent and publish the paused liveness
// state immediately.
func TestAgentPauseResumeControlRoutes(t *testing.T) {
	log := deferredAgentFixture(t)
	activeRequests := 0
	log.SetActiveRequestSource(func() int { return activeRequests })
	_, identity := childIdentity(t)
	closed := log.gate(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	request := func(handler http.Handler, method, path, token string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, bytes.NewReader(nil))
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	if w := request(closed, "POST", agentPausePath, log.options.controlToken); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("pause before declaration answered %d, want 503", w.Code)
	}
	if err := log.DeclareAgent(identity); err != nil {
		t.Fatal(err)
	}
	gate := log.gate(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	if w := request(gate, "POST", agentPausePath, "wrong-token"); w.Code != http.StatusUnauthorized {
		t.Fatalf("pause with a bad token answered %d, want 401", w.Code)
	}
	if w := request(gate, "GET", agentPausePath, log.options.controlToken); w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET pause answered %d, want 405", w.Code)
	}
	if w := request(gate, "GET", agentStatusPath, "wrong-token"); w.Code != http.StatusUnauthorized {
		t.Fatalf("status with a bad token answered %d, want 401", w.Code)
	}
	if w := request(gate, "POST", agentStatusPath, log.options.controlToken); w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status answered %d, want 405", w.Code)
	}
	status := func() map[string]any {
		t.Helper()
		w := request(gate, "GET", agentStatusPath, log.options.controlToken)
		if w.Code != http.StatusOK {
			t.Fatalf("status answered %d: %s", w.Code, w.Body.String())
		}
		var body map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatalf("status body: %v (%s)", err, w.Body.String())
		}
		return body
	}
	if body := status(); body["state"] == "paused" || body["verdict"] != "working" || body["paused"] != false || body["alive"] != true || body["activeRequests"] != float64(0) {
		t.Fatalf("pre-pause status = %v", body)
	}
	if w := request(gate, "POST", agentPausePath, log.options.controlToken); w.Code != http.StatusNoContent {
		t.Fatalf("pause answered %d: %s", w.Code, w.Body.String())
	}
	activeRequests = 1
	if body := status(); body["state"] != "paused" || body["verdict"] != "paused" || body["paused"] != true || body["alive"] != true || body["activeRequests"] != float64(1) {
		t.Fatalf("paused status = %v", body)
	}
	activeRequests = 0
	if w := request(gate, "POST", agentPausePath, log.options.controlToken); w.Code != http.StatusNoContent {
		t.Fatalf("repeated pause answered %d", w.Code)
	}
	rows := leafRows(t, log.leaf, "liveness")
	last := rows[len(rows)-1]
	if got := rowString(t, last, "state"); got != "paused" {
		t.Fatalf("paused state = %q, want paused", got)
	}
	if got := rowString(t, last, "verdict"); got != "paused" {
		t.Fatalf("paused verdict = %q, want paused", got)
	}
	if w := request(gate, "POST", agentResumePath, log.options.controlToken); w.Code != http.StatusNoContent {
		t.Fatalf("resume answered %d: %s", w.Code, w.Body.String())
	}
	if w := request(gate, "POST", agentResumePath, log.options.controlToken); w.Code != http.StatusNoContent {
		t.Fatalf("repeated resume answered %d", w.Code)
	}
	if body := status(); body["state"] == "paused" || body["verdict"] == "paused" || body["paused"] != false || body["alive"] != true {
		t.Fatalf("resumed status = %v", body)
	}
	rows = leafRows(t, log.leaf, "liveness")
	last = rows[len(rows)-1]
	if got := rowString(t, last, "state"); got == "paused" {
		t.Fatalf("resumed state = %q, want the pre-pause state", got)
	}
	if got := rowString(t, last, "verdict"); got == "paused" {
		t.Fatalf("resumed verdict = %q, want working", got)
	}
	if w := request(gate, "GET", "/v1/models", ""); w.Code != http.StatusOK {
		t.Fatalf("open gateway answered %d after control routes", w.Code)
	}
}
