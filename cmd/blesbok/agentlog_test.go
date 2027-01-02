// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ayode-institute/blesbok/modelrouter"
	"github.com/ayode-institute/blesbok/runstore"
	"github.com/ayode-institute/kudu"
)

func agentIdentity(b []byte) ([]byte, error) { return b, nil }

// agentLogFixture builds one instance: a mount root, the issue leaf beneath it,
// and a run store for the run the log belongs to.
func agentLogFixture(t *testing.T) (agentLogOptions, *runstore.Store) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "mount")
	leaf := filepath.Join(root, "blesbok", "00", "00", "00", "01", "blesbok-00000001")
	instructions := filepath.Join(t.TempDir(), "manifest.json")
	if err := os.WriteFile(instructions, []byte(`{"version":1}`), 0600); err != nil {
		t.Fatal(err)
	}
	readyFile := filepath.Join(t.TempDir(), "ready.json")
	store, err := runstore.New(t.TempDir(), "atlas", agentIdentity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return agentLogOptions{
		leaf: leaf, root: root, issue: 1, issueRef: "ayode-institute/blesbok#1",
		instance: "instance-fixture", step: "planned-13",
		agent: "agent-reviewer",
		pid:   4242, idleTimeout: 20 * time.Minute, instructions: instructions, readyFile: readyFile,
		envNames: []string{"MODELROUTER_AUTH_TOKEN"},
		claim:    testClaimClient(t),
	}, store
}

func openFixture(t *testing.T) (*agentLog, *runstore.Store) {
	t.Helper()
	options, store := agentLogFixture(t)
	log, err := openAgentLog(store, options)
	if err != nil {
		t.Fatal(err)
	}
	return log, store
}

// agentLogFixtureFor opens a second instance against the same mount, leaf and
// claim client as one already opened.
func agentLogFixtureFor(t *testing.T, previous *agentLog) (agentLogOptions, *runstore.Store) {
	t.Helper()
	store, err := runstore.New(t.TempDir(), "atlas", agentIdentity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	options := previous.options
	options.root = previous.root
	options.leaf = previous.leaf
	return options, store
}

// leafRows reads one collection file the way the mount stores it: canonical rows,
// one per line.
func leafRows(t *testing.T, leaf, collection string) []map[string]json.RawMessage {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(leaf, "@"+collection+"[_count]"))
	if err != nil {
		t.Fatal(err)
	}
	var rows []map[string]json.RawMessage
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var row map[string]json.RawMessage
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("%s row is not JSON: %s", collection, line)
		}
		rows = append(rows, row)
	}
	return rows
}

func rowString(t *testing.T, row map[string]json.RawMessage, name string) string {
	t.Helper()
	raw, ok := row[name]
	if !ok {
		t.Fatalf("row has no %q member: %v", name, keys(row))
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		t.Fatalf("%q is not a string: %s", name, raw)
	}
	return value
}

func rowInt(t *testing.T, row map[string]json.RawMessage, name string) int64 {
	t.Helper()
	raw, ok := row[name]
	if !ok {
		t.Fatalf("row has no %q member: %v", name, keys(row))
	}
	var value int64
	if err := json.Unmarshal(raw, &value); err != nil {
		t.Fatalf("%q is not an integer: %s", name, raw)
	}
	return value
}

func keys(row map[string]json.RawMessage) []string {
	var names []string
	for name := range row {
		names = append(names, name)
	}
	return names
}

// F14: the ready row declares where the instance writes, and both declared
// members are the ones the startup check validated.
func TestAgentLogReadyRowDeclaresBothLocations(t *testing.T) {
	log, store := openFixture(t)
	if err := log.ready(); err != nil {
		t.Fatal(err)
	}
	rows := leafRows(t, log.leaf, "session")
	if len(rows) != 1 {
		t.Fatalf("session holds %d rows, want the ready row alone", len(rows))
	}
	row := rows[0]
	if kind := rowString(t, row, "kind"); kind != "ready" {
		t.Fatalf("kind = %q", kind)
	}
	if leaf := rowString(t, row, "leaf"); leaf != log.leaf {
		t.Fatalf("leaf = %q, want %q", leaf, log.leaf)
	}
	if root := rowString(t, row, "sassabyRoot"); root != log.root {
		t.Fatalf("sassabyRoot = %q, want %q", root, log.root)
	}
	if issue := rowString(t, row, "issue"); issue != "ayode-institute/blesbok#1" {
		t.Fatalf("issue = %q", issue)
	}
	if pid := rowInt(t, row, "pid"); pid != 4242 {
		t.Fatalf("ready pid = %d, want the launch-supplied 4242", pid)
	}
	if readyFile := rowString(t, row, "readyFile"); readyFile != log.options.readyFile {
		t.Fatalf("readyFile = %q, want %q", readyFile, log.options.readyFile)
	}
	if step := rowString(t, row, "step"); step != "planned-13" {
		t.Fatalf("step = %q", step)
	}
	if instance := rowString(t, row, "instance"); instance != "instance-fixture" {
		t.Fatalf("instance = %q", instance)
	}
	if agent := rowString(t, row, "agent"); agent != "agent-reviewer" {
		t.Fatalf("agent = %q", agent)
	}
	for _, name := range []string{"run", "host", "ts"} {
		if rowString(t, row, name) == "" {
			t.Fatalf("%s is empty", name)
		}
	}
	var collections []string
	if err := json.Unmarshal(row["collections"], &collections); err != nil {
		t.Fatal(err)
	}
	if strings.Join(collections, ",") != "provider,liveness,session,summary" {
		t.Fatalf("collections = %v", collections)
	}
	// `covers` is the umbrella's covered-issue list, not the collection list.
	if _, present := row["covers"]; present {
		t.Fatalf("a single-issue ready row declared covers: %v", row["covers"])
	}
	// A launch that named no storage root keeps the legacy row exactly as it was.
	if _, present := row["storage"]; present {
		t.Fatalf("legacy ready row declared storage: %s", row["storage"])
	}
	if live := row["liveLink"]; string(live) != "true" {
		t.Fatalf("ready liveLink = %s, want true", live)
	}
	// The journal holds the same row, marked: the leaf is a projection of the
	// journal, and the run tree received nothing.
	lines := journalRows(t, store.Dir)
	if len(lines) != 1 || !lines[0].Unprojected || lines[0].Collection != "session" {
		t.Fatalf("journal = %+v", lines)
	}
}

func journalRows(t *testing.T, dir string) []struct {
	Collection  string
	Unprojected bool
} {
	t.Helper()
	segments, err := filepath.Glob(filepath.Join(dir, "journal", "*.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var rows []struct {
		Collection  string
		Unprojected bool
	}
	for _, segment := range segments {
		data, err := os.ReadFile(segment)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			if line == "" {
				continue
			}
			var row struct {
				Collection  string `json:"collection"`
				Unprojected bool   `json:"unprojected"`
			}
			if err := json.Unmarshal([]byte(line), &row); err != nil {
				t.Fatal(err)
			}
			rows = append(rows, struct {
				Collection  string
				Unprojected bool
			}{row.Collection, row.Unprojected})
		}
	}
	return rows
}

// F6/F8: the state machine follows the counters, names exactly the declared
// states and verdicts, and goes dead on a vanished pid even at zero idle.
func TestAgentLogLivenessStatesAndVerdicts(t *testing.T) {
	log, _ := openFixture(t)
	clock := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	log.now = func() time.Time { return clock }
	log.startedAt = clock
	log.lastGrowth = clock
	log.procRoot = t.TempDir()
	alive := filepath.Join(log.procRoot, "4242")
	if err := os.Mkdir(alive, 0700); err != nil {
		t.Fatal(err)
	}

	samples := []struct {
		advance  time.Duration
		frame    modelrouter.DeltaCounts
		hasFrame bool
		state    string
		verdict  string
	}{
		{0, modelrouter.DeltaCounts{}, false, "starting", "working"},
		{time.Second, modelrouter.DeltaCounts{Content: 4}, true, "thinking", "working"},
		// Tool arguments growing is `tool_input`, not `thinking`.
		{time.Second, modelrouter.DeltaCounts{ToolArgs: 12}, true, "tool_input", "working"},
		{time.Minute, modelrouter.DeltaCounts{}, false, "tool_input", "working"},
		// One second past the idle timeout, with the pid still alive.
		{log.options.idleTimeout, modelrouter.DeltaCounts{}, false, "idle", "stalled"},
	}
	for index, sample := range samples {
		clock = clock.Add(sample.advance)
		if sample.hasFrame {
			log.ObserveFrame(modelrouter.FrameIdentity{RequestID: "req-1", Ordinal: index + 1}, sample.frame)
		}
		if err := log.Sample(); err != nil {
			t.Fatalf("sample %d: %v", index, err)
		}
		rows := leafRows(t, log.leaf, "liveness")
		row := rows[len(rows)-1]
		if got := rowString(t, row, "state"); got != sample.state {
			t.Fatalf("sample %d state = %q, want %q", index, got, sample.state)
		}
		if got := rowString(t, row, "verdict"); got != sample.verdict {
			t.Fatalf("sample %d verdict = %q, want %q", index, got, sample.verdict)
		}
	}
	// The agent process is gone: the verdict is dead even with zero silence.
	clock = clock.Add(time.Second)
	if err := os.Remove(alive); err != nil {
		t.Fatal(err)
	}
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	row := leafRows(t, log.leaf, "liveness")
	last := row[len(row)-1]
	if got := rowString(t, last, "verdict"); got != "dead" {
		t.Fatalf("verdict with a vanished pid = %q", got)
	}
	// endedToolCalls is absent: there is no tool-lifecycle feed, and the row says
	// so rather than inventing a zero.
	var sinceStart map[string]json.RawMessage
	if err := json.Unmarshal(last["sinceStart"], &sinceStart); err != nil {
		t.Fatal(err)
	}
	if _, present := sinceStart["endedToolCalls"]; present {
		t.Fatal("endedToolCalls was zero-filled without a feed")
	}
}

// F9: the claim. A worker holds the issue's Kudu lock; a second worker is
// refused while it lives, and the lock is released on stop. The old relative
// symlink under _locks is gone.
func TestAgentLogClaimIsAKuduLock(t *testing.T) {
	log, _ := openFixture(t)
	if log.claimID == "" || !log.claimHeld() {
		t.Fatal("the worker holds no lock")
	}
	if _, err := os.Stat(filepath.Join(log.root, "_locks")); !os.IsNotExist(err) {
		t.Fatalf("the symlink claim directory still exists: %v", err)
	}
	options, store := agentLogFixtureFor(t, log)
	if _, err := openAgentLog(store, options); !errors.Is(err, ErrAgentLogClaim) {
		t.Fatalf("a live claim was taken: %v", err)
	}
	log.Stop("test", 0)
	second, err := openAgentLog(store, options)
	if err != nil {
		t.Fatalf("a released claim was not replaceable: %v", err)
	}
	second.Stop("test", 0)
}

// A broken lock refuses every later write: the old writer cannot append to the
// log after a successor has taken it.
func TestBrokenClaimRefusesWrites(t *testing.T) {
	log, _ := openFixture(t)
	client, ok := log.claim.(*kudu.Client)
	if !ok {
		t.Fatalf("claim client is %T", log.claim)
	}
	if _, err := client.Break(context.Background(), kudu.BreakRequest{
		LeaseID:  log.claimID,
		Evidence: kudu.Evidence{Kind: kudu.EvidenceOperator, Detail: "test"},
		By:       kudu.HolderInput{Producer: "test-operator"},
	}); err != nil {
		t.Fatalf("break: %v", err)
	}
	before := log.Failures()
	if err := log.emit("provider", map[string]string{"kind": "delta"}); !errors.Is(err, errAgentLogClaimLost) {
		t.Fatalf("write after break = %v, want claim lost", err)
	}
	if log.Failures() != before+1 {
		t.Fatalf("failures = %d, want %d", log.Failures(), before+1)
	}
	if !log.claimLost {
		t.Fatal("the writer did not record the lost claim")
	}
}

// F8b: a lost write is counted and never aborts the call.
func TestAgentLogWriteFailureIsCountedNotFatal(t *testing.T) {
	log, _ := openFixture(t)
	if err := os.MkdirAll(filepath.Dir(log.leaf), 0700); err != nil {
		t.Fatal(err)
	}
	// A FILE where the leaf directory belongs: every append under it must fail.
	if err := os.WriteFile(log.leaf, []byte("not a directory"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := log.ready(); err == nil {
		t.Fatal("a write into a non-directory leaf reported success")
	}
	if log.Failures() == 0 {
		t.Fatal("the lost write was not counted")
	}
	log.Attempt(modelrouter.AttemptRecord{RequestID: "req-1", Route: "r", Model: "m", Terminal: "done"})
	if log.Failures() < 2 {
		t.Fatalf("attempt rows after a failing leaf counted %d failures", log.Failures())
	}
}

// F10: one instance serves exactly one issue.
func TestAgentLogOneIssueRule(t *testing.T) {
	if issue, err := resolveAgentLogIssue(7, 7); err != nil || issue != 7 {
		t.Fatalf("agreeing issues: %d %v", issue, err)
	}
	if issue, err := resolveAgentLogIssue(7, 0); err != nil || issue != 7 {
		t.Fatalf("agent issue alone: %d %v", issue, err)
	}
	if issue, err := resolveAgentLogIssue(0, 9); err != nil || issue != 9 {
		t.Fatalf("attribution issue alone: %d %v", issue, err)
	}
	if _, err := resolveAgentLogIssue(7, 9); err == nil {
		t.Fatal("two different issues were accepted")
	}
	if _, err := resolveAgentLogIssue(0, 0); err == nil {
		t.Fatal("zero issues were accepted")
	}
}

// F2/F11: the delta windows sum to the finish row's per-class totals, and the
// cumulative comes from the same counters.
func TestAgentLogWindowsSumToTheFinishRow(t *testing.T) {
	log, _ := openFixture(t)
	clock := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	log.now = func() time.Time { return clock }
	log.lastGrowth = clock
	log.procRoot = t.TempDir()
	if err := os.Mkdir(filepath.Join(log.procRoot, "4242"), 0700); err != nil {
		t.Fatal(err)
	}
	for ordinal, content := range []int64{2, 3, 1} {
		log.ObserveFrame(modelrouter.FrameIdentity{RequestID: "req-1", Ordinal: ordinal + 1},
			modelrouter.DeltaCounts{Content: content})
		clock = clock.Add(time.Second)
	}
	log.ObserveFrame(modelrouter.FrameIdentity{RequestID: "req-2", Ordinal: 1},
		modelrouter.DeltaCounts{Reasoning: 5})
	log.flush()
	// F5: the records carry COUNTS. The classifier is handed the frame's text and
	// keeps none of it, so no provider output, prompt or tool argument can appear
	// in a row.
	raw, err := os.ReadFile(filepath.Join(log.leaf, "@provider[_count]"))
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"hello", "world", "tool-arguments"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("provider rows carry %q", forbidden)
		}
	}
	rows := leafRows(t, log.leaf, "provider")
	var deltaChars int64
	var deltaFrames int64
	for _, row := range rows {
		if rowString(t, row, "kind") != "delta" {
			continue
		}
		deltaChars += rowInt(t, row, "chars")
		deltaFrames += rowInt(t, row, "frames")
	}
	if deltaChars != 11 || deltaFrames != 4 {
		t.Fatalf("delta rows carry %d chars over %d frames, want 11 over 4", deltaChars, deltaFrames)
	}
	log.Attempt(modelrouter.AttemptRecord{RequestID: "req-1", Route: "vercel/a", Model: "m",
		Terminal: "done", TerminalFrame: &modelrouter.TerminalFrame{Kind: "stop", Source: "provider"}})
	rows = leafRows(t, log.leaf, "provider")
	var finish map[string]json.RawMessage
	for _, row := range rows {
		if rowString(t, row, "kind") == "finish" {
			finish = row
		}
	}
	if finish == nil {
		t.Fatal("no finish row")
	}
	var chars struct {
		Reasoning int64 `json:"reasoning"`
		Content   int64 `json:"content"`
		ToolArgs  int64 `json:"toolArgs"`
	}
	if err := json.Unmarshal(finish["chars"], &chars); err != nil {
		t.Fatal(err)
	}
	// req-1's own windows carry six content characters; req-2's five reasoning
	// characters belong to ITS finish row, not this one.
	if chars.Content != 6 || chars.Reasoning != 0 {
		t.Fatalf("finish chars %+v do not match req-1's windows (6 content, 0 reasoning)", chars)
	}
	// The OTHER request's finish row carries its five reasoning characters, which
	// is what makes the per-request scoping above a measurement rather than an
	// artefact of there being only one request.
	log.Attempt(modelrouter.AttemptRecord{RequestID: "req-2", Route: "vercel/a", Model: "m", Terminal: "done"})
	// F11: the liveness row's sinceStart counters are the same measurement, so at
	// stop they equal the sum of every finish row's characters.
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	liveness := leafRows(t, log.leaf, "liveness")
	sinceStart := liveness[len(liveness)-1]["sinceStart"]
	var counters struct {
		Content   int64 `json:"contentChars"`
		Reasoning int64 `json:"reasoningChars"`
	}
	if err := json.Unmarshal(sinceStart, &counters); err != nil {
		t.Fatal(err)
	}
	if counters.Content != 6 || counters.Reasoning != 5 {
		t.Fatalf("sinceStart %+v does not equal the finish rows' totals (6 content, 5 reasoning)", counters)
	}
	// One summary row per turn boundary, carrying the live totals rather than
	// that turn's detail. `turns` and `modelCalls` are cumulative; the per-turn
	// fields live in @provider.
	summaries := leafRows(t, log.leaf, "summary")
	if len(summaries) != 2 {
		t.Fatalf("summary rows = %d, want one per turn", len(summaries))
	}
	for index, summary := range summaries {
		if turns := rowInt(t, summary, "turns"); turns != int64(index+1) {
			t.Fatalf("summary %d turns = %d", index, turns)
		}
		if calls := rowInt(t, summary, "modelCalls"); calls != int64(index+1) {
			t.Fatalf("summary %d modelCalls = %d", index, calls)
		}
		for _, absent := range []string{"turn", "reqId", "chars", "verdict"} {
			if _, present := summary[absent]; present {
				t.Fatalf("summary %d carries per-turn member %q: %v", index, absent, summary)
			}
		}
	}
	var terminal struct {
		Kind   string `json:"kind"`
		Source string `json:"source"`
	}
	if err := json.Unmarshal(finish["terminal"], &terminal); err != nil {
		t.Fatal(err)
	}
	if terminal.Kind != "stop" || terminal.Source != "provider" {
		t.Fatalf("terminal = %+v", terminal)
	}
}

// F4: the same frame three times is one piece of work; two frames with an
// identical payload are two. Every frame is still a FRAME (the audit counts the
// block), so the window says three frames, ten characters and two repeats dropped.
func TestAgentLogCountsAFrameOnceAndAFrameIsStillAFrame(t *testing.T) {
	log, _ := openFixture(t)
	gate := modelrouter.NewIdentitySet(0)
	log.admit = func(identity modelrouter.FrameIdentity, _ modelrouter.DeltaCounts) bool {
		return gate.Admit(identity)
	}
	for repeat := 0; repeat < 3; repeat++ {
		log.ObserveFrame(modelrouter.FrameIdentity{RequestID: "req-1", Ordinal: 1},
			modelrouter.DeltaCounts{Content: 10})
	}
	log.ObserveFrame(modelrouter.FrameIdentity{RequestID: "req-1", Ordinal: 2},
		modelrouter.DeltaCounts{Content: 10})
	log.flush()
	rows := leafRows(t, log.leaf, "provider")
	if len(rows) != 1 {
		t.Fatalf("provider rows = %d, want one window", len(rows))
	}
	row := rows[0]
	if frames := rowInt(t, row, "frames"); frames != 4 {
		t.Fatalf("frames = %d, want 4 (every frame is a frame)", frames)
	}
	if chars := rowInt(t, row, "chars"); chars != 20 {
		t.Fatalf("chars = %d, want 20 (the repeated frame counted once)", chars)
	}
	if deduped := rowInt(t, row, "deduped"); deduped != 2 {
		t.Fatalf("deduped = %d, want 2", deduped)
	}
}

// A window states the class it mostly carried, and the three classes are the only
// ones there are: no fourth bucket can absorb a keep-alive.
func TestDominantClassNamesOneOfThree(t *testing.T) {
	cases := []struct {
		window deltaWindow
		class  string
		chars  int64
	}{
		{deltaWindow{reasoning: 9}, "reasoning", 9},
		{deltaWindow{toolArgs: 9}, "tool_args", 9},
		{deltaWindow{content: 9}, "content", 9},
		{deltaWindow{reasoning: 2, content: 7, toolArgs: 1}, "content", 7},
		{deltaWindow{}, "reasoning", 0},
	}
	for _, tc := range cases {
		class, chars := dominantClass(deltaWindow{reasoning: tc.window.reasoning,
			content: tc.window.content, toolArgs: tc.window.toolArgs})
		if class != tc.class || chars != tc.chars {
			t.Fatalf("window %+v = %s/%d, want %s/%d", tc.window, class, chars, tc.class, tc.chars)
		}
	}
}

// Every row of every collection carries the same identity: the canonical issue,
// the writer's run and host, the step, instance and agent. The leaf holds rows
// from several instances, so a row that omitted any of these could not be
// attributed without guessing from another collection.
func TestEveryAgentLogRowCarriesTheFullIdentity(t *testing.T) {
	log, _ := openFixture(t)
	if err := log.ready(); err != nil {
		t.Fatal(err)
	}
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	log.Attempt(modelrouter.AttemptRecord{RequestID: "req-identity", Terminal: "stop",
		Route: "route", Model: "model", Profile: "profile", Effort: "high"})
	log.flush()
	for _, collection := range []string{"session", "liveness", "summary", "provider"} {
		rows := leafRows(t, log.leaf, collection)
		if len(rows) == 0 {
			t.Fatalf("%s holds no row", collection)
		}
		for _, row := range rows {
			if got := rowString(t, row, "issue"); got != "ayode-institute/blesbok#1" {
				t.Fatalf("%s issue = %q", collection, got)
			}
			if got := rowString(t, row, "run"); got == "" {
				t.Fatalf("%s row has no run", collection)
			}
			if got := rowString(t, row, "host"); got == "" {
				t.Fatalf("%s row has no host", collection)
			}
			if got := rowString(t, row, "step"); got != "planned-13" {
				t.Fatalf("%s step = %q", collection, got)
			}
			if got := rowString(t, row, "instance"); got != "instance-fixture" {
				t.Fatalf("%s instance = %q", collection, got)
			}
			if got := rowString(t, row, "agent"); got != "agent-reviewer" {
				t.Fatalf("%s agent = %q", collection, got)
			}
			if got := rowString(t, row, "ts"); got == "" {
				t.Fatalf("%s row has no ts", collection)
			}
		}
	}
}

// The issue ref is checked against the leaf's own address before the claim is
// taken or a row is written: two addresses for one instance is the exact
// disagreement the header exists to prevent.
func TestAgentLogRefusesAnIssueRefThatDisagreesWithTheLeaf(t *testing.T) {
	for name, ref := range map[string]string{
		"another issue":      "ayode-institute/blesbok#2",
		"another repository": "ayode-institute/klipspringer#1",
	} {
		options, store := agentLogFixture(t)
		options.issueRef = ref
		if _, err := openAgentLog(store, options); err == nil {
			t.Fatalf("%s was accepted: %q", name, ref)
		}
	}
}

// The summary is a live total at a completed turn: a fallback attempt is a model
// call but not a turn, and token counts are summed only when the provider
// actually reported them.
func TestSummaryCarriesCumulativeTotals(t *testing.T) {
	log, _ := openFixture(t)
	log.Attempt(modelrouter.AttemptRecord{
		RequestID: "req-turn", Attempt: 1, Provider: "openrouter", Model: "model-a", Effort: "high",
		Outcome: "fallback", Duration: "2s",
		StartedAt: "2026-12-07T19:00:00Z", EndedAt: "2026-12-07T19:00:02Z",
	})
	log.Attempt(modelrouter.AttemptRecord{
		RequestID: "req-turn", Attempt: 2, Provider: "vercel", Model: "model-b", Effort: "low",
		Outcome: "success", Duration: "5s", Terminal: "stop",
		StartedAt: "2026-12-07T19:00:03Z", EndedAt: "2026-12-07T19:00:08Z",
		PromptTokensReported: 100, PromptTokensReportedMeasured: true,
		CompletionTokensReported: 40, CompletionTokensReportedMeasured: true,
	})
	summaries := leafRows(t, log.leaf, "summary")
	if len(summaries) != 1 {
		t.Fatalf("summary rows = %d, want one completed turn", len(summaries))
	}
	row := summaries[0]
	if turns := rowInt(t, row, "turns"); turns != 1 {
		t.Fatalf("turns = %d, want 1", turns)
	}
	if calls := rowInt(t, row, "modelCalls"); calls != 2 {
		t.Fatalf("modelCalls = %d, want 2", calls)
	}
	// The turn started with the fallback attempt and ended with the success, so
	// the turn is 8 s even though no single attempt lasted that long.
	if longest := rowInt(t, row, "longestTurnMs"); longest != 8000 {
		t.Fatalf("longestTurnMs = %d, want 8000", longest)
	}
	var tokens struct {
		Prompt     *int64 `json:"prompt"`
		Completion *int64 `json:"completion"`
		Reasoning  *int64 `json:"reasoning"`
	}
	if err := json.Unmarshal(row["tokenUsage"], &tokens); err != nil {
		t.Fatal(err)
	}
	if tokens.Prompt == nil || *tokens.Prompt != 100 || tokens.Completion == nil || *tokens.Completion != 40 {
		t.Fatalf("tokens = %+v, want prompt 100 and completion 40", tokens)
	}
	if tokens.Reasoning != nil {
		t.Fatalf("an unreported reasoning count was zero-filled: %d", *tokens.Reasoning)
	}
	// The attempt row names the provider and the attempt ordinal, not just the
	// route: a fallback sequence is unreadable without them.
	found := false
	for _, row := range leafRows(t, log.leaf, "provider") {
		if rowString(t, row, "kind") != "attempt" || rowString(t, row, "provider") != "openrouter" {
			continue
		}
		found = true
		if attempt := rowInt(t, row, "attempt"); attempt != 1 {
			t.Fatalf("attempt ordinal = %d", attempt)
		}
	}
	if !found {
		t.Fatal("the fallback attempt row was not published")
	}
}

// The native session and the resolved model are observations: the gateway
// records them when it sees them, and the row states their absence before that
// rather than inventing either.
func TestLivenessCarriesTheObservedSessionAndModel(t *testing.T) {
	log, _ := openFixture(t)
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	first := leafRows(t, log.leaf, "liveness")[0]
	for _, absent := range []string{"sessionId", "model"} {
		if _, present := first[absent]; present {
			t.Fatalf("%s was published before it was observed: %v", absent, first)
		}
	}
	log.ObserveRequest(http.Header{"X-Klipspringer-Session-Id": {"ses_fixture"}}, nil)
	log.Attempt(modelrouter.AttemptRecord{
		RequestID: "req-model", Provider: "openrouter", Model: "openai/gpt-6-luna",
		Effort: "max", Outcome: "success", Terminal: "stop",
	})
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	rows := leafRows(t, log.leaf, "liveness")
	row := rows[len(rows)-1]
	if session := rowString(t, row, "sessionId"); session != "ses_fixture" {
		t.Fatalf("sessionId = %q", session)
	}
	var model struct {
		Provider string `json:"provider"`
		Model    string `json:"model"`
		Effort   string `json:"effort"`
	}
	if err := json.Unmarshal(row["model"], &model); err != nil {
		t.Fatal(err)
	}
	if model.Provider != "openrouter" || model.Model != "openai/gpt-6-luna" || model.Effort != "max" {
		t.Fatalf("model = %+v", model)
	}
	var bound map[string]json.RawMessage
	for _, sessionRow := range leafRows(t, log.leaf, "session") {
		if rowString(t, sessionRow, "kind") == "bound" {
			bound = sessionRow
		}
	}
	if bound == nil {
		t.Fatal("the deferred facts were not published as a bound row")
	}
	if pid := rowInt(t, bound, "pid"); pid != 4242 {
		t.Fatalf("bound pid = %d", pid)
	}
	if session := rowString(t, bound, "sessionId"); session != "ses_fixture" {
		t.Fatalf("bound sessionId = %q", session)
	}
	var boundModel struct {
		Provider string `json:"provider"`
		Model    string `json:"model"`
	}
	if err := json.Unmarshal(bound["model"], &boundModel); err != nil {
		t.Fatal(err)
	}
	if boundModel.Provider != "openrouter" || boundModel.Model != "openai/gpt-6-luna" {
		t.Fatalf("bound model = %+v", boundModel)
	}
}

// The summary's longestGapMs is the largest interval between changes of P. A
// keep-alive frame is a frame but not a change, so it must not close the gap it
// did not fill.
func TestSummaryLongestGapCountsOnlyProgress(t *testing.T) {
	log, _ := openFixture(t)
	clock := time.Now()
	log.now = func() time.Time { return clock }
	log.ObserveFrame(modelrouter.FrameIdentity{RequestID: "req-1", Ordinal: 1}, modelrouter.DeltaCounts{Content: 1})
	clock = clock.Add(20 * time.Second)
	log.ObserveFrame(modelrouter.FrameIdentity{RequestID: "req-1", Ordinal: 2}, modelrouter.DeltaCounts{})
	clock = clock.Add(10 * time.Second)
	log.ObserveFrame(modelrouter.FrameIdentity{RequestID: "req-1", Ordinal: 3}, modelrouter.DeltaCounts{Content: 1})
	log.Attempt(modelrouter.AttemptRecord{RequestID: "req-1", Outcome: "success", Duration: "1s", Terminal: "stop"})
	rows := leafRows(t, log.leaf, "summary")
	if len(rows) != 1 {
		t.Fatalf("summary rows = %d", len(rows))
	}
	if gap := rowInt(t, rows[0], "longestGapMs"); gap != 30000 {
		t.Fatalf("longestGapMs = %d, want 30000 (keep-alive at 20s is not progress)", gap)
	}
}

// The message block is measured from the provider request the gateway received:
// assistant messages are turns, and content parts are attributed to the same
// three classes the delta view uses.
func TestLivenessCarriesTheMessageSnapshot(t *testing.T) {
	log, _ := openFixture(t)
	body := []byte(`{"messages":[` +
		`{"role":"system","content":"system prompt"},` +
		`{"role":"user","content":[{"type":"text","text":"hello"}]},` +
		`{"role":"assistant","content":[{"type":"reasoning","text":"why"}],"tool_calls":[{"id":"t1","type":"function","function":{"name":"grep","arguments":"{}"}}]},` +
		`{"role":"tool","tool_call_id":"t1","content":"result"}]}`)
	log.ObserveRequest(http.Header{}, body)
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	rows := leafRows(t, log.leaf, "liveness")
	row := rows[len(rows)-1]
	var message struct {
		Turns       int              `json:"turns"`
		Bytes       int64            `json:"bytes"`
		PartsByType map[string]int64 `json:"partsByType"`
	}
	if err := json.Unmarshal(row["message"], &message); err != nil {
		t.Fatal(err)
	}
	if message.Turns != 1 {
		t.Fatalf("message turns = %d, want 1", message.Turns)
	}
	var envelope struct {
		Messages json.RawMessage `json:"messages"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatal(err)
	}
	if message.Bytes != int64(len(envelope.Messages)) {
		t.Fatalf("message bytes = %d, want %d", message.Bytes, len(envelope.Messages))
	}
	for _, class := range []string{"reasoning", "tool", "text"} {
		if message.PartsByType[class] <= 0 {
			t.Fatalf("message partsByType.%s = %d, want a measured share", class, message.PartsByType[class])
		}
	}
	parts := message.PartsByType["reasoning"] + message.PartsByType["tool"] + message.PartsByType["text"]
	if parts > message.Bytes {
		t.Fatalf("partsByType sums to %d, above the %d-byte messages array", parts, message.Bytes)
	}
}

// storageV2Fixture is the same instance with the three storage-v2 flags set.
// The leaf is the address; the storage root is a separate hierarchy, exactly as
// the fleet passes it.
func storageV2Fixture(t *testing.T) (agentLogOptions, *runstore.Store) {
	t.Helper()
	options, store := agentLogFixture(t)
	root := t.TempDir()
	issueDir := filepath.Join(root, "blesbok", "1")
	options.storageRoot = root
	options.stateDir = filepath.Join(issueDir, "state")
	options.logDir = filepath.Join(issueDir, "logs", "20261208T000000Z-fixture", "telemetry")
	return options, store
}

// The storage-v2 liveness snapshot is local state on the 10 s cadence and must
// not wait for a Kudu Verify against a slow registry. A lost claim still
// refuses it without touching the registry.
func TestLivenessSnapshotPublishesWithoutClaimVerification(t *testing.T) {
	options, store := storageV2Fixture(t)
	log, err := openAgentLog(store, options)
	if err != nil {
		t.Fatal(err)
	}
	unblock := make(chan struct{})
	defer close(unblock)
	log.claim = &blockingVerifyClaim{inner: log.claim, block: unblock}

	done := make(chan error, 1)
	go func() { done <- log.Sample() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Sample: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("liveness snapshot blocked on claim verification")
	}
	data, err := os.ReadFile(filepath.Join(options.stateDir, livenessSnapshotName))
	if err != nil {
		t.Fatal(err)
	}
	var snapshot runstore.LivenessRow
	if err = json.Unmarshal(data, &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Instance != options.instance || snapshot.Verdict == "" {
		t.Fatalf("liveness snapshot = %+v", snapshot)
	}

	log.mu.Lock()
	log.claimLost = true
	log.mu.Unlock()
	if err := log.Sample(); !errors.Is(err, errAgentLogClaimLost) {
		t.Fatalf("liveness snapshot after a lost claim = %v, want claim lost", err)
	}
}

type blockingVerifyClaim struct {
	inner claimClient
	block <-chan struct{}
}

func (c *blockingVerifyClaim) Acquire(ctx context.Context, req kudu.AcquireRequest) (kudu.Grant, error) {
	return c.inner.Acquire(ctx, req)
}
func (c *blockingVerifyClaim) Renew(ctx context.Context, req kudu.RenewRequest) (kudu.RenewResult, error) {
	return c.inner.Renew(ctx, req)
}
func (c *blockingVerifyClaim) Verify(ctx context.Context, req kudu.VerifyRequest) (kudu.VerifyResult, error) {
	select {
	case <-c.block:
	case <-ctx.Done():
		return kudu.VerifyResult{}, ctx.Err()
	}
	return c.inner.Verify(ctx, req)
}
func (c *blockingVerifyClaim) Release(ctx context.Context, req kudu.ReleaseRequest) (kudu.ReleaseResult, error) {
	return c.inner.Release(ctx, req)
}

// Storage v2: @session stays in the leaf, while provider and summary rows go to
// append-only telemetry JSONL and liveness replaces one state/liveness.json
// object atomically. Nothing else may appear in the leaf, and no projection may
// be written under the mount.
func TestAgentLogStorageV2RoutesTelemetryAndWritesNoProjection(t *testing.T) {
	options, store := storageV2Fixture(t)
	log, err := openAgentLog(store, options)
	if err != nil {
		t.Fatal(err)
	}
	if err = log.ready(); err != nil {
		t.Fatal(err)
	}
	rows := leafRows(t, log.leaf, "session")
	if len(rows) != 1 {
		t.Fatalf("session rows = %d, want the ready row alone", len(rows))
	}
	var storage runstore.StorageRef
	if err = json.Unmarshal(rows[0]["storage"], &storage); err != nil {
		t.Fatalf("ready row storage: %v", err)
	}
	issueDir := filepath.Join(options.storageRoot, "blesbok", "1")
	runDir := filepath.Join(issueDir, "logs", "20261208T000000Z-fixture")
	want := runstore.StorageRef{
		Root: options.storageRoot, IssueDir: issueDir, RunDir: runDir, LogDir: runDir,
		PlansDir:    filepath.Join(issueDir, "plans", "20261208T000000Z-fixture"),
		EvidenceDir: filepath.Join(issueDir, "evidence", "20261208T000000Z-fixture"),
		StateDir:    options.stateDir,
	}
	if storage != want {
		t.Fatalf("storage = %+v, want %+v", storage, want)
	}
	// Exercise every routed collection.
	log.ObserveFrame(modelrouter.FrameIdentity{RequestID: "req-storage", Ordinal: 1},
		modelrouter.DeltaCounts{Content: 4})
	log.flush()
	log.Attempt(modelrouter.AttemptRecord{RequestID: "req-storage", Provider: "vercel", Model: "m",
		Route: "r", Terminal: "done", Outcome: "success"})
	if err = log.Sample(); err != nil {
		t.Fatal(err)
	}
	// The leaf carries @session and the completion @summary: the other streams
	// stay in telemetry. An ordinary-directory fixture writes the `[_count]`
	// selector literally, where a mount would serve the directory entry.
	entries, err := os.ReadDir(log.leaf)
	if err != nil {
		t.Fatal(err)
	}
	var leafNames []string
	for _, entry := range entries {
		leafNames = append(leafNames, entry.Name())
	}
	sort.Strings(leafNames)
	if len(leafNames) != 2 || !strings.HasPrefix(leafNames[0], "@session") || !strings.HasPrefix(leafNames[1], "@summary") {
		t.Fatalf("leaf carries %v, want the @session and @summary collections", leafNames)
	}
	// Telemetry is append-only JSONL under -log-dir, with the fixed reader names.
	for _, telemetry := range []struct{ name, file string }{
		{"provider", providerTelemetryName}, {"summary", summaryTelemetryName},
	} {
		data, readErr := os.ReadFile(filepath.Join(options.logDir, telemetry.file))
		if readErr != nil {
			t.Fatalf("%s telemetry: %v", telemetry.name, readErr)
		}
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		if len(lines) == 0 || lines[0] == "" {
			t.Fatalf("%s telemetry is empty", telemetry.name)
		}
		for _, line := range lines {
			var row map[string]json.RawMessage
			if json.Unmarshal([]byte(line), &row) != nil {
				t.Fatalf("%s telemetry line is not JSON: %s", telemetry.name, line)
			}
			if _, present := row["srcSeq"]; !present {
				t.Fatalf("%s telemetry row has no journal provenance: %s", telemetry.name, line)
			}
		}
	}
	// liveness.json is ONE complete JSON object, not a JSONL append, and lives
	// in -state-dir rather than the log directory.
	data, err := os.ReadFile(filepath.Join(options.stateDir, livenessSnapshotName))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(options.logDir, livenessSnapshotName)); !os.IsNotExist(err) {
		t.Fatalf("liveness.json was written to the log directory: %v", err)
	}
	if strings.Count(strings.TrimSpace(string(data)), "\n") != 0 {
		t.Fatalf("liveness.json holds more than one object: %q", data)
	}
	var snapshot runstore.LivenessRow
	if err = json.Unmarshal(data, &snapshot); err != nil {
		t.Fatalf("liveness.json: %v", err)
	}
	if snapshot.Instance != options.instance || snapshot.State == "" || snapshot.Verdict == "" {
		t.Fatalf("liveness snapshot = %+v", snapshot)
	}
	// No projection directory may appear anywhere under the mount, and the
	// legacy run tree must not exist either.
	err = filepath.Walk(log.root, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if info.IsDir() && info.Name() == "projection-v1" {
			t.Fatalf("projection-v1 written under the mount: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(log.root, store.Run)); !os.IsNotExist(err) {
		t.Fatalf("run tree appeared under the mount: %v", err)
	}
	// The journal still holds every row, marked.
	collections := map[string]bool{}
	for _, row := range journalRows(t, store.Dir) {
		if !row.Unprojected {
			t.Fatalf("journal row %+v is not marked", row)
		}
		collections[row.Collection] = true
	}
	for _, collection := range []string{"session", "provider", "summary", "liveness"} {
		if !collections[collection] {
			t.Fatalf("journal is missing %s", collection)
		}
	}
}

// liveness.json is replaced atomically: a concurrent reader sees a complete
// object or the previous one, never a torn write, and no temporary file remains.
func TestLivenessSnapshotReplaceIsAtomic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "liveness.json")
	padding := strings.Repeat("x", 8<<10)
	payload := func(n int) []byte {
		return []byte(fmt.Sprintf(`{"instance":"instance-%d","verdict":"working","padding":%q}`, n, padding))
	}
	if err := writeLivenessSnapshot(dir, payload(0)); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	readErr := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			data, err := os.ReadFile(path)
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				select {
				case readErr <- err:
				default:
				}
				return
			}
			var object map[string]any
			if err := json.Unmarshal(data, &object); err != nil {
				select {
				case readErr <- fmt.Errorf("torn liveness snapshot: %w", err):
				default:
				}
				return
			}
			if object["instance"] == nil || object["verdict"] != "working" {
				select {
				case readErr <- fmt.Errorf("incomplete liveness snapshot: %s", data):
				default:
				}
				return
			}
		}
	}()
	for n := 1; n <= 32; n++ {
		if err := writeLivenessSnapshot(dir, payload(n)); err != nil {
			close(stop)
			wg.Wait()
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-readErr:
		t.Fatal(err)
	default:
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "liveness.json" {
		var names []string
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("state directory holds %v, want only liveness.json", names)
	}
}

// A storage root alone still declares a complete block: the run-scoped members
// are derived from the leaf and this gateway's own run id, and state defaults to
// <issue>/state.
func TestAgentLogStorageBlockWithoutLogDirectory(t *testing.T) {
	options, store := agentLogFixture(t)
	options.storageRoot = t.TempDir()
	log, err := openAgentLog(store, options)
	if err != nil {
		t.Fatal(err)
	}
	if err = log.ready(); err != nil {
		t.Fatal(err)
	}
	var storage runstore.StorageRef
	if err = json.Unmarshal(leafRows(t, log.leaf, "session")[0]["storage"], &storage); err != nil {
		t.Fatal(err)
	}
	issueDir := filepath.Join(options.storageRoot, "blesbok", "1")
	if storage.IssueDir != issueDir || storage.StateDir != filepath.Join(issueDir, "state") {
		t.Fatalf("storage = %+v", storage)
	}
	if !strings.HasPrefix(storage.RunDir, filepath.Join(issueDir, "logs")+string(filepath.Separator)) {
		t.Fatalf("runDir = %q is not under the issue logs", storage.RunDir)
	}
	name := filepath.Base(storage.RunDir)
	if storage.PlansDir != filepath.Join(issueDir, "plans", name) ||
		storage.EvidenceDir != filepath.Join(issueDir, "evidence", name) ||
		storage.LogDir != storage.RunDir {
		t.Fatalf("run-scoped members = %+v", storage)
	}
}

// A journal-only store is the gateway's own shape; the same readiness row must
// remain valid with no Sassaby projection machinery behind it.
func TestAgentLogStorageV2OnJournalOnlyStore(t *testing.T) {
	options, store := storageV2Fixture(t)
	log, err := openAgentLog(store, options)
	if err != nil {
		t.Fatal(err)
	}
	if err = log.ready(); err != nil {
		t.Fatal(err)
	}
	if err = log.Sample(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(options.stateDir, "liveness.json")); err != nil {
		t.Fatal(err)
	}
}

// A v2 claim decides staleness from state/liveness.json, so a second live
// instance is still refused while the first is writing no @liveness collection.
func TestAgentLogStorageV2ClaimReadsLivenessSnapshot(t *testing.T) {
	options, store := storageV2Fixture(t)
	first, err := openAgentLog(store, options)
	if err != nil {
		t.Fatal(err)
	}
	first.procRoot = t.TempDir()
	if err = os.Mkdir(filepath.Join(first.procRoot, "4242"), 0700); err != nil {
		t.Fatal(err)
	}
	if err = first.ready(); err != nil {
		t.Fatal(err)
	}
	if err = first.Sample(); err != nil {
		t.Fatal(err)
	}
	secondOptions, secondStore := agentLogFixtureFor(t, first)
	if _, err = openAgentLog(secondStore, secondOptions); !errors.Is(err, ErrAgentLogClaim) {
		t.Fatalf("a live v2 claim was taken: %v", err)
	}
	first.Stop("test", 0)
	thirdOptions, thirdStore := agentLogFixtureFor(t, first)
	third, err := openAgentLog(thirdStore, thirdOptions)
	if err != nil {
		t.Fatalf("a stopped v2 claim was not replaceable: %v", err)
	}
	third.Stop("test", 0)
}

// The completion summary carries what a reader needs to total an agent's work:
// prompt, cached and completion tokens, the provider-reported charge, and the
// measured attempts that carried no charge, grouped for catalog pricing.
func TestSummaryCarriesCostAndCachedUsage(t *testing.T) {
	log, _ := openFixture(t)
	log.Attempt(modelrouter.AttemptRecord{
		RequestID: "req-priced", Attempt: 1, Provider: "vercel", Model: "model-b",
		Outcome: "success", Duration: "1s", Terminal: "stop",
		PromptTokensReported: 100, PromptTokensReportedMeasured: true,
		PromptTokensCachedReported: 30, PromptTokensCachedReportedMeasured: true,
		CompletionTokensReported: 40, CompletionTokensReportedMeasured: true,
		CostUSD: 0.00125, CostUSDMeasured: true,
	})
	log.Attempt(modelrouter.AttemptRecord{
		RequestID: "req-unpriced", Attempt: 1, Provider: "openrouter", Model: "model-a",
		Outcome: "success", Duration: "1s", Terminal: "stop",
		PromptTokensReported: 10, PromptTokensReportedMeasured: true,
		CompletionTokensReported: 5, CompletionTokensReportedMeasured: true,
	})
	summaries := leafRows(t, log.leaf, "summary")
	if len(summaries) != 2 {
		t.Fatalf("summary rows = %d, want one per turn", len(summaries))
	}
	row := summaries[len(summaries)-1]
	var tokens struct {
		Prompt     *int64 `json:"prompt"`
		Cached     *int64 `json:"cached"`
		Completion *int64 `json:"completion"`
	}
	if err := json.Unmarshal(row["tokenUsage"], &tokens); err != nil {
		t.Fatal(err)
	}
	if tokens.Prompt == nil || *tokens.Prompt != 110 || tokens.Cached == nil || *tokens.Cached != 30 ||
		tokens.Completion == nil || *tokens.Completion != 45 {
		t.Fatalf("tokens = %+v", tokens)
	}
	if cost := rowString(t, row, "costUSD"); cost != "0.00125" {
		t.Fatalf("costUSD = %q, want the recorded charge", cost)
	}
	var unpriced []runstore.UnpricedUsage
	if err := json.Unmarshal(row["unpriced"], &unpriced); err != nil {
		t.Fatal(err)
	}
	if len(unpriced) != 1 || unpriced[0].Provider != "openrouter" || unpriced[0].Model != "model-a" ||
		unpriced[0].Prompt != 10 || unpriced[0].Completion != 5 {
		t.Fatalf("unpriced = %+v", unpriced)
	}
}

// The production sanitizer must not redact the summary's numeric token counts as
// if the tokenUsage key carried a credential.
func TestSummaryTokenUsageSurvivesProductionSanitizer(t *testing.T) {
	options, _ := agentLogFixture(t)
	filter := &secretFilter{}
	store, err := runstore.New(t.TempDir(), "atlas", filter.clean)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	log, err := openAgentLog(store, options)
	if err != nil {
		t.Fatal(err)
	}
	log.Attempt(modelrouter.AttemptRecord{
		RequestID: "req-summary", Attempt: 1, Provider: "vercel", Model: "model-b",
		Outcome: "success", Duration: "1s", Terminal: "stop",
		PromptTokensReported: 100, PromptTokensReportedMeasured: true,
		PromptTokensCachedReported: 30, PromptTokensCachedReportedMeasured: true,
		CompletionTokensReported: 40, CompletionTokensReportedMeasured: true,
		ReasoningTokensReported: 5, ReasoningTokensReportedMeasured: true,
	})
	summaries := leafRows(t, log.leaf, "summary")
	row := summaries[len(summaries)-1]
	var tokens struct {
		Prompt     *int64 `json:"prompt"`
		Cached     *int64 `json:"cached"`
		Completion *int64 `json:"completion"`
		Reasoning  *int64 `json:"reasoning"`
	}
	if err := json.Unmarshal(row["tokenUsage"], &tokens); err != nil {
		t.Fatalf("tokenUsage = %s: %v", row["tokenUsage"], err)
	}
	if tokens.Prompt == nil || *tokens.Prompt != 100 || tokens.Cached == nil || *tokens.Cached != 30 ||
		tokens.Completion == nil || *tokens.Completion != 40 || tokens.Reasoning == nil || *tokens.Reasoning != 5 {
		t.Fatalf("tokens = %+v", tokens)
	}
}

// A crash leaves the lock held by a process that is gone. The next instance
// offers verified same-host proof and reclaims it at once; a live holder is
// still refused (TestAgentLogClaimIsAKuduLock).
func TestDeadHolderIsReclaimed(t *testing.T) {
	options, store := agentLogFixture(t)
	client, ok := options.claim.(*kudu.Client)
	if !ok {
		t.Fatalf("claim client is %T", options.claim)
	}
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	self, err := modelrouter.ReadProducerIdentity("", os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	dead, err := client.Acquire(context.Background(), kudu.AcquireRequest{
		Resources: []string{"agentlog:ayode-institute/blesbok#1"},
		Mode:      kudu.ModeLock,
		Holder: kudu.HolderInput{Producer: "dead-blesbok", Process: &kudu.Process{
			Host: host, PID: 1073741824, BootID: self.BootID, StartTicks: 1,
		}},
		Purpose: "agent log",
	})
	if err != nil {
		t.Fatalf("dead holder acquire: %v", err)
	}
	log, err := openAgentLog(store, options)
	if err != nil {
		t.Fatalf("reclaim of a dead holder: %v", err)
	}
	if log.claimID == dead.Lease.ID {
		t.Fatal("reclaim returned the dead lock")
	}
	status, err := client.Status(context.Background(), kudu.StatusRequest{LeaseID: dead.Lease.ID})
	if err != nil || len(status.Leases) != 0 {
		t.Fatalf("dead lock still listed: %+v (%v)", status.Leases, err)
	}
	log.Stop("test", 0)
}

// countingClaim counts renewals while delegating to the real claim client.
type countingClaim struct {
	inner  claimClient
	renews atomic.Int64
}

func (c *countingClaim) Acquire(ctx context.Context, req kudu.AcquireRequest) (kudu.Grant, error) {
	return c.inner.Acquire(ctx, req)
}
func (c *countingClaim) Renew(ctx context.Context, req kudu.RenewRequest) (kudu.RenewResult, error) {
	c.renews.Add(1)
	return c.inner.Renew(ctx, req)
}
func (c *countingClaim) Verify(ctx context.Context, req kudu.VerifyRequest) (kudu.VerifyResult, error) {
	return c.inner.Verify(ctx, req)
}
func (c *countingClaim) Release(ctx context.Context, req kudu.ReleaseRequest) (kudu.ReleaseResult, error) {
	return c.inner.Release(ctx, req)
}

func livenessRowCount(t *testing.T, leaf string) int {
	t.Helper()
	path := filepath.Join(leaf, "@liveness[_count]")
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return 0
	}
	return len(leafRows(t, leaf, "liveness"))
}

// The Kudu claim heartbeat is its own 30 s cadence, not the 10 s liveness tick.
// A fast liveness tick must not renew the claim, and a fast renewal tick must
// not emit liveness rows.
func TestRenewalCadenceIsSeparateFromLivenessTick(t *testing.T) {
	if agentLogTick != 10*time.Second || agentLogRenew != 30*time.Second {
		t.Fatalf("cadences = tick %v renew %v, want 10s and 30s", agentLogTick, agentLogRenew)
	}

	log, _ := openFixture(t)
	claim := &countingClaim{inner: log.claim}
	log.claim = claim
	go log.runCadences(time.Hour, 2*time.Millisecond, time.Hour)
	deadline := time.Now().Add(5 * time.Second)
	for livenessRowCount(t, log.leaf) < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	log.Stop("test", 0)
	if got := livenessRowCount(t, log.leaf); got < 2 {
		t.Fatalf("liveness rows = %d, want at least 2 before stop", got)
	}
	if renews := claim.renews.Load(); renews != 0 {
		t.Fatalf("liveness tick renewed the claim %d time(s)", renews)
	}

	renewing, _ := openFixture(t)
	claim = &countingClaim{inner: renewing.claim}
	renewing.claim = claim
	go renewing.runCadences(time.Hour, time.Hour, 2*time.Millisecond)
	deadline = time.Now().Add(5 * time.Second)
	for claim.renews.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	renews := claim.renews.Load()
	beforeStop := livenessRowCount(t, renewing.leaf)
	renewing.Stop("test", 0)
	if renews < 1 {
		t.Fatalf("renews = %d, want at least one renewal", renews)
	}
	if beforeStop != 0 {
		t.Fatalf("renewal tick emitted %d liveness row(s) before stop", beforeStop)
	}
}

// A deliberate pause suppresses the idle timeout for an unlimited interval and
// resume excludes the paused duration so long pauses never become stalled.
func TestAgentLogPauseSuppressesIdleIndefinitelyAndResumeExcludesPause(t *testing.T) {
	log, _ := openFixture(t)
	clock := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	log.now = func() time.Time { return clock }
	log.startedAt = clock
	log.lastGrowth = clock
	log.procRoot = t.TempDir()
	alive := filepath.Join(log.procRoot, "4242")
	if err := os.Mkdir(alive, 0700); err != nil {
		t.Fatal(err)
	}
	log.ObserveFrame(modelrouter.FrameIdentity{RequestID: "req-1", Ordinal: 1}, modelrouter.DeltaCounts{Content: 4})
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(time.Minute)
	log.Pause()
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	row := leafRows(t, log.leaf, "liveness")
	paused := row[len(row)-1]
	if got := rowString(t, paused, "state"); got != "paused" || rowString(t, paused, "verdict") != "paused" {
		t.Fatalf("paused row = %s/%s, want paused/paused", got, rowString(t, paused, "verdict"))
	}
	pausedIdle := rowInt(t, paused, "idleMs")
	if pausedIdle != 60000 {
		t.Fatalf("paused idleMs = %d, want 60000", pausedIdle)
	}
	// A pause lasts arbitrarily long and stays paused rather than timing out.
	for _, advance := range []time.Duration{24 * time.Hour, 48 * time.Hour, 72 * time.Hour} {
		clock = clock.Add(advance)
		if got := log.verdictNow(clock); got != "paused" {
			t.Fatalf("verdictNow after %s pause = %q, want paused", advance, got)
		}
		if err := log.Sample(); err != nil {
			t.Fatal(err)
		}
		row = leafRows(t, log.leaf, "liveness")
		last := row[len(row)-1]
		if rowString(t, last, "state") != "paused" || rowString(t, last, "verdict") != "paused" {
			t.Fatalf("long-paused row = %s/%s", rowString(t, last, "state"), rowString(t, last, "verdict"))
		}
		if got := rowInt(t, last, "idleMs"); got != pausedIdle {
			t.Fatalf("long-paused idleMs = %d, want frozen %d", got, pausedIdle)
		}
	}
	log.Resume()
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	row = leafRows(t, log.leaf, "liveness")
	resumed := row[len(row)-1]
	if got := rowString(t, resumed, "state"); got != "thinking" {
		t.Fatalf("resumed state = %q, want the pre-pause thinking state", got)
	}
	if got := rowString(t, resumed, "verdict"); got != "working" {
		t.Fatalf("resumed verdict = %q, want working", got)
	}
	if got := rowInt(t, resumed, "idleMs"); got != pausedIdle {
		t.Fatalf("resumed idleMs = %d, want %d with the pause excluded", got, pausedIdle)
	}
	clock = clock.Add(10 * time.Minute)
	if got := log.verdictNow(clock); got != "working" {
		t.Fatalf("10m after resume verdict = %q, want working", got)
	}
	clock = clock.Add(10 * time.Minute)
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	row = leafRows(t, log.leaf, "liveness")
	last := row[len(row)-1]
	if rowString(t, last, "state") != "idle" || rowString(t, last, "verdict") != "stalled" {
		t.Fatalf("post-pause timeout row = %s/%s, want idle/stalled", rowString(t, last, "state"), rowString(t, last, "verdict"))
	}
}

// A paused process that actually disappears is still dead; pause does not hide
// process liveness.
func TestAgentLogPausedProcessDeathIsStillDead(t *testing.T) {
	log, _ := openFixture(t)
	clock := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	log.now = func() time.Time { return clock }
	log.startedAt = clock
	log.lastGrowth = clock
	log.procRoot = t.TempDir()
	alive := filepath.Join(log.procRoot, "4242")
	if err := os.Mkdir(alive, 0700); err != nil {
		t.Fatal(err)
	}
	log.Pause()
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(alive); err != nil {
		t.Fatal(err)
	}
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	row := leafRows(t, log.leaf, "liveness")
	last := row[len(row)-1]
	if got := rowString(t, last, "verdict"); got != "dead" {
		t.Fatalf("dead paused process verdict = %q, want dead", got)
	}
}

// queueRefusingClaim returns Kudu's queue-required refusal without touching the
// store; the embedded interface satisfies the other methods for the test.
type queueRefusingClaim struct {
	claimClient
	calls int
}

func (c *queueRefusingClaim) Acquire(context.Context, kudu.AcquireRequest) (kudu.Grant, error) {
	c.calls++
	return kudu.Grant{}, &kudu.QueueRequiredError{Waiters: []kudu.WaitTicketView{{
		WaitTicket: kudu.WaitTicket{ID: "tkt_ahead", ExpiresAt: time.Date(2026, 12, 29, 4, 0, 0, 0, time.UTC)},
		Position:   1,
	}}}
}

// A queue-required refusal is a refused live claim, not an internal error; no
// reclaim is attempted against the queued waiter.
func TestAgentLogQueueRequiredRefusalIsAFatalClaimRefusal(t *testing.T) {
	client := &queueRefusingClaim{}
	store, err := runstore.New(t.TempDir(), "atlas", agentIdentity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	log := &agentLog{
		claim:   client,
		store:   store,
		options: agentLogOptions{issueRef: "owner/project#1"},
	}
	err = log.claimLock()
	if !errors.Is(err, ErrAgentLogClaim) {
		t.Fatalf("claimLock error = %v, want ErrAgentLogClaim", err)
	}
	if client.calls != 1 {
		t.Fatalf("Acquire calls = %d, want one with no reclaim retry", client.calls)
	}
	for _, want := range []string{"queue-governed", "tkt_ahead"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q must contain %q", err, want)
		}
	}
}

// Semantic progress is completed turns and completed tools only. Stream frames,
// heartbeats and tool starts must not move progressSeq or lastProgressAt, while
// lastActivityAt carries stream activity and open tool state for diagnosis.
func TestAgentLogSemanticProgressSeparatesStreamAndToolProgress(t *testing.T) {
	options, store := agentLogFixture(t)
	logDir := t.TempDir()
	options.logDir = logDir
	log, err := openAgentLog(store, options)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Stop("test", 0)
	clock := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	log.now = func() time.Time { return clock }
	log.startedAt = clock
	log.lastGrowth = clock
	log.lastProgress = clock
	log.procRoot = t.TempDir()
	if err := os.Mkdir(filepath.Join(log.procRoot, "4242"), 0700); err != nil {
		t.Fatal(err)
	}
	log.SetFrameGate(func(modelrouter.FrameIdentity, modelrouter.DeltaCounts) bool { return true },
		func() uint64 { return 17 })

	// Stream activity alone is not semantic progress.
	clock = clock.Add(5 * time.Minute)
	log.ObserveFrame(modelrouter.FrameIdentity{RequestID: "req-1", Ordinal: 1}, modelrouter.DeltaCounts{Content: 40})
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	row := leafRows(t, log.leaf, "liveness")
	last := row[len(row)-1]
	if got := rowInt(t, last, "progressSeq"); got != 0 {
		t.Fatalf("stream frames moved progressSeq to %d", got)
	}
	if got := rowString(t, last, "lastProgressAt"); got != "2026-12-06T12:00:00Z" {
		t.Fatalf("stream frames moved lastProgressAt to %q", got)
	}
	if got := rowString(t, last, "lastActivityAt"); !strings.HasPrefix(got, "2026-12-06T12:05:00") {
		t.Fatalf("stream activity was not recorded separately: %q", got)
	}
	if got := rowInt(t, last, "streamSeq"); got != 17 {
		t.Fatalf("streamSeq = %d, want 17", got)
	}

	toolsPath := filepath.Join(logDir, "tools.jsonl")
	appendTool := func(ts, phase, callID, tool string) {
		t.Helper()
		line := fmt.Sprintf(`{"ts":%q,"tool":%q,"phase":%q,"callId":%q,"instance":"instance-fixture"}`+"\n", ts, tool, phase, callID)
		file, err := os.OpenFile(toolsPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteString(line); err != nil {
			file.Close()
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// A tool start is an open call, never progress.
	appendTool(clock.Add(time.Minute).Format(time.RFC3339Nano), "start", "c1", "shell")
	clock = clock.Add(time.Minute)
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	row = leafRows(t, log.leaf, "liveness")
	last = row[len(row)-1]
	if got := rowString(t, last, "openTool"); got != "shell" {
		t.Fatalf("openTool = %q, want shell", got)
	}
	if got := rowInt(t, last, "progressSeq"); got != 0 {
		t.Fatalf("tool start moved progressSeq to %d", got)
	}
	// Completing the tool is progress and clears the open call.
	appendTool(clock.Format(time.RFC3339Nano), "end", "c1", "shell")
	clock = clock.Add(time.Second)
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	row = leafRows(t, log.leaf, "liveness")
	last = row[len(row)-1]
	if got := rowInt(t, last, "progressSeq"); got != 1 {
		t.Fatalf("tool end progressSeq = %d, want 1", got)
	}
	if got := rowString(t, last, "lastProgressKind"); got != "tool.completed" {
		t.Fatalf("lastProgressKind = %q", got)
	}
	if _, present := last["openTool"]; present {
		t.Fatalf("ended tool is still reported open: %s", last["openTool"])
	}
	var since map[string]json.RawMessage
	if err := json.Unmarshal(last["sinceStart"], &since); err != nil {
		t.Fatal(err)
	}
	if got := string(since["endedToolCalls"]); got != "1" {
		t.Fatalf("endedToolCalls = %s, want 1", got)
	}

	// A completed turn is semantic progress; a fallback attempt is not.
	ended := clock.Format(time.RFC3339Nano)
	log.Attempt(modelrouter.AttemptRecord{RequestID: "req-1", Provider: "openrouter", Model: "m",
		Outcome: "success", StartedAt: clock.Add(-time.Minute).Format(time.RFC3339Nano), EndedAt: ended, Terminal: "stop"})
	log.Attempt(modelrouter.AttemptRecord{RequestID: "req-2", Provider: "openrouter", Model: "m",
		Outcome: "fallback", StartedAt: ended, EndedAt: ended, Terminal: "stop"})
	clock = clock.Add(time.Second)
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	row = leafRows(t, log.leaf, "liveness")
	last = row[len(row)-1]
	if got := rowInt(t, last, "progressSeq"); got != 2 {
		t.Fatalf("turn completion progressSeq = %d, want 2", got)
	}
	if got := rowString(t, last, "lastProgressKind"); got != "turn.completed" {
		t.Fatalf("turn kind = %q", got)
	}
	if got := rowString(t, last, "lastProgressAt"); !strings.HasPrefix(got, ended[:19]) {
		t.Fatalf("turn progress time = %q, want %q", got, ended)
	}
}

// Stop is the teardown path: it must release the issue claim even when a
// registry verification would block, and no later write may occur after release.
func TestStopReleasesClaimWithoutWaitingForBlockedVerification(t *testing.T) {
	options, store := storageV2Fixture(t)
	log, err := openAgentLog(store, options)
	if err != nil {
		t.Fatal(err)
	}
	unblock := make(chan struct{})
	defer close(unblock)
	log.claim = &blockingVerifyClaim{inner: log.claim, block: unblock}

	done := make(chan struct{})
	go func() {
		log.Stop("shutdown", 0)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop blocked on claim verification instead of releasing promptly")
	}
	if log.claimID != "" || log.claimHeld() {
		t.Fatal("Stop did not release the claim")
	}
	secondOptions, secondStore := agentLogFixtureFor(t, log)
	second, err := openAgentLog(secondStore, secondOptions)
	if err != nil {
		t.Fatalf("released claim was not replaceable: %v", err)
	}
	second.Stop("test", 0)
	if err := log.Sample(); !errors.Is(err, errAgentLogStopped) {
		t.Fatalf("write after stop = %v, want stopped refusal", err)
	}
}

// retryClaimClient models a dead holder whose reclaim races the holder's own
// release: the first acquire is denied, the reclaim attempt finds no suspect
// lock, and a fresh acquire then succeeds.
type retryClaimClient struct {
	calls      int
	deadHolder kudu.Process
}

func (c *retryClaimClient) Acquire(_ context.Context, req kudu.AcquireRequest) (kudu.Grant, error) {
	c.calls++
	if req.Reclaim != nil {
		return kudu.Grant{}, fmt.Errorf("%w: no longer suspect", kudu.ErrReclaim)
	}
	if c.calls == 1 {
		return kudu.Grant{}, &kudu.DeniedError{Blockers: []kudu.Blocker{{
			Resource: req.Resources[0], LeaseID: "lse_dead", Mode: kudu.ModeLock,
			Holder: kudu.Holder{Producer: "blesbok", Process: c.deadHolder},
		}}}
	}
	return kudu.Grant{Lease: kudu.Lease{ID: "lse_live"}, Token: "token_live"}, nil
}
func (c *retryClaimClient) Renew(context.Context, kudu.RenewRequest) (kudu.RenewResult, error) {
	return kudu.RenewResult{}, nil
}
func (c *retryClaimClient) Verify(context.Context, kudu.VerifyRequest) (kudu.VerifyResult, error) {
	return kudu.VerifyResult{Verified: true}, nil
}
func (c *retryClaimClient) Release(context.Context, kudu.ReleaseRequest) (kudu.ReleaseResult, error) {
	return kudu.ReleaseResult{}, nil
}

func TestClaimLockRetriesAfterReclaimRace(t *testing.T) {
	options, store := agentLogFixture(t)
	log, err := openAgentLog(store, options)
	if err != nil {
		t.Fatal(err)
	}
	// Release the open lock so the retry client can be exercised from a clean state.
	log.releaseClaim()
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	self, err := modelrouter.ReadProducerIdentity("", os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	client := &retryClaimClient{
		deadHolder: kudu.Process{Host: host, PID: 1073741824, BootID: self.BootID, StartTicks: 1},
	}
	log.claim = client
	if err := log.claimLock(); err != nil {
		t.Fatalf("claimLock after reclaim race = %v", err)
	}
	if client.calls < 3 || log.claimID != "lse_live" {
		t.Fatalf("calls=%d claimID=%q; want retry after reclaim race", client.calls, log.claimID)
	}
	log.claimToken = ""
}
