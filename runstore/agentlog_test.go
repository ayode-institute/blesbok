// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	fixtureRun   = "20261206T020552Z-d78d0331d2612d23"
	fixtureLeaf  = "/mnt/sassaby/blesbok/00/00/00/01/blesbok-00000001"
	fixtureMount = "/mnt/sassaby"
)

// The default state root contains `.local`:
// `${XDG_STATE_HOME:-$HOME/.local/state}/blesbok/sassaby`. A character grammar that
// refused a dot-leading component refused this, which is the default. It must be accepted.
func TestCheckMountRootAcceptsTheDefaultDotLeadingRoot(t *testing.T) {
	for _, root := range []string{
		"/home/u/.local/state/blesbok/sassaby",
		"/mnt/sassaby",
		"/srv/a.b.c/state/sassaby",
	} {
		if err := CheckMountRoot(root, fixtureLeaf, fixtureRun); err != nil {
			t.Fatalf("root %q refused: %v", root, err)
		}
	}
}

// Absolute and clean are the destination's own conditions, and the only path rules that
// survive from the withdrawn grammar.
func TestCheckMountRootRefusesWhatTheDestinationRefuses(t *testing.T) {
	cases := map[string]string{
		"relative": "./sassaby",
		"unclean":  "/mnt/./sassaby",
		"empty":    "",
	}
	for label, root := range cases {
		if err := CheckMountRoot(root, fixtureLeaf, fixtureRun); err == nil {
			t.Fatalf("%s root %q was accepted", label, root)
		}
	}
}

// A collection component in a declared location is a projection target however it was
// meant, and a component equal to this run's id is the run tree.
func TestCheckMountRootRefusesACollectionOrRunComponent(t *testing.T) {
	if err := CheckMountRoot("/mnt/@provider/sassaby", fixtureLeaf, fixtureRun); err == nil {
		t.Fatal("a root carrying an @-prefixed component was accepted")
	} else if !errors.Is(err, ErrAgentLogLocation) || !strings.Contains(err.Error(), "@provider") {
		t.Fatalf("refusal does not name the component: %v", err)
	}
	if err := CheckMountRoot("/mnt/"+fixtureRun+"/sassaby", fixtureLeaf, fixtureRun); err == nil {
		t.Fatal("a root carrying the run id was accepted")
	} else if !strings.Contains(err.Error(), "run id") {
		t.Fatalf("refusal does not name the run id: %v", err)
	}
}

// The root is one level above the leaf, so a leaf-shaped final component means the caller
// passed the leaf where the root belongs.
func TestCheckMountRootRefusesALeafShapedFinalComponent(t *testing.T) {
	if err := CheckMountRoot("/mnt/blesbok-20240101", fixtureLeaf, fixtureRun); err == nil {
		t.Fatal("a leaf-shaped root was accepted")
	}
	// A different project's leaf name is not this leaf's leaf name.
	if err := CheckMountRoot("/mnt/other-20240101", fixtureLeaf, fixtureRun); err != nil {
		t.Fatalf("another project's leaf name was refused: %v", err)
	}
}

// The leaf is the address the launcher computes once: project, four shards, project-8digits.
func TestCheckLeafAcceptsTheCanonicalShape(t *testing.T) {
	project, err := CheckLeaf(fixtureLeaf)
	if err != nil {
		t.Fatalf("canonical leaf refused: %v", err)
	}
	if project != "blesbok" {
		t.Fatalf("project = %q, want blesbok", project)
	}
}

func TestCheckLeafRefusesWhatIsNotALeaf(t *testing.T) {
	cases := map[string]string{
		"relative":        "blesbok/00/00/00/01/blesbok-00000001",
		"unclean":         "/mnt/sassaby/blesbok/00/00/00/01/../01/blesbok-00000001",
		"short":           "/mnt/sassaby/blesbok/00/00/01/blesbok-00000001",
		"non-numeric":     "/mnt/sassaby/blesbok/aa/00/00/01/blesbok-00000001",
		"wrong name":      "/mnt/sassaby/blesbok/00/00/00/01/other-00000001",
		"short padding":   "/mnt/sassaby/blesbok/00/00/00/01/blesbok-0000001",
		"collection name": "/mnt/sassaby/@provider/00/00/00/01/@provider-00000001",
	}
	for label, leaf := range cases {
		if _, err := CheckLeaf(leaf); err == nil {
			t.Fatalf("%s leaf %q was accepted", label, leaf)
		}
	}
}

// The deferred-identity launch is given the leaf and nothing else; the issue it
// serves is the number the supplied address already carries.
func TestLeafIssueReadsTheNumberTheAddressCarries(t *testing.T) {
	issue, err := LeafIssue(fixtureLeaf)
	if err != nil || issue != 1 {
		t.Fatalf("LeafIssue(%q) = %d, %v; want 1", fixtureLeaf, issue, err)
	}
	for _, leaf := range []string{
		"blesbok/00/00/00/01/blesbok-00000001",
		"/mnt/sassaby/blesbok/00/00/00/01/blesbok-00000000",
		"/mnt/sassaby/blesbok/00/00/00/02/blesbok-00000001",
		"/mnt/sassaby/blesbok/00/00/00/01/blesbok-00000001/extra",
	} {
		if _, err := LeafIssue(leaf); err == nil {
			t.Fatalf("LeafIssue(%q) accepted a non-leaf", leaf)
		}
	}
}

// The run id is a property of the run, so only the pair can be judged: a leaf that carries
// the run id as a non-final component is the run tree wearing a leaf's shape.
func TestCheckDeclaredLocationsRefusesTheRunIDInEitherMember(t *testing.T) {
	// A leaf whose PROJECT is the run id is well-shaped, and is still the run tree.
	runLeaf := "/mnt/sassaby/" + fixtureRun + "/00/00/00/01/" + fixtureRun + "-00000001"
	if _, err := CheckDeclaredLocations(fixtureMount, runLeaf, fixtureRun); err == nil {
		t.Fatal("a leaf carrying the run id was accepted")
	} else if !strings.Contains(err.Error(), "run id") {
		t.Fatalf("refusal does not name the run id: %v", err)
	}
	project, err := CheckDeclaredLocations(fixtureMount, fixtureLeaf, fixtureRun)
	if err != nil {
		t.Fatalf("a clean pair was refused: %v", err)
	}
	if project != "blesbok" {
		t.Fatalf("project = %q", project)
	}
}

// captureProjector records every live projection so a test can assert the run
// tree gained nothing from a marked row.
type captureProjector struct {
	paths map[string]string
	order []string
}

func newCaptureProjector() *captureProjector {
	return &captureProjector{paths: map[string]string{}}
}

func (c *captureProjector) project(relative string, body []byte) error {
	if _, seen := c.paths[relative]; !seen {
		c.order = append(c.order, relative)
	}
	c.paths[relative] = digest(body)
	return nil
}

// journalLines reads every committed journal line of a run, in order.
func journalLines(t *testing.T, dir string) [][]byte {
	t.Helper()
	segments, err := filepath.Glob(filepath.Join(dir, "journal", "*.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(segments)
	var lines [][]byte
	for _, segment := range segments {
		data, err := os.ReadFile(segment)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range bytes.Split(data, []byte("\n")) {
			if len(line) > 0 {
				lines = append(lines, line)
			}
		}
	}
	return lines
}

// journalDataMember returns the exact bytes of one line's `data` member, which is
// what the digest invariant is stated over.
func journalDataMember(t *testing.T, line []byte) (Event, json.RawMessage) {
	t.Helper()
	var event Event
	if err := json.Unmarshal(line, &event); err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(line, &fields); err != nil {
		t.Fatal(err)
	}
	return event, fields["data"]
}

const fixtureRunID = "20261206T020552Z-d78d0331d2612d23"

func fixtureLeafPath(project string) string {
	return filepath.Join("/mnt/sassaby", project, "00", "00", "00", "01", project+"-00000001")
}

// N1: the journal's `data` member and the leaf row's srcDigest are the SAME bytes
// for a payload carrying every canonicalisation hazard at once.
func TestCanonicalPayloadIsTheJournalDataMember(t *testing.T) {
	payload := []byte(`{"text":"a<b>&c","n": 1,"pre":"\u003c","nested":{"z":2,"a":[3,4]}}`)
	canonical, err := canonicalLeafPayload(identity, payload)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(canonical, []byte(`a\u003cb\u003e\u0026c`)) {
		t.Fatalf("canonical form is not HTML-escaped: %s", canonical)
	}
	if again, err := canonicalLeafPayload(identity, canonical); err != nil || !bytes.Equal(again, canonical) {
		t.Fatalf("canonicalisation is not idempotent: %s %v", again, err)
	}
	store, err := New(t.TempDir(), "atlas", identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	seq, journaled, err := store.RecordRaw("provider", payload)
	if err != nil {
		t.Fatal(err)
	}
	row, err := BuildLeafRow(journaled, seq)
	if err != nil {
		t.Fatal(err)
	}
	var leaf struct {
		SrcSeq    uint64 `json:"srcSeq"`
		SrcDigest string `json:"srcDigest"`
	}
	if err := json.Unmarshal(row, &leaf); err != nil {
		t.Fatal(err)
	}
	if leaf.SrcSeq != seq {
		t.Fatalf("leaf row srcSeq %d, journaled %d", leaf.SrcSeq, seq)
	}
	lines := journalLines(t, store.Dir)
	if len(lines) != 1 {
		t.Fatalf("journal has %d lines, want 1", len(lines))
	}
	_, data := journalDataMember(t, lines[0])
	if leaf.SrcDigest != digest(data) {
		t.Fatalf("srcDigest %s does not cover the journal's data member %s", leaf.SrcDigest, digest(data))
	}
	if bytes.Contains(data, []byte("srcDigest")) || bytes.Contains(data, []byte("srcSeq")) {
		t.Fatal("provenance leaked into the journal payload")
	}
}

// A payload that is not an object, or that carries a name the journal's payload
// walker interprets, is refused before anything is journaled.
func TestCanonicalPayloadRefusesWhatTheRowCannotCarry(t *testing.T) {
	cases := map[string]string{
		"array":               `[1,2]`,
		"string":              `"row"`,
		"payload at top":      `{"payload":{"files":[]}}`,
		"payload nested":      `{"a":{"payload":{"x":1}}}`,
		"large_record nested": `{"a":[{"large_record":1}]}`,
		"srcSeq":              `{"srcSeq":1}`,
		"srcDigest":           `{"srcDigest":"x"}`,
		"not json":            `{"a":`,
	}
	for label, payload := range cases {
		if _, err := canonicalLeafPayload(identity, []byte(payload)); err == nil {
			t.Fatalf("%s payload %s was accepted", label, payload)
		}
	}
}

// The four agent-log collections are journaled marked; nothing else is, in either
// direction.
func TestRecordRawIsTheOnlyWayIntoTheAgentLog(t *testing.T) {
	store, err := New(t.TempDir(), "atlas", identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, collection := range AgentLogCollections {
		if err := store.Record(collection, map[string]any{"a": 1}); err == nil {
			t.Fatalf("Record accepted the agent-log collection %q", collection)
		}
		if _, _, err := store.RecordRaw(collection, []byte(`{"kind":"x"}`)); err != nil {
			t.Fatalf("RecordRaw refused %q: %v", collection, err)
		}
	}
	if _, _, err := store.RecordRaw("events", []byte(`{"a":1}`)); err == nil {
		t.Fatal("RecordRaw accepted a run-tree collection")
	}
	if _, _, err := store.RecordRaw("lifecycle", []byte(`{"a":1}`)); err == nil {
		t.Fatal("RecordRaw accepted lifecycle")
	}
}

// F11/VO6, live half: a marked row leaves the run tree exactly as it was.
func TestRecordRawProjectsNothing(t *testing.T) {
	project := newCaptureProjector()
	store, err := New(t.TempDir(), "atlas", identity, project.project)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Record("events", map[string]any{"kind": "initialized"}); err != nil {
		t.Fatal(err)
	}
	if len(project.paths) == 0 {
		t.Fatal("the control row projected nothing")
	}
	before := map[string]string{}
	for path, sum := range project.paths {
		before[path] = sum
	}
	order := len(project.order)
	for _, collection := range AgentLogCollections {
		if _, _, err := store.RecordRaw(collection, []byte(`{"kind":"row"}`)); err != nil {
			t.Fatal(err)
		}
	}
	if len(project.paths) != len(before) || len(project.order) != order {
		t.Fatalf("marked rows wrote the run tree: %v", project.paths)
	}
	for path, sum := range before {
		if project.paths[path] != sum {
			t.Fatalf("%s changed after a marked row", path)
		}
	}
}

// F11/VO6, replay half, and F11c: the inventory replay expects equals the control
// run's, and a marked row that lost its marker is REFUSED rather than projected.
func TestReplayExcludesMarkedRowsAndRefusesAMissingMarker(t *testing.T) {
	base := t.TempDir()
	withLog, err := New(filepath.Join(base, "with"), "atlas", identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := withLog.Record("events", map[string]any{"kind": "initialized"}); err != nil {
		t.Fatal(err)
	}
	for _, collection := range AgentLogCollections {
		if _, _, err := withLog.RecordRaw(collection, []byte(`{"kind":"row"}`)); err != nil {
			t.Fatal(err)
		}
	}
	if err := withLog.Record("events", map[string]any{"kind": "stopped"}); err != nil {
		t.Fatal(err)
	}
	logDir := withLog.Dir
	if err := withLog.Close(); err != nil {
		t.Fatal(err)
	}
	control, err := New(filepath.Join(base, "control"), "atlas", identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := control.Record("events", map[string]any{"kind": "initialized"}); err != nil {
		t.Fatal(err)
	}
	if err := control.Record("events", map[string]any{"kind": "stopped"}); err != nil {
		t.Fatal(err)
	}
	controlDir := control.Dir
	if err := control.Close(); err != nil {
		t.Fatal(err)
	}
	replayTree := func(dir string) *memoryReplayDestination {
		destination := &memoryReplayDestination{rows: map[string][]byte{}}
		if err := Replay(dir, destination); err != nil {
			t.Fatalf("replay %s: %v", dir, err)
		}
		return destination
	}
	fromLog, fromControl := replayTree(logDir), replayTree(controlDir)
	// The run NAME differs between the two runs, so compare the collection
	// inventory by suffix: the marked run must produce no collection the control
	// run did not.
	for path := range fromLog.rows {
		if strings.Contains(path, "/@provider") || strings.Contains(path, "/@liveness") ||
			strings.Contains(path, "/@session") || strings.Contains(path, "/@summary") {
			t.Fatalf("replay published an agent-log collection: %s", path)
		}
	}
	if len(fromLog.rows) != len(fromControl.rows) {
		t.Fatalf("marked run published %d files, control %d", len(fromLog.rows), len(fromControl.rows))
	}
	// The @events stream carries no marked row.
	for path, body := range fromLog.rows {
		if !strings.HasSuffix(path, "@events") {
			continue
		}
		for _, word := range AgentLogCollections {
			if bytes.Contains(body, []byte(`"collection":"`+word+`"`)) {
				t.Fatalf("@events carries a %s row: %s", word, body)
			}
		}
	}
	// The mutation: drop the marker from one marked line and replay must refuse.
	segments, err := filepath.Glob(filepath.Join(logDir, "journal", "*.jsonl"))
	if err != nil || len(segments) == 0 {
		t.Fatal(err)
	}
	data, err := os.ReadFile(segments[0])
	if err != nil {
		t.Fatal(err)
	}
	mutated := bytes.Replace(data, []byte(`,"unprojected":true`), nil, 1)
	if bytes.Equal(mutated, data) {
		t.Fatal("no marker to remove")
	}
	if err := os.WriteFile(segments[0], mutated, 0600); err != nil {
		t.Fatal(err)
	}
	destination := &memoryReplayDestination{rows: map[string][]byte{}}
	if err := Replay(logDir, destination); err == nil {
		t.Fatal("replay accepted a marked row that lost its marker")
	}
}

// D7: one append, one row, one file. Two appends leave two lines and never a
// second file.
//
// This is the PLAIN-DIRECTORY emulation, where a literal `@collection[_count]`
// filename is all there is and O_APPEND is what makes a second write a second row.
// The mount's own semantics — the selector is the append, and the directory entry
// is the bare collection name — are proven in TestAgentLogOnRealMount (cmd/blesbok,
// opt-in with SASSABY_TEST_BINARY).
func TestAppendCollectionAppendsOneRowPerWrite(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mount")
	leaf := filepath.Join(root, "blesbok", "00", "00", "00", "01", "blesbok-00000001")
	if err := os.MkdirAll(leaf, 0700); err != nil {
		t.Fatal(err)
	}
	first, err := BuildLeafRow([]byte(`{"a":1}`), 1)
	if err != nil {
		t.Fatal(err)
	}
	second, err := BuildLeafRow([]byte(`{"a":2}`), 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range [][]byte{first, second} {
		if err := AppendCollection(root, leaf, "provider", row); err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(filepath.Join(leaf, "@provider[_count]"))
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSuffix(data, []byte("\n")), []byte("\n"))
	if len(lines) != 2 {
		t.Fatalf("append wrote %d lines, want 2: %q", len(lines), data)
	}
	if !bytes.Equal(lines[0], first) || !bytes.Equal(lines[1], second) {
		t.Fatalf("appended bytes are not the rows: %q", data)
	}
	entries, err := os.ReadDir(leaf)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("append created %d files, want one collection file", len(entries))
	}
}

func TestAppendCollectionRefuses(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mount")
	leaf := filepath.Join(root, "blesbok", "00", "00", "00", "01", "blesbok-00000001")
	if err := os.MkdirAll(leaf, 0700); err != nil {
		t.Fatal(err)
	}
	good, err := BuildLeafRow([]byte(`{"a":1}`), 1)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]struct {
		root, leaf, collection string
		row                    []byte
	}{
		"unknown collection": {"", "", "events", good},
		"relative root":      {"mount", leaf, "provider", good},
		"leaf outside root":  {"", filepath.Join(t.TempDir(), "elsewhere"), "provider", good},
		"collection in leaf": {"", filepath.Join(root, "@provider", "00"), "provider", good},
		"not a leaf shape":   {"", filepath.Join(root, "x"), "provider", good},
		"non-canonical row":  {"", "", "provider", []byte(`{"b":1, "a":2}`)},
		"two rows in one":    {"", "", "provider", append(append([]byte(nil), good...), good...)},
		"empty row":          {"", "", "provider", nil},
	}
	for label, tc := range cases {
		caseRoot, caseLeaf := root, leaf
		if tc.root != "" {
			caseRoot = tc.root
		}
		if tc.leaf != "" {
			caseLeaf = tc.leaf
		}
		if err := AppendCollection(caseRoot, caseLeaf, tc.collection, tc.row); err == nil {
			t.Fatalf("%s was accepted", label)
		}
	}
}

// F13/VO8: the record sink receives marked rows verbatim, in commit order, with
// contiguous sequences, and each marked line carries no projection target and
// exactly its kind's member set.
func TestRecordSinkForwardsMarkedRowsVerbatim(t *testing.T) {
	var mu sync.Mutex
	var batches []EventBatch
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		var batch EventBatch
		if err := json.Unmarshal(body, &batch); err != nil {
			t.Error(err)
		}
		mu.Lock()
		batches = append(batches, batch)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	emitter, err := SinkEventEmitter(SinkConfig{Endpoint: server.URL, RetryDelay: -1})
	if err != nil {
		t.Fatal(err)
	}
	store, err := New(t.TempDir(), "atlas", identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	store.SetEventSink(emitter)
	if err := store.Record("events", map[string]any{"kind": "initialized"}); err != nil {
		t.Fatal(err)
	}
	row := ProviderFinishRow{RowHeader: NewRowHeader(time.Now(), RowIdentity{
		Issue: "ayode-institute/blesbok#2", Run: "atlas/run-1", Host: "fixture-host",
		Step: "planned-1", Instance: "instance-1", Agent: "agent-reviewer"}), Kind: "finish", ReqID: "req-1",
		Chars:    ClassChars{Reasoning: 3, Content: 5, ToolArgs: 7},
		Terminal: TerminalSummary{Kind: "stop", Source: "provider"}}
	if err := row.Validate(); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.RecordRaw("provider", payload); err != nil {
		t.Fatal(err)
	}
	if err := store.Record("events", map[string]any{"kind": "stopped"}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 3 {
		t.Fatalf("sink received %d batches, want 3", len(batches))
	}
	for index, batch := range batches {
		if batch.Version != EventStreamVersion {
			t.Fatalf("batch %d version %d", index, batch.Version)
		}
		if batch.Bytes != len(batch.Events) || batch.SHA256 != digest([]byte(batch.Events)) {
			t.Fatalf("batch %d digest does not cover its events", index)
		}
		var event Event
		if err := json.Unmarshal([]byte(batch.Events), &event); err != nil {
			t.Fatal(err)
		}
		if event.Sequence != uint64(index+1) {
			t.Fatalf("batch %d carries sequence %d, want %d", index, event.Sequence, index+1)
		}
	}
	marked := batches[1].Events
	if !strings.Contains(marked, `"unprojected":true`) {
		t.Fatalf("marked line carries no marker: %s", marked)
	}
	if !noProjectionTarget(t, []byte(marked)) {
		t.Fatalf("marked line carries a projection target: %s", marked)
	}
	var decoded struct {
		Collection string                     `json:"collection"`
		Data       map[string]json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal([]byte(marked), &decoded); err != nil {
		t.Fatal(err)
	}
	if !agentLogCollection(decoded.Collection) {
		t.Fatalf("marked line collection %q", decoded.Collection)
	}
	want := []string{"agent", "chars", "host", "instance", "issue", "kind", "reqId", "run", "step", "terminal", "ts", "v"}
	var got []string
	for key := range decoded.Data {
		got = append(got, key)
	}
	sort.Strings(got)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("finish row members %v, want %v", got, want)
	}
}

// noProjectionTarget is the D4d(d) predicate: no `/`-separated component of any
// string in the line begins with `@`, and none equals the run id unless it is
// final. The run id is read out of the same line, so no external path knowledge
// is needed.
func noProjectionTarget(t *testing.T, line []byte) bool {
	t.Helper()
	var document map[string]json.RawMessage
	if err := json.Unmarshal(line, &document); err != nil {
		t.Fatal(err)
	}
	var run string
	if err := json.Unmarshal(document["run"], &run); err != nil {
		t.Fatal(err)
	}
	runID := filepath.Base(run)
	var value any
	if err := json.Unmarshal(line, &value); err != nil {
		t.Fatal(err)
	}
	clean := true
	var visit func(any)
	visit = func(node any) {
		switch typed := node.(type) {
		case map[string]any:
			for _, child := range typed {
				visit(child)
			}
		case []any:
			for _, child := range typed {
				visit(child)
			}
		case string:
			components := strings.Split(typed, "/")
			for index, component := range components {
				if strings.HasPrefix(component, "@") {
					clean = false
				}
				if component == runID && index != len(components)-1 {
					clean = false
				}
			}
		}
	}
	visit(value)
	return clean
}

// Every row carries one identity: version, instant, canonical issue, the
// writer's run and host, and the instance's step, instance and agent. A header
// that omits any of them is refused where the row is built.
func TestRowHeaderCarriesTheWholeIdentity(t *testing.T) {
	identity := RowIdentity{
		Issue: "ayode-institute/blesbok#2", Run: "host/router/1-2026", Host: "builder",
		Step: "planned-3", Instance: "034659s212925Z-513796", Agent: "agent-reviewer",
	}
	header := NewRowHeader(time.Now(), identity)
	if err := header.Validate(); err != nil {
		t.Fatalf("a complete header was refused: %v", err)
	}
	encoded, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &members); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"v", "ts", "issue", "run", "host", "step", "instance", "agent"} {
		if _, present := members[name]; !present {
			t.Fatalf("the header omits %q: %s", name, encoded)
		}
	}
	for name, clear := range map[string]func(*RowHeader){
		"issue":     func(h *RowHeader) { h.Issue = "" },
		"run":       func(h *RowHeader) { h.Run = "" },
		"host":      func(h *RowHeader) { h.Host = "" },
		"step":      func(h *RowHeader) { h.Step = "" },
		"instance":  func(h *RowHeader) { h.Instance = "" },
		"agent":     func(h *RowHeader) { h.Agent = "" },
		"ts":        func(h *RowHeader) { h.TS = "yesterday" },
		"version":   func(h *RowHeader) { h.V = 2 },
		"issue ref": func(h *RowHeader) { h.Issue = "blesbok#2" },
	} {
		broken := header
		clear(&broken)
		if err := broken.Validate(); err == nil {
			t.Fatalf("a header without %s was accepted: %+v", name, broken)
		}
	}
}

// The canonical issue belongs to the launcher and the project and number belong
// to the leaf. They must name one issue; a ref that disagrees in either half is
// refused rather than written beside an address it does not describe.
func TestCheckIssueRefProvesTheLeafAddress(t *testing.T) {
	if err := CheckIssueRef("ayode-institute/blesbok#2", "blesbok", 2); err != nil {
		t.Fatalf("a matching ref was refused: %v", err)
	}
	// The leaf project is the repository name with dots replaced by hyphens; the
	// canonical issue keeps the dots. Both written forms normalize to the same
	// address.
	for _, project := range []string{"codermerlin-academy-backend", "codermerlin.academy-backend"} {
		if err := CheckIssueRef("ayode-institute/codermerlin.academy-backend#2", project, 2); err != nil {
			t.Fatalf("a dotted repository was refused against project %q: %v", project, err)
		}
	}
	for name, ref := range map[string]string{
		"another number":   "ayode-institute/blesbok#3",
		"another repo":     "ayode-institute/klipspringer#2",
		"no owner":         "blesbok#2",
		"no number":        "ayode-institute/blesbok#",
		"zero":             "ayode-institute/blesbok#0",
		"trailing segment": "ayode-institute/blesbok#2#3",
		"whitespace":       " ayode-institute/blesbok#2",
	} {
		if err := CheckIssueRef(ref, "blesbok", 2); err == nil {
			t.Fatalf("a %s ref was accepted: %q", name, ref)
		}
	}
}

// The ready row declares the collections this writer covers, while `covers` is
// the umbrella's covered-issue list: only canonical issues other than its own,
// with no duplicates. A single-issue ready row omits covers entirely.
func TestReadyRowDistinguishesCollectionsFromCoveredIssues(t *testing.T) {
	identity := RowIdentity{
		Issue: "ayode-institute/blesbok#1", Run: "builder/router/1", Host: "builder",
		Step: "planned-1", Instance: "instance-1", Agent: "agent-reviewer",
	}
	row := SessionReadyRow{
		RowHeader: NewRowHeader(time.Now(), identity), Kind: "ready",
		Leaf:        "/mount/blesbok/00/00/00/01/blesbok-00000001",
		Collections: RowCoverNames(), LiveLink: true,
		InstructionDigest: "digest", SassabyRoot: "/mount",
	}
	if err := row.Validate(); err != nil {
		t.Fatalf("a single-issue ready row was refused: %v", err)
	}
	row.Covers = []string{"ayode-institute/blesbok#2", "ayode-institute/klipspringer#2"}
	if err := row.Validate(); err != nil {
		t.Fatalf("canonical covered issues were refused: %v", err)
	}
	for name, covers := range map[string][]string{
		"bare project":  {"blesbok#2"},
		"its own issue": {"ayode-institute/blesbok#1"},
		"duplicate":     {"ayode-institute/blesbok#2", "ayode-institute/blesbok#2"},
	} {
		broken := row
		broken.Covers = covers
		if err := broken.Validate(); err == nil {
			t.Fatalf("a ready row with %s covers was accepted", name)
		}
	}
	row.Collections = []string{"provider"}
	if err := row.Validate(); err == nil {
		t.Fatal("a ready row that declared only one collection was accepted")
	}
	row.Collections = RowCoverNames()
	row.ReadyFile = "state/ready.json"
	if err := row.Validate(); err == nil {
		t.Fatal("a relative ready file was accepted")
	}
}

// The gateway does not own the agent tree, so the stop row omits the killed-tree
// count until a launcher can report it; it never reports a false zero.
func TestStopRowOmitsUnknownTreeCount(t *testing.T) {
	identity := RowIdentity{
		Issue: "ayode-institute/blesbok#1", Run: "builder/router/1", Host: "builder",
		Step: "planned-1", Instance: "instance-1", Agent: "agent-reviewer",
	}
	row := SessionStopRow{
		RowHeader: NewRowHeader(time.Now(), identity), Kind: "stop",
		Reason: "shutdown", ExitCode: 0, WallMs: 1,
	}
	if err := row.Validate(); err != nil {
		t.Fatalf("a stop row without a tree count was refused: %v", err)
	}
	negative := -1
	row.TreeKilled = &negative
	if err := row.Validate(); err == nil {
		t.Fatal("a negative tree count was accepted")
	}
}
