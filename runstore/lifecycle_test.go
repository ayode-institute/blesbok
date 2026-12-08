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
	"github.com/ayode-institute/blesbok/records"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func lifecycleGatewayFixture() records.Record {
	stamp := "2026-01-01T00:00:00Z"
	return records.Record{Kind: "gateway", RecordID: "gateway", Timestamp: stamp, Gateway: &records.Gateway{InstanceID: "instance", Host: "host", Role: records.Known("reviewer"), RuntimeRevision: records.Unknown("test fixture"), RawRun: records.Reference{Version: 1, Host: "host", Path: "/synthetic/raw/manifest.json", Length: 1, SHA256: strings.Repeat("a", 64), MediaType: "application/json", ArtifactVersion: "blesbok-run-v1"}, Lifecycle: records.Lifecycle{State: "active", Phase: "serving", StartedAt: stamp, UpdatedAt: stamp}}}
}

// A journal-only store (no projector) is the storage-v2 shape: the raw journal
// is authoritative, no collection body is built, and typed lifecycle admission
// still succeeds and still updates the derived admission index.
func TestJournalOnlyStoreAdmitsLifecycle(t *testing.T) {
	s, err := New(t.TempDir(), "reviewer", identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.RecordLifecycle(lifecycleGatewayFixture()); err != nil {
		t.Fatalf("journal-only lifecycle refused: %v", err)
	}
	if len(s.projectionRecords) != 0 || s.projectionBytes != 0 {
		t.Fatal("journal-only store built a projection body")
	}
	if e := s.ProjectionError(); e != nil {
		t.Fatal(e)
	}
	stats := s.derivedIndex.Stats()
	if stats.Entries != 1 || stats.Bytes == 0 {
		t.Fatalf("typed entity not indexed: %+v", stats)
	}
	paths, _ := filepath.Glob(filepath.Join(s.Dir, "journal", "*.jsonl"))
	if len(paths) != 1 {
		t.Fatalf("journal segments = %d, want 1", len(paths))
	}
}

func TestLifecycleCommitBeforeProjectionAndReplay(t *testing.T) {
	var store *Store
	projected := map[string][]byte{}
	project := func(path string, b []byte) error {
		if bytes.Contains(b, []byte(`"kind":"gateway"`)) {
			r, e := OpenCollection(store.Dir, "lifecycle.jsonl")
			if e != nil {
				return e
			}
			raw, e := io.ReadAll(r)
			r.Close()
			if e != nil {
				return e
			}
			if !bytes.Contains(raw, []byte(`"kind":"gateway"`)) {
				return errors.New("projection preceded raw commit")
			}
		}
		projected[path] = bytes.Clone(b)
		return nil
	}
	var err error
	store, err = New(t.TempDir(), "reviewer", identity, project)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Record("events", map[string]any{"kind": "capture"}); err != nil {
		t.Fatal(err)
	}
	if err = store.RecordLifecycle(lifecycleGatewayFixture()); err != nil {
		t.Fatal(err)
	}
	// Capture and lifecycle share the raw journal sequence; the aggregate has no false gap.
	for _, b := range projected {
		for _, line := range bytes.Split(bytes.TrimSpace(b), []byte{'\n'}) {
			row, e := records.Decode(line)
			if e != nil {
				t.Fatal(e)
			}
			if row.Kind == "gateway" && row.Sequence != 2 {
				t.Fatal("lifecycle lost shared journal sequence")
			}
		}
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	before := map[string][]byte{}
	for p, b := range projected {
		before[p] = bytes.Clone(b)
	}
	if err = ReplayToUnverifiedSink(store.Dir, func(p string, b []byte) error { projected[p] = bytes.Clone(b); return nil }); err != nil {
		t.Fatal(err)
	}
	for p, b := range before {
		if !bytes.Equal(b, projected[p]) {
			t.Fatal("replay changed typed identity")
		}
	}
}
func TestLifecycleProjectionUncertaintyRetainsRawAndRefusesMore(t *testing.T) {
	s, e := New(t.TempDir(), "reviewer", identity, func(string, []byte) error { return errors.New("synthetic mount outage") })
	if e != nil {
		t.Fatal(e)
	}
	if e = s.RecordLifecycle(lifecycleGatewayFixture()); e == nil {
		t.Fatal("false acknowledgement")
	}
	paths, _ := filepath.Glob(filepath.Join(s.Dir, "journal", "*.jsonl"))
	if len(paths) != 1 {
		t.Fatal("durable record lost")
	}
	before, _ := os.ReadFile(paths[0])
	if e = s.RecordLifecycle(lifecycleGatewayFixture()); e == nil {
		t.Fatal("continued after uncertainty")
	}
	after, _ := os.ReadFile(paths[0])
	if !bytes.Equal(before, after) {
		t.Fatal("uncertain retry duplicated history")
	}
	s.Close()
	writes := 0
	if e = ReplayToUnverifiedSink(s.Dir, func(string, []byte) error { writes++; return nil }); e != nil || writes == 0 {
		t.Fatal(e, writes)
	}
}
func TestLifecycleEnvelopeRedactionAndTransitionRefusal(t *testing.T) {
	s, e := New(t.TempDir(), "reviewer", identity, func(string, []byte) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	// This schema has no producer field: a row is this gateway's by construction.
	// What must still be refused is a record whose identity or kind belongs to a
	// writer that is not this store.
	r := lifecycleGatewayFixture()
	r.StreamID = "another-workspace-1-2"
	if s.RecordLifecycle(r) == nil {
		t.Fatal("caller supplied envelope accepted")
	}
	r = lifecycleGatewayFixture()
	r.Kind = "review"
	if s.RecordLifecycle(r) == nil {
		t.Fatal("kind this gateway does not own accepted")
	}
	if s.Record("lifecycle", lifecycleGatewayFixture()) == nil {
		t.Fatal("untyped lifecycle admission")
	}
	r = lifecycleGatewayFixture()
	if e = s.RecordLifecycle(r); e != nil {
		t.Fatal(e)
	}
	r.Gateway.InstanceID = "changed"
	if s.RecordLifecycle(r) == nil {
		t.Fatal("immutable identity changed")
	}
	sensitive, e := New(t.TempDir(), "reviewer", func(b []byte) ([]byte, error) {
		return bytes.ReplaceAll(b, []byte("reviewer"), []byte("REDACTED")), nil
	}, func(string, []byte) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer sensitive.Close()
	if sensitive.RecordLifecycle(lifecycleGatewayFixture()) == nil {
		t.Fatal("rewrote lifecycle identity")
	}
	paths, _ := filepath.Glob(filepath.Join(sensitive.Dir, "journal", "*.jsonl"))
	if len(paths) != 0 {
		t.Fatal("secret metadata persisted")
	}
}
func TestLifecycleReplayRejectsLaterConflictBeforeAnyProjection(t *testing.T) {
	s, e := New(t.TempDir(), "reviewer", identity, func(string, []byte) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	if e = s.RecordLifecycle(lifecycleGatewayFixture()); e != nil {
		t.Fatal(e)
	}
	s.Close()
	path := filepath.Join(s.Dir, "journal", segmentName(0)+".jsonl")
	raw, _ := os.ReadFile(path)
	var ev Event
	if e = json.Unmarshal(raw, &ev); e != nil {
		t.Fatal(e)
	}
	rec, e := records.Decode(ev.Data)
	if e != nil {
		t.Fatal(e)
	}
	rec.Sequence = 2
	rec.EventID = rec.StreamID + "-2"
	rec.Digest = ""
	rec.Gateway.InstanceID = "changed"
	ev.Sequence = 2
	ev.Data, e = records.Encode(rec)
	if e != nil {
		t.Fatal(e)
	}
	line, _ := json.Marshal(ev)
	raw = append(raw, append(line, '\n')...)
	if e = os.WriteFile(path, raw, 0600); e != nil {
		t.Fatal(e)
	}
	writes := 0
	if e = ReplayToUnverifiedSink(s.Dir, func(string, []byte) error { writes++; return nil }); e == nil || writes != 0 {
		t.Fatal("corrupt lifecycle projected", e, writes)
	}
}

func TestLifecycleReplayRejectsMissingTypedSequence(t *testing.T) {
	s, e := New(t.TempDir(), "reviewer", identity, func(string, []byte) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	if e = s.RecordLifecycle(lifecycleGatewayFixture()); e != nil {
		t.Fatal(e)
	}
	s.Close()
	path := filepath.Join(s.Dir, "journal", segmentName(0)+".jsonl")
	raw, _ := os.ReadFile(path)
	var ev Event
	if e = json.Unmarshal(raw, &ev); e != nil {
		t.Fatal(e)
	}
	rec, e := records.Decode(ev.Data)
	if e != nil {
		t.Fatal(e)
	}
	rec.Sequence = 2
	rec.EventID = rec.StreamID + "-2"
	rec.Digest = ""
	ev.Data, e = records.Encode(rec)
	if e != nil {
		t.Fatal(e)
	}
	line, _ := json.Marshal(ev)
	if e = os.WriteFile(path, append(line, '\n'), 0600); e != nil {
		t.Fatal(e)
	}
	writes := 0
	if e = ReplayToUnverifiedSink(s.Dir, func(string, []byte) error { writes++; return nil }); e == nil || e.Error() != "lifecycle journal sequence mismatch" || writes != 0 {
		t.Fatal("missing lifecycle sequence projected", e, writes)
	}
}

func TestLifecycleAdmissionSequenceOverflowRefusesBeforePersistence(t *testing.T) {
	writes := 0
	s, err := New(t.TempDir(), "reviewer", identity, func(string, []byte) error { writes++; return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.seq = uint64(math.MaxInt64)
	before := s.seq
	if err = s.RecordLifecycle(lifecycleGatewayFixture()); !errors.Is(err, records.ErrLimit) {
		t.Fatal("overflow accepted", err)
	}
	if s.seq != before || writes != 0 {
		t.Fatal("refusal changed durable state")
	}
	paths, _ := filepath.Glob(filepath.Join(s.Dir, "journal", "*.jsonl"))
	if len(paths) != 0 {
		t.Fatal("overflow wrote raw history")
	}
}

// A priced provider attempt completes through the real admission gate. The
// schema encodes no float, so the charge is decimal text; before that rule the
// completion was refused as an invalid record and the whole gateway was poisoned.
func TestLifecycleAdmitsAPricedAttemptCompletion(t *testing.T) {
	store, err := New(t.TempDir(), "reviewer", identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err = store.RecordLifecycle(lifecycleGatewayFixture()); err != nil {
		t.Fatalf("gateway: %v", err)
	}
	unknown := func() records.CountValue {
		return records.CountValue{State: "unknown", Reason: "not measured"}
	}
	usageUnknown := records.Usage{Input: unknown(), Cached: unknown(), Output: unknown(), Reasoning: unknown()}
	known := func(n int64) records.CountValue {
		return records.CountValue{State: "known", Value: &n}
	}
	correlation := records.Correlation{Version: 1, Mode: "unattributed", Reason: "test"}
	call := records.Record{Kind: "model-call", RecordID: "call-1", Timestamp: "2026-01-01T00:00:01Z",
		ModelCall: &records.ModelCall{GatewayID: "gateway", Correlation: correlation,
			Lifecycle: records.Lifecycle{State: "active", Phase: "serving", StartedAt: "2026-01-01T00:00:01Z", UpdatedAt: "2026-01-01T00:00:01Z"},
			Transport: records.Transport{Outcome: "pending"}, ProviderAttemptIDs: []string{}, Usage: usageUnknown}}
	if err = store.RecordLifecycle(call); err != nil {
		t.Fatalf("call: %v", err)
	}
	attempt := func(stamp, state, phase, finished string, transport records.Transport, usage records.Usage, cost string) records.Record {
		return records.Record{Kind: "provider-attempt", RecordID: "attempt-1", Timestamp: stamp,
			ProviderAttempt: &records.ProviderAttempt{GatewayID: "gateway", ModelCallID: "call-1", Correlation: correlation, Ordinal: 1,
				Provider: records.Known("vercel"), Model: records.Known("model"),
				Lifecycle: records.Lifecycle{State: state, Phase: phase, StartedAt: "2026-01-01T00:00:02Z", UpdatedAt: stamp, FinishedAt: finished},
				Transport: transport, Usage: usage, CostUSD: cost}}
	}
	if err = store.RecordLifecycle(attempt("2026-01-01T00:00:02Z", "active", "serving", "", records.Transport{Outcome: "pending"}, usageUnknown, "")); err != nil {
		t.Fatalf("attempt start: %v", err)
	}
	cost := attempt("2026-01-01T00:00:03Z", "completed", "finished", "2026-01-01T00:00:03Z",
		records.Transport{Outcome: "success"},
		records.Usage{Input: known(1200), Cached: known(1000), Output: known(30), Reasoning: unknown()},
		"0.001234567")
	if err = store.RecordLifecycle(cost); err != nil {
		t.Fatalf("priced completion refused: %v", err)
	}
}
