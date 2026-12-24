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
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ayode-institute/blesbok/records"
)

func lifecycleGatewayFixture() records.Record {
	stamp := "2026-01-01T00:00:00Z"
	return records.Record{Kind: "gateway", RecordID: "gateway", Timestamp: stamp, Gateway: &records.Gateway{InstanceID: "instance", Host: "host", Role: records.Known("reviewer"), RuntimeRevision: records.Unknown("test fixture"), RawRun: records.Reference{Version: 1, Host: "host", Path: "/synthetic/raw/manifest.json", Length: 1, SHA256: strings.Repeat("a", 64), MediaType: "application/json", ArtifactVersion: "blesbok-run-v1"}, Lifecycle: records.Lifecycle{State: "active", Phase: "serving", StartedAt: stamp, UpdatedAt: stamp}}}
}

// A journal-only store is the storage-v2 shape: the raw journal is
// authoritative, no projection body is built, and typed lifecycle admission
// still succeeds and still updates the derived admission index.
func TestJournalOnlyStoreAdmitsLifecycle(t *testing.T) {
	s, err := New(t.TempDir(), "reviewer", identity)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.RecordLifecycle(lifecycleGatewayFixture()); err != nil {
		t.Fatalf("journal-only lifecycle refused: %v", err)
	}
	stats := s.derivedIndex.Stats()
	if stats.Entries != 1 || stats.Bytes == 0 {
		t.Fatalf("typed entity not indexed: %+v", stats)
	}
	paths, _ := filepath.Glob(filepath.Join(s.Dir, "journal", "*.jsonl"))
	if len(paths) != 1 {
		t.Fatalf("journal segments = %d, want 1", len(paths))
	}
	if _, err = os.Stat(filepath.Join(s.Dir, records.FormatMarker)); err != nil {
		t.Fatalf("raw layout marker missing: %v", err)
	}
}

func TestLifecycleSharesJournalSequence(t *testing.T) {
	store, err := New(t.TempDir(), "reviewer", identity)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Record("events", map[string]any{"kind": "capture"}); err != nil {
		t.Fatal(err)
	}
	if err = store.RecordLifecycle(lifecycleGatewayFixture()); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	paths, _ := filepath.Glob(filepath.Join(store.Dir, "journal", "*.jsonl"))
	if len(paths) != 1 {
		t.Fatalf("journal segments = %d", len(paths))
	}
	raw, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSpace(raw), []byte{'\n'})
	if len(lines) != 2 {
		t.Fatalf("journal rows = %d, want 2", len(lines))
	}
	var lifecycle Event
	if err = json.Unmarshal(lines[1], &lifecycle); err != nil {
		t.Fatal(err)
	}
	if lifecycle.Sequence != 2 || lifecycle.Collection != "lifecycle" {
		t.Fatalf("lifecycle row = %+v", lifecycle)
	}
	row, err := records.Decode(lifecycle.Data)
	if err != nil || row.Kind != "gateway" || row.Sequence != 2 {
		t.Fatalf("lifecycle record = %+v, %v", row, err)
	}
}

func TestLifecycleEnvelopeRedactionAndTransitionRefusal(t *testing.T) {
	s, e := New(t.TempDir(), "reviewer", identity)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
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
	})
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

func TestLifecycleAdmissionSequenceOverflowRefusesBeforePersistence(t *testing.T) {
	s, err := New(t.TempDir(), "reviewer", identity)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.seq = uint64(math.MaxInt64)
	before := s.seq
	if err = s.RecordLifecycle(lifecycleGatewayFixture()); !errors.Is(err, records.ErrLimit) {
		t.Fatal("overflow accepted", err)
	}
	if s.seq != before {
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
	store, err := New(t.TempDir(), "reviewer", identity)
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
