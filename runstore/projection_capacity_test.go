// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/ayode-institute/blesbok/records"
)

type memoryReplayDestination struct {
	rows   map[string][]byte
	writes int
}

func (m *memoryReplayDestination) Inventory(run string, visit func(string) error) error {
	for path := range m.rows {
		if strings.HasPrefix(path, run+"/") {
			if err := visit(path); err != nil {
				return err
			}
		}
	}
	return nil
}
func (m *memoryReplayDestination) Read(path string) ([]byte, error) {
	b, ok := m.rows[path]
	if !ok {
		return nil, os.ErrNotExist
	}
	return bytes.Clone(b), nil
}
func (m *memoryReplayDestination) Write(path string, b []byte) error {
	m.writes++
	m.rows[path] = bytes.Clone(b)
	return nil
}

func TestVerifiedReplayRejectsConflictOrExtraBeforeRepair(t *testing.T) {
	for _, mutation := range []string{"conflict", "extra", "missing"} {
		t.Run(mutation, func(t *testing.T) {
			destination := &memoryReplayDestination{rows: map[string][]byte{}}
			s, e := New(t.TempDir(), "reviewer", identity, destination.Write)
			if e != nil {
				t.Fatal(e)
			}
			for i := 0; i < 65; i++ {
				if e = s.Record("events", map[string]int{"n": i}); e != nil {
					t.Fatal(e)
				}
			}
			if e = s.Close(); e != nil {
				t.Fatal(e)
			}
			first := filepath.Join(s.Run, records.ProjectionRoot, "s00000000000000000001", "@events")
			last := filepath.Join(s.Run, records.ProjectionRoot, "s00000000000000000065", "@events")
			retained := bytes.Clone(destination.rows[first])
			delete(destination.rows, first)
			if mutation == "conflict" {
				destination.rows[last] = []byte("wrong\n")
			}
			if mutation == "extra" {
				destination.rows[filepath.Join(s.Run, records.ProjectionRoot, "extra", "@events")] = retained
			}
			destination.writes = 0
			e = Replay(s.Dir, destination)
			if mutation != "missing" {
				if e == nil || destination.writes != 0 {
					t.Fatal("repaired before complete comparison", e, destination.writes)
				}
				return
			}
			if e != nil || destination.writes != 1 || !bytes.Equal(destination.rows[first], retained) {
				t.Fatal("missing projection repair failed", e, destination.writes)
			}
			destination.writes = 0
			if e = Replay(s.Dir, destination); e != nil || destination.writes != 0 {
				t.Fatal("replay not idempotent", e, destination.writes)
			}
		})
	}
}

func TestIndexPrepareFailureLeavesRawAndProjectionUnchanged(t *testing.T) {
	writes := 0
	s, e := New(t.TempDir(), "reviewer", identity, func(string, []byte) error { writes++; return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if e = s.RecordLifecycle(lifecycleGatewayFixture()); e != nil {
		t.Fatal(e)
	}
	if got := s.derivedIndex.Stats(); got.Entries != 1 || got.Bytes == 0 {
		t.Fatalf("derived fact not adopted: %+v", got)
	}
	// Remove the occupied derived log. This must fail as corruption, not appear as
	// an absent old entity and permit immutable gateway identity reuse.
	files, e := filepath.Glob(filepath.Join(s.derivedScratch, "facts", "*"))
	if e != nil || len(files) == 0 {
		t.Fatal(e, files)
	}
	if e = os.Remove(files[0]); e != nil {
		t.Fatal(e)
	}
	before := s.seq
	beforeWrites := writes
	if e = s.RecordLifecycle(lifecycleGatewayFixture()); e == nil {
		t.Fatal("missing derived index accepted")
	}
	if s.seq != before || writes != beforeWrites {
		t.Fatal("preparation error committed data")
	}
}

func TestLifetimeSequenceBoundary(t *testing.T) {
	s, e := New(t.TempDir(), "reviewer", identity, func(string, []byte) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	// Direct admission isolates the old sequence gate; it is deliberately not
	// represented as complete raw-history/replay evidence.
	s.seq = uint64(records.MaxIndexRecords)
	if e = s.RecordLifecycle(lifecycleGatewayFixture()); e != nil {
		t.Fatal("lifetime sequence gate remains", e)
	}
	if s.seq != uint64(records.MaxIndexRecords)+1 {
		t.Fatal("sequence reset")
	}
}

func TestProjectionGapRetainsRawDiagnosticsWithoutDerivedAdoption(t *testing.T) {
	s, e := New(t.TempDir(), "reviewer", identity, func(string, []byte) error { return errors.New("synthetic unavailable mount") })
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if e = s.Record("errors", map[string]string{"error": "synthetic"}); e != nil {
		t.Fatal(e)
	}
	if s.ProjectionError() == nil {
		t.Fatal("publication gap hidden")
	}
	if got := s.derivedIndex.Stats(); got.Entries != 0 {
		t.Fatalf("first unpublished state adopted: %+v", got)
	}
	if e = s.Record("errors", map[string]string{"error": "later diagnostic"}); e != nil {
		t.Fatal(e)
	}
	if got := s.derivedIndex.Stats(); got.Entries != 0 {
		t.Fatalf("unpublished state adopted: %+v", got)
	}
	if e = s.RecordLifecycle(lifecycleGatewayFixture()); e == nil {
		t.Fatal("typed admission after projection uncertainty")
	}
}

func TestPackingIndependentOfRawSegments(t *testing.T) {
	projected := map[string][]byte{}
	s, e := New(t.TempDir(), "reviewer", identity, func(path string, b []byte) error { projected[path] = bytes.Clone(b); return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	// Large raw values force byte-based raw rollover well before the compact
	// reference collection's 64-row boundary.
	for i := 0; i < 5; i++ {
		if e = s.Record("events", map[string]string{"text": strings.Repeat("a", 900000)}); e != nil {
			t.Fatal(e)
		}
	}
	paths, _ := filepath.Glob(filepath.Join(s.Dir, "journal", "*.jsonl"))
	if len(paths) < 2 {
		t.Fatal("fixture did not roll raw journal")
	}
	count := 0
	for path, b := range projected {
		if strings.HasSuffix(path, "/@events") {
			count++
			if bytes.Count(b, []byte{'\n'}) != 5 {
				t.Fatal("packing coupled to raw segments")
			}
		}
	}
	if count != 1 {
		t.Fatal("wrong v2 collection count", count)
	}
}

func TestReplayCancelledBeforeAnyRepair(t *testing.T) {
	destination := &memoryReplayDestination{rows: map[string][]byte{}}
	s, e := New(t.TempDir(), "reviewer", identity, nil)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Record("events", map[string]bool{"synthetic": true}); e != nil {
		t.Fatal(e)
	}
	s.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if e = ReplayContext(ctx, s.Dir, destination); !errors.Is(e, context.Canceled) || destination.writes != 0 {
		t.Fatal("cancelled recovery published", e, destination.writes)
	}
}
func TestForeignProjectionFormatRefusedWithoutRepair(t *testing.T) {
	s, e := New(t.TempDir(), "reviewer", identity, nil)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Record("events", map[string]bool{"synthetic": true}); e != nil {
		t.Fatal(e)
	}
	s.Close()
	if e = os.WriteFile(filepath.Join(s.Dir, records.FormatMarker), []byte(`{"schemaVersion":1,"owner":"blesbok","projectionVersion":0}`+"\n"), 0600); e != nil {
		t.Fatal(e)
	}
	destination := &memoryReplayDestination{rows: map[string][]byte{}}
	if e = Replay(s.Dir, destination); e == nil || destination.writes != 0 {
		t.Fatal("old format repaired", e, destination.writes)
	}
}

func TestRawParentReplacementRefusesBeforeAppend(t *testing.T) {
	for _, mode := range []string{"run", "journal"} {
		t.Run(mode, func(t *testing.T) {
			s, e := New(t.TempDir(), "reviewer", identity, func(string, []byte) error { return nil })
			if e != nil {
				t.Fatal(e)
			}
			defer s.Close()
			if e = s.Record("events", map[string]bool{"synthetic": true}); e != nil {
				t.Fatal(e)
			}
			original := s.Dir
			if mode == "journal" {
				original = filepath.Join(original, "journal")
			}
			retained := original + "-retained"
			if e = os.Rename(original, retained); e != nil {
				t.Fatal(e)
			}
			defer func() { os.Remove(original); os.Rename(retained, original) }()
			outside := t.TempDir()
			if e = os.Symlink(outside, original); e != nil {
				t.Fatal(e)
			}
			if e = s.Record("errors", map[string]bool{"synthetic": true}); e == nil {
				t.Fatal("replaced parent accepted")
			}
			entries, e := os.ReadDir(outside)
			if e != nil || len(entries) != 0 {
				t.Fatal("wrote outside original run", e)
			}
		})
	}
}

func TestProjectionFailureRetainsFirstOperationalCause(t *testing.T) {
	for _, cause := range []error{syscall.ENOSPC, io.ErrShortWrite, os.ErrPermission, context.Canceled} {
		t.Run(cause.Error(), func(t *testing.T) {
			s, e := New(t.TempDir(), "reviewer", identity, func(string, []byte) error { return cause })
			if e != nil {
				t.Fatal(e)
			}
			defer s.Close()
			if e = s.RecordLifecycle(lifecycleGatewayFixture()); !errors.Is(e, cause) {
				t.Fatal("projection first cause discarded", e)
			}
			before := s.seq
			if e = s.RecordLifecycle(lifecycleGatewayFixture()); !errors.Is(e, cause) || s.seq != before {
				t.Fatal("uncertainty lost cause or duplicated raw", e)
			}
		})
	}
}

func TestLiveDerivedWorkingSetIsBounded(t *testing.T) {
	s, e := New(t.TempDir(), "reviewer", identity, func(string, []byte) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	for i := 0; i < 1024; i++ {
		if e = s.Record("events", map[string]int{"n": i}); e != nil {
			t.Fatal(e)
		}
		if len(s.projectionRecords) > 64 || s.projectionBytes > records.CollectionBytes-256 {
			t.Fatal("unbounded projection working set")
		}
		for _, row := range s.projectionRecords {
			if row.Data != nil || row.source != nil {
				t.Fatal("projection retained raw body")
			}
		}
	}
	// A capture row carries no fact: nothing updates it, so the derived index stays
	// empty while 1024 rows are written. Derived state is proportional to the
	// entities a run touched, not to the rows it emitted.
	if stats := s.derivedIndex.Stats(); stats.Entries != 0 || stats.Bytes != 0 {
		t.Fatalf("capture rows admitted derived facts: %+v", stats)
	}
	if e = s.RecordLifecycle(lifecycleGatewayFixture()); e != nil {
		t.Fatal(e)
	}
	stats := s.derivedIndex.Stats()
	if stats.Entries != 1 || stats.Bytes == 0 {
		t.Fatalf("typed entity not indexed: %+v", stats)
	}
	if stats.Entries > records.IndexMaxEntries || stats.Bytes > records.IndexMaxBytes {
		t.Fatal("derived index past its declared cap", stats)
	}
	t.Logf("bounded live state: %+v", stats)
}

func TestFinalRawEnvelopeAmbiguityProducesNoRepair(t *testing.T) {
	s, e := New(t.TempDir(), "reviewer", identity, nil)
	if e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 65; i++ {
		if e = s.Record("events", map[string]int{"n": i}); e != nil {
			t.Fatal(e)
		}
	}
	s.Close()
	path := filepath.Join(s.Dir, "journal", segmentName(1)+".jsonl")
	wire, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	changed := bytes.Replace(wire, []byte(`"sequence":65`), []byte(`"sequence":0,"sequence":65`), 1)
	if bytes.Equal(changed, wire) {
		t.Fatal("fixture unchanged")
	}
	if e = os.WriteFile(path, changed, 0600); e != nil {
		t.Fatal(e)
	}
	destination := &memoryReplayDestination{rows: map[string][]byte{}}
	if e = Replay(s.Dir, destination); e == nil || destination.writes != 0 {
		t.Fatal("ambiguous final envelope repaired", e, destination.writes)
	}
}

// A destination callback cannot replace the validated raw tree and then obtain
// repair writes attributed to the replacement tree.
type replacingReplayDestination struct {
	*memoryReplayDestination
	replace func() error
}

func (d *replacingReplayDestination) Inventory(run string, visit func(string) error) error {
	if err := d.memoryReplayDestination.Inventory(run, visit); err != nil {
		return err
	}
	return d.replace()
}
func TestReplayRawParentReplacementRefusesBeforeRepair(t *testing.T) {
	for _, parent := range []string{"run", "journal"} {
		t.Run(parent, func(t *testing.T) {
			s, err := New(t.TempDir(), "reviewer", identity, func(string, []byte) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			if err = s.Record("events", map[string]int{"n": 1}); err != nil {
				t.Fatal(err)
			}
			if err = s.Close(); err != nil {
				t.Fatal(err)
			}
			path := s.Dir
			if parent == "journal" {
				path = filepath.Join(path, "journal")
			}
			d := &replacingReplayDestination{memoryReplayDestination: &memoryReplayDestination{rows: map[string][]byte{}}, replace: func() error {
				if err := os.Rename(path, path+"-original"); err != nil {
					return err
				}
				return os.Mkdir(path, 0700)
			}}
			if err = Replay(s.Dir, d); err == nil || d.writes != 0 {
				t.Fatal("changed source parent accepted", err, d.writes)
			}
		})
	}
}
