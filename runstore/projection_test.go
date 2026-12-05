// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/ayode-institute/blesbok/records"
)

func TestProjectionPreservesCorrelationAndRawReference(t *testing.T) {
	projected := map[string][]byte{}
	project := func(path string, rows []byte) error { projected[path] = bytes.Clone(rows); return nil }
	store, err := New(t.TempDir(), "reviewer", identity, project)
	if err != nil {
		t.Fatal(err)
	}
	expected := records.Correlation{Version: 1, Mode: "review", ReviewID: "review-1", SegmentID: "segment-1", CallerRequestID: "call-1"}
	if err = store.Record("calls", map[string]any{"correlation": expected, "req_id": "gateway-call", "outcome": "success"}); err != nil {
		t.Fatal(err)
	}
	if err = store.ProjectionError(); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(store.Dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	machineID, err := os.ReadFile("/etc/machine-id")
	if err != nil {
		t.Fatal(err)
	}
	host, err := records.HostID(string(machineID))
	if err != nil {
		t.Fatal(err)
	}
	verifier := records.Verifier{Host: host, Roots: []*os.Root{root}}
	for path, wire := range projected {
		row, err := records.Decode(bytes.TrimSpace(wire))
		if err != nil {
			t.Fatalf("projection decode %s: %v", path, err)
		}
		if row.CaptureEvent == nil || row.CaptureEvent.Correlation != expected {
			t.Fatalf("lost correlation: %+v", row)
		}
		checked := verifier.Verify(context.Background(), row.CaptureEvent.Artifact)
		if checked.Err != nil || checked.Status != "verified" {
			t.Fatal("raw reference unverified", checked)
		}
	}
	if len(projected) != 2 {
		t.Fatal("missing projections", len(projected))
	}
	before := map[string][]byte{}
	for path, wire := range projected {
		before[path] = bytes.Clone(wire)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	if err = ReplayToUnverifiedSink(store.Dir, project); err != nil {
		t.Fatal(err)
	}
	for path, wire := range before {
		if !bytes.Equal(wire, projected[path]) {
			t.Fatal("replay changed identities")
		}
	}
}

func TestReplayRefusesCaptureWithoutProjectionMarker(t *testing.T) {
	store, err := New(t.TempDir(), "reviewer", identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Record("events", map[string]any{"kind": "old-fixture"}); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(filepath.Join(store.Dir, records.FormatMarker)); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	writes := 0
	if err = ReplayToUnverifiedSink(store.Dir, func(string, []byte) error { writes++; return nil }); err == nil || writes != 0 {
		t.Fatalf("unauthored replay changed projection: err=%v writes=%d", err, writes)
	}
}

func TestInvalidCorrelationRejectedBeforeJournalAppend(t *testing.T) {
	store, err := New(t.TempDir(), "reviewer", identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	bad := json.RawMessage(`{"version":2,"mode":"unattributed","reason":"future"}`)
	if err = store.Record("calls", map[string]any{"correlation": bad}); err == nil {
		t.Fatal("unsupported correlation accepted")
	}
	paths, _ := filepath.Glob(filepath.Join(store.Dir, "journal", "*.jsonl"))
	if len(paths) != 0 {
		t.Fatal("invalid correlation changed journal")
	}
}

func TestReplayValidatesEntireJournalBeforeProjection(t *testing.T) {
	store, err := New(t.TempDir(), "reviewer", identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	correlation := records.Correlation{Version: 1, Mode: "review", ReviewID: "review", SegmentID: "segment", CallerRequestID: "call"}
	for i := 0; i < 65; i++ {
		if err = store.Record("calls", map[string]any{"correlation": correlation}); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(store.Dir, "journal", segmentName(1)+".jsonl")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	changed := bytes.Replace(raw, []byte(`"correlation":{"version":1`), []byte(`"correlation":{"version":2`), 1)
	if bytes.Equal(raw, changed) {
		t.Fatal("corruption probe changed nothing")
	}
	if err = os.WriteFile(path, changed, 0600); err != nil {
		t.Fatal(err)
	}
	writes := 0
	if err = ReplayToUnverifiedSink(store.Dir, func(string, []byte) error { writes++; return nil }); err == nil || writes != 0 {
		t.Fatalf("invalid later segment published earlier data: err=%v writes=%d", err, writes)
	}
}
