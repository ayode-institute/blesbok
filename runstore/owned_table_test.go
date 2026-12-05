// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

// an owned table holds the RECORDS, at run level, so a field is
// addressable through Sassaby's own selectors.
//
// Every projection collection holds capture-event rows that REFERENCE the
// journal. That is right for an index, but it means `@modelrouter[_last]` is an
// artifact pointer and reading one field still requires seeking into the journal.
// An owned table is exempt from the projection encoding and from decode-on-verify,
// which is what makes `@modelrouter[_last].deadlines.context_budget_fraction`
// work on a real mount.
//
// MUTATION KILLED: emptying ownedTableCollections stops the run-level projection
// and fails the first assertion; routing the file back through the projection
// reader fails the destination assertions.

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/ayode-institute/blesbok/records"
)

func TestOwnedTableProjectsRunLevelRawRows(t *testing.T) {
	root := t.TempDir()
	projected := map[string]string{}
	project := func(path string, data []byte) error {
		projected[path] = string(data)
		return nil
	}
	store, err := New(root, "atlas", identity, project)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rows := []map[string]any{
		{"request_id": "req-1", "deadlines": map[string]any{"context_budget_fraction": 0.75}, "prompt_tokens_cached_reported": 1024},
		{"request_id": "req-2", "deadlines": map[string]any{"context_budget_fraction": 0.5}, "prompt_tokens_cached_reported": 93762},
	}
	for _, row := range rows {
		if err := store.Record("modelrouter", row); err != nil {
			t.Fatalf("record: %v", err)
		}
	}

	tablePath := filepath.Join(store.Run, "@modelrouter")
	table, ok := projected[tablePath]
	if !ok {
		t.Fatalf("no run-level @modelrouter was projected; got %v", sortedKeys(projected))
	}

	lines := strings.Split(strings.TrimSuffix(table, "\n"), "\n")
	if len(lines) != len(rows) {
		t.Fatalf("rows = %d; want %d", len(lines), len(rows))
	}
	var last map[string]any
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &last); err != nil {
		t.Fatalf("last row is not JSON: %v", err)
	}
	if _, envelope := last["captureEvent"]; envelope {
		t.Fatalf("the table holds references, so no field is addressable: %s", lines[len(lines)-1])
	}
	if last["request_id"] != "req-2" {
		t.Fatalf("last row request_id = %v; want req-2", last["request_id"])
	}
	deadlines, ok := last["deadlines"].(map[string]any)
	if !ok || deadlines["context_budget_fraction"] != 0.5 {
		t.Fatalf("deadlines.context_budget_fraction = %v; the nested selector needs the real record shape", last["deadlines"])
	}

	// The projection views are unchanged: the journal row is still indexed.
	var events string
	for path, data := range projected {
		if strings.HasSuffix(path, "@events") {
			events += data
		}
	}
	if !strings.Contains(events, `"captureEvent"`) {
		t.Fatal("@events no longer carries capture-event rows for the owned collection")
	}
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// TestOwnedExemptionIsRunLevelOnly pins the HIGH finding: a sharded projection
// collection shares the basename, and exempting it would disable the
// decode-on-verify the collection contract depends on.
func TestOwnedExemptionIsRunLevelOnly(t *testing.T) {
	cases := map[string]bool{
		filepath.Join("host", "20261201", "run", "@modelrouter"):                                true,
		filepath.Join("host", "20261201", "run", records.ProjectionRoot, "s01", "@modelrouter"): false,
		filepath.Join("host", "20261201", "run", "@events"):                                     false,
		filepath.Join("host", "20261201", "run", "@manifest"):                                   false,
	}
	for path, want := range cases {
		if got := ownedTablePath(path); got != want {
			t.Fatalf("ownedTablePath(%q) = %v; want %v", path, got, want)
		}
	}
}

// TestOwnedTableFailureIsNotFatal pins the MEDIUM finding about blast radius: a
// view that cannot be published must not stop the projection, because
// lifecycle admission refuses a run with a sticky projection error.
func TestOwnedTableFailureIsNotFatal(t *testing.T) {
	projected := map[string]bool{}
	project := func(path string, data []byte) error {
		projected[path] = true
		// Only the RUN-LEVEL table fails; the sharded projection collection is a
		// different file and must still project (and still be allowed to be fatal).
		if strings.HasSuffix(path, "@modelrouter") && !strings.Contains(path, records.ProjectionRoot) {
			return errors.New("simulated owned-table outage")
		}
		return nil
	}
	store, err := New(t.TempDir(), "atlas", identity, project)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Record("modelrouter", map[string]any{"request_id": "req-1"}); err != nil {
		t.Fatalf("record: %v", err)
	}
	if err := store.ProjectionError(); err != nil {
		t.Fatalf("an owned-table outage became a fatal projection error: %v", err)
	}
	if !projected[filepath.Join(store.Run, records.ProjectionRoot, "s00000000000000000001", "@events")] {
		t.Fatal("the projection stopped when the owned table failed")
	}
}

// TestOwnedTableBoundIsSharedByLiveAndReplay pins the finding that replay wrote the
// table WITHOUT the bound the live path enforces: an unbounded replay publishes a
// file the live projection truncated, so the digests can never match. Both call
// sites now go through this one function, so exercising it here covers both.
func TestOwnedTableBoundIsSharedByLiveAndReplay(t *testing.T) {
	const limit = 120
	buffer := map[string][]byte{}
	kept := 0
	for index := 0; index < 50; index++ {
		event := Event{Collection: "modelrouter", Data: []byte(fmt.Sprintf(`{"request_id":"req-%02d"}`, index))}
		ok, err := appendOwnedTableRow(buffer, event, limit)
		if err != nil {
			t.Fatalf("append %d: %v", index, err)
		}
		if !ok {
			break
		}
		kept++
	}
	if kept == 0 {
		t.Fatal("the bound refused the first row")
	}
	if kept == 50 {
		t.Fatal("the bound never engaged; a long run would grow the table without limit")
	}
	if got := len(buffer["modelrouter"]); got > limit {
		t.Fatalf("buffer = %d bytes; the bound of %d was exceeded", got, limit)
	}
}
