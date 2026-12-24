// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"encoding/json"
	"path/filepath"
	"testing"
)

func TestInvalidCorrelationRejectedBeforeJournalAppend(t *testing.T) {
	store, err := New(t.TempDir(), "reviewer", identity)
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
