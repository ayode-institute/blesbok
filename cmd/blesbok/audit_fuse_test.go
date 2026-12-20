// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ayode-institute/blesbok/modelrouter"
	"github.com/ayode-institute/blesbok/records"
)

// TestAuditWritesNoProjectionToSassaby pins the storage-v2 contract on a real
// mount: a gateway run is journal-only, so opening it, recording diagnostics and
// admitting typed lifecycle records must leave the Sassaby namespace untouched.
// The same behaviour is covered without FUSE elsewhere; this test proves the
// absence through the mount itself.
func TestAuditWritesNoProjectionToSassaby(t *testing.T) {
	mount := lifecycleTestMount(t)
	root := durableTempDir(t)
	cfg, err := modelrouter.LoadFile("../../examples/agents.json")
	if err != nil {
		t.Fatal(err)
	}
	audit, err := openAudit(serveOptions{config: cfg, stateRoot: root, sassabyRoot: mount,
		instructions: "../../examples/instructions/manifest.json"}, testToken)
	if err != nil {
		t.Fatal(err)
	}
	defer audit.store.Close()
	if err = audit.store.Record("events", map[string]any{"kind": "storage-v2"}); err != nil {
		t.Fatal(err)
	}
	raw, err := audit.store.RunReference()
	if err != nil {
		t.Fatal(err)
	}
	lifecycle, err := modelrouter.StartGatewayLifecycle(audit.store, raw,
		records.Known(audit.role), records.Unknown("storage-v2 test"))
	if err != nil {
		t.Fatalf("journal-only lifecycle refused: %v", err)
	}
	if err = lifecycle.CloseWithError(nil); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(mount)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		var names []string
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("journal-only audit wrote %v into the Sassaby mount", names)
	}
	if _, err = os.Stat(filepath.Join(mount, audit.store.Run)); !os.IsNotExist(err) {
		t.Fatalf("run tree appeared in the Sassaby mount: %v", err)
	}
}
