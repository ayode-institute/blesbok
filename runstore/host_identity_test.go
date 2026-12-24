// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

// Package runstore preserves run evidence before publishing structured views.
package runstore

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ayode-institute/blesbok/records"
)

func TestReferencesUseOpaqueHost(t *testing.T) {
	s, err := New(t.TempDir(), "fixture", identity)
	if err != nil {
		t.Fatal(err)
	}
	machine, err := os.ReadFile("/etc/machine-id")
	if err != nil {
		t.Fatal(err)
	}
	hostID, err := records.HostID(string(machine))
	if err != nil {
		t.Fatal(err)
	}
	if err = SyncWrite(filepath.Join(s.Dir, "manifest.json"), []byte(`{"synthetic":true}`)); err != nil {
		t.Fatal(err)
	}
	ref, err := s.RunReference()
	if err != nil {
		t.Fatal(err)
	}
	if ref.Host != hostID {
		t.Fatal("run reference host is not opaque host identity")
	}
	if err = s.Record("events", map[string]string{"synthetic": "value"}); err != nil {
		t.Fatal(err)
	}
	dir := s.Dir
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "journal", "*.jsonl"))
	if err != nil || len(files) == 0 {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"hostId":"`+hostID+`"`) {
		t.Fatal("journal row does not carry opaque host identity")
	}
	if strings.Contains(string(raw), strings.TrimSpace(string(machine))) {
		t.Fatal("machine identity leaked into journal")
	}
	hostDirectory, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(s.Run, hostDirectory+string(filepath.Separator)) {
		t.Fatal("hostname raw directory layout changed")
	}
}
