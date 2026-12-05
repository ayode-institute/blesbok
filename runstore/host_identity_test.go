// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

// Package runstore preserves run evidence before publishing structured views.
package runstore

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ayode-institute/blesbok/records"
)

func TestReferencesUseOpaqueHostAcrossReplay(t *testing.T) {
	root := t.TempDir()
	var first, again []byte
	s, err := New(root, "fixture", func(b []byte) ([]byte, error) { return b, nil }, func(_ string, b []byte) error { first = append(first, b...); return nil })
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
	var firstRow records.Record
	for _, line := range strings.Split(string(first), "\n") {
		if line == "" || strings.Contains(line, `"_metadata"`) {
			continue
		}
		if err = json.Unmarshal([]byte(line), &firstRow); err != nil {
			t.Fatal(err)
		}
	}
	if firstRow.CaptureEvent == nil || firstRow.CaptureEvent.Artifact.Host != hostID {
		t.Fatal("capture reference host is not opaque host identity")
	}
	if err = ReplayToUnverifiedSink(dir, func(_ string, b []byte) error { again = append(again, b...); return nil }); err != nil {
		t.Fatal(err)
	}
	if string(first) != string(again) {
		t.Fatal("host binding changed during replay")
	}
	if strings.Contains(string(first), strings.TrimSpace(string(machine))) {
		t.Fatal("machine identity leaked into projection")
	}
	hostDirectory, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(s.Run, hostDirectory+string(filepath.Separator)) {
		t.Fatal("hostname raw directory layout changed")
	}
}
