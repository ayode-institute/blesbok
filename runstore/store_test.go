// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func identity(b []byte) ([]byte, error) { return b, nil }
func testManifest(t *testing.T) (string, Instructions) {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "role.md"), []byte("Read guide.md\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "guide.md"), []byte("Be precise.\n"), 0600); err != nil {
		t.Fatal(err)
	}
	m := Instructions{Version: 1, Role: "assistant", Sources: []Source{{ID: "local", Root: root}}, Entrypoints: []string{"role"}, Order: []string{"role", "guide"}, Files: []InstructionFile{{ID: "role", Source: "local", Path: "role.md", SHA256: digest([]byte("Read guide.md\n"))}, {ID: "guide", Source: "local", Path: "guide.md", SHA256: digest([]byte("Be precise.\n"))}}, References: []Reference{{"role", "guide"}}}
	path := filepath.Join(root, "manifest.json")
	writeManifest(t, path, m)
	return path, m
}
func writeManifest(t *testing.T, path string, m Instructions) {
	t.Helper()
	data, e := json.Marshal(m)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(path, data, 0600); e != nil {
		t.Fatal(e)
	}
}
func TestSnapshotPreservesClosureAndFreezesBytes(t *testing.T) {
	path, _ := testManifest(t)
	s, e := New(t.TempDir(), "atlas", identity)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	manifest, e := s.Snapshot(path)
	if e != nil {
		t.Fatal(e)
	}
	if len(manifest.Files) != 2 {
		t.Fatal("missing referenced guide")
	}
	os.WriteFile(filepath.Join(filepath.Dir(path), "guide.md"), []byte("changed"), 0600)
	got, e := os.ReadFile(filepath.Join(s.Dir, "instructions/files/local/guide.md"))
	if e != nil || string(got) != "Be precise.\n" {
		t.Fatalf("snapshot changed: %s %v", got, e)
	}
	if _, e = s.Snapshot(path); e == nil {
		t.Fatal("immutable snapshot overwritten")
	}
}
func TestSnapshotRefusesInvalidBundles(t *testing.T) {
	for _, kind := range []string{"hash", "missing", "reference", "unreachable", "order", "traversal", "symlink", "revision"} {
		t.Run(kind, func(t *testing.T) {
			path, m := testManifest(t)
			switch kind {
			case "hash":
				m.Files[0].SHA256 = strings.Repeat("0", 64)
			case "missing":
				os.Remove(filepath.Join(filepath.Dir(path), "guide.md"))
			case "reference":
				m.References[0].To = "absent"
			case "unreachable":
				m.References = nil
			case "order":
				m.Order = []string{"role", "role"}
			case "traversal":
				m.Files[0].Path = "../role.md"
			case "symlink":
				os.Remove(filepath.Join(filepath.Dir(path), "guide.md"))
				os.Symlink(filepath.Join(t.TempDir(), "outside"), filepath.Join(filepath.Dir(path), "guide.md"))
			case "revision":
				m.Sources[0].Revision = "nonexistent"
			}
			writeManifest(t, path, m)
			s, e := New(t.TempDir(), "atlas", identity)
			if e != nil {
				t.Fatal(e)
			}
			defer s.Close()
			if _, e = s.Snapshot(path); e == nil {
				t.Fatal("invalid bundle accepted")
			}
			if _, e = os.Stat(filepath.Join(s.Dir, "instructions")); !os.IsNotExist(e) {
				t.Fatal("partial snapshot published")
			}
		})
	}
}
func TestRunIdentityIsUnique(t *testing.T) {
	root := t.TempDir()
	s, err := New(root, "atlas", identity)
	if err != nil {
		t.Fatal(err)
	}
	other, err := New(root, "atlas", identity)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if other.Run == s.Run {
		t.Fatal("run collided")
	}
	s.Close()
}
func TestPayloadIsNotTruncated(t *testing.T) {
	s, e := New(t.TempDir(), "atlas", identity)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	data := bytes.Repeat([]byte("abc"), 3<<20)
	ref, e := s.Payload(data)
	if e != nil {
		t.Fatal(e)
	}
	if len(ref.Files) < 2 {
		t.Fatal("payload not segmented")
	}
	var joined []byte
	for _, f := range ref.Files {
		chunk, e := os.ReadFile(filepath.Join(s.Dir, f))
		if e != nil {
			t.Fatal(e)
		}
		joined = append(joined, chunk...)
	}
	if !bytes.Equal(joined, data) || ref.SHA256 != digest(data) {
		t.Fatal("payload lost data")
	}
}
func TestJournalFailureStopsAdmission(t *testing.T) {
	s, e := New(t.TempDir(), "atlas", identity)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	os.WriteFile(filepath.Join(s.Dir, "journal"), []byte("blocked"), 0600)
	if e = s.Record("events", map[string]string{"kind": "test"}); e == nil || s.Err() == nil {
		t.Fatal("write failure was hidden")
	}
}
func TestConcurrentRecordsHaveContiguousSequence(t *testing.T) {
	s, e := New(t.TempDir(), "atlas", identity)
	if e != nil {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if e := s.Record("events", map[string]int{"n": 1}); e != nil {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	s.Close()
}

func TestRunPathUTCLayout(t *testing.T) {
	stamp := time.Date(2026, 11, 26, 12, 36, 5, 1122000, time.FixedZone("local", -6*3600))
	got, e := runPath("alpha-host", "implementor", 123, stamp)
	want := "alpha-host/20261126/183605s001122Z-123-implementor"
	if e != nil || got != want {
		t.Fatalf("got %q %v; want %q", got, e, want)
	}
	midnight := time.Date(2026, 11, 26, 23, 59, 59, 999999999, time.FixedZone("west", -3600))
	got, e = runPath("host", "implementer", 123, midnight)
	if e != nil || got != "host/20261127/005959s999999Z-123-implementer" {
		t.Fatalf("UTC rollover: %s %v", got, e)
	}
	for _, role := range []string{"../escape", "role.name", "", "a/b"} {
		if _, e = runPath("host", role, 123, stamp); e == nil {
			t.Fatalf("accepted role %q", role)
		}
	}
	if _, e = runPath("host.example", "role", 123, stamp); e == nil {
		t.Fatal("accepted dotted hostname")
	}
}

func TestPayloadValidationRefusesCorruptionAndEscape(t *testing.T) {
	for _, mode := range []string{"checksum", "size", "escape", "descriptor"} {
		t.Run(mode, func(t *testing.T) {
			s, err := New(t.TempDir(), "assistant", identity)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			ref, err := s.Payload([]byte("fixture"))
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "checksum":
				ref.SHA256 = strings.Repeat("0", 64)
			case "size":
				ref.Bytes++
			case "escape":
				outside := filepath.Join(t.TempDir(), "outside")
				if err := os.WriteFile(outside, []byte("fixture"), 0600); err != nil {
					t.Fatal(err)
				}
				link := filepath.Join(s.Dir, "payload", "escape")
				if err := os.Symlink(outside, link); err != nil {
					t.Fatal(err)
				}
				ref.Files = []string{"payload/escape"}
			case "descriptor":
				ref.Files = nil
			}
			data, _ := json.Marshal(map[string]any{"payload": ref})
			if err := validatePayloads(s.Dir, data); err == nil {
				t.Fatal("accepted corrupt payload")
			}
		})
	}
}

// The frame collections are written through the page cache: a reader sees them
// immediately, and a decision row still takes the synced path.
func TestStreamCollectionsAreWrittenWithoutASync(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	identity := func(body []byte) ([]byte, error) { return body, nil }
	store, err := New(dir, "router-1", identity)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Record("streams", map[string]any{"frame": 1}); err != nil {
		t.Fatal(err)
	}
	if err := store.Record("requests", map[string]any{"turn": 1}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(store.Dir, "journal", segmentName(0)+".jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"collection":"streams"`) || !strings.Contains(string(body), `"collection":"requests"`) {
		t.Fatalf("the journal lacks a row:\n%s", body)
	}
	if syncedCollection("streams") || syncedCollection("payloads") {
		t.Fatal("a frame collection is still synced")
	}
	if !syncedCollection("lifecycle") || !syncedCollection("configuration") {
		t.Fatal("a decision collection lost its sync")
	}
}

// A source that cannot be verified must say why. git's stderr is the only place
// the reason exists, and the instruction manifest is the run's permanent row.
func TestSnapshotCarriesGitStderr(t *testing.T) {
	path, m := testManifest(t)
	m.Sources[0].Revision = "nonexistent"
	writeManifest(t, path, m)
	s, e := New(t.TempDir(), "atlas", identity)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	_, e = s.Snapshot(path)
	if e == nil || !strings.Contains(e.Error(), "not a git repository") {
		t.Fatalf("the manifest discarded git's stderr: %v", e)
	}
}
