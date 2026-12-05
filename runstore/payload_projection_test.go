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
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func verifyProjection(t *testing.T, data []byte) {
	t.Helper()
	for _, line := range bytes.Split(bytes.TrimSpace(data), []byte("\n")) {
		row, err := records.Decode(line)
		if err != nil || row.CaptureEvent == nil {
			t.Fatal("invalid shared capture reference", err)
		}
		ref := row.CaptureEvent.Artifact
		f, err := os.Open(ref.Path)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(io.NewSectionReader(f, ref.Offset, ref.Length))
		f.Close()
		if err != nil || int64(len(raw)) != ref.Length || digest(raw) != ref.SHA256 {
			t.Fatal("projection reference differs from raw event")
		}
	}
}
func legacyPayload(t *testing.T, s *Store, data []byte) Payload {
	t.Helper()
	name := filepath.Join("payload", "plegacy", "s"+strings.NewReplacer("0", "g", "1", "h", "2", "i", "3", "j", "4", "k", "5", "l", "6", "m", "7", "n", "8", "o", "9", "p").Replace(digest(data))+".bin")
	if err := SyncWrite(filepath.Join(s.Dir, name), data); err != nil {
		t.Fatal(err)
	}
	return Payload{Files: []string{name}, SassabyFiles: []string{payloadProjectionPath(name)}, Bytes: len(data), SHA256: digest(data)}
}
func TestPayloadProjectionAndLegacyReplay(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "ranges", true: "legacy"}[legacy], func(t *testing.T) {
			projected := map[string]string{}
			project := func(name string, data []byte) error {
				verifyProjection(t, data)
				projected[name] = string(data)
				return nil
			}
			s, err := New(t.TempDir(), "reviewer", identity, project)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			data := bytes.Repeat([]byte("evidence"), 400000)
			ref, err := s.Payload(data)
			if err != nil {
				t.Fatal(err)
			}
			if legacy {
				ref = legacyPayload(t, s, data)
			}
			got, err := ReadPayload(s.Dir, ref)
			if err != nil || !bytes.Equal(got, data) {
				t.Fatal("raw reconstruction failed", err)
			}
			if err = s.Record("payloads", map[string]any{"payload": ref}); err != nil {
				t.Fatal(err)
			}
			if len(projected) != 2 {
				t.Fatal("unexpected payload mirror", len(projected))
			}
			for _, text := range projected {
				if len(text) > 2048 || strings.Contains(text, "base64") {
					t.Fatal("bulky projection")
				}
			}
			before := map[string]string{}
			for k, v := range projected {
				before[k] = v
			}
			s.Close()
			for i := 0; i < 2; i++ {
				if err = ReplayToUnverifiedSink(s.Dir, project); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(before, projected) {
					t.Fatal("replay changed projection")
				}
			}
			if err = os.WriteFile(filepath.Join(s.Dir, ref.Files[0]), []byte("changed"), 0600); err != nil {
				t.Fatal(err)
			}
			published := false
			if err = ReplayToUnverifiedSink(s.Dir, func(string, []byte) error { published = true; return nil }); err == nil || published {
				t.Fatal("corruption published", err)
			}
		})
	}
}
func TestRangeFailuresAndAppendStability(t *testing.T) {
	for _, mode := range []string{"offset", "length", "hash", "missing", "symlink", "incomplete", "version", "projection"} {
		t.Run(mode, func(t *testing.T) {
			s, err := New(t.TempDir(), "reviewer", identity, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			ref, err := s.Payload([]byte("original"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.Payload([]byte("later")); err != nil {
				t.Fatal(err)
			}
			if got, err := ReadPayload(s.Dir, ref); err != nil || string(got) != "original" {
				t.Fatal("append changed older range", err)
			}
			switch mode {
			case "offset":
				ref.Ranges[0].Offset++
			case "length":
				ref.Ranges[0].Bytes++
			case "hash":
				ref.Ranges[0].SHA256 = strings.Repeat("0", 64)
			case "version":
				ref.Version = 3
			case "projection":
				ref.SassabyFiles = []string{"../../@unsafe"}
			case "missing":
				os.Remove(filepath.Join(s.Dir, ref.Files[0]))
			case "incomplete":
				os.Truncate(filepath.Join(s.Dir, ref.Files[0]), 3)
			case "symlink":
				outside := filepath.Join(t.TempDir(), "outside")
				os.WriteFile(outside, []byte("original"), 0600)
				os.Remove(filepath.Join(s.Dir, ref.Files[0]))
				os.Symlink(outside, filepath.Join(s.Dir, ref.Files[0]))
			}
			if _, err = ReadPayload(s.Dir, ref); err == nil {
				t.Fatal("invalid range accepted")
			}
		})
	}
}
func TestProjectionInterruptedReplayAndIncompleteJournal(t *testing.T) {
	s, err := New(t.TempDir(), "reviewer", identity, func(string, []byte) error { return errors.New("offline") })
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 130; i++ {
		if err = s.Record("events", map[string]int{"n": i}); err != nil {
			t.Fatal(err)
		}
	}
	if s.ProjectionError() == nil || s.Err() != nil {
		t.Fatal("projection outage not recoverable")
	}
	s.Close()
	n := 0
	if err = ReplayToUnverifiedSink(s.Dir, func(string, []byte) error {
		n++
		if n == 2 {
			return errors.New("interrupted")
		}
		return nil
	}); err == nil {
		t.Fatal("interruption hidden")
	}
	result := map[string]string{}
	project := func(path string, data []byte) error {
		verifyProjection(t, data)
		result[path] = string(data)
		return nil
	}
	if err = ReplayToUnverifiedSink(s.Dir, project); err != nil {
		t.Fatal(err)
	}
	if len(result) != 3 {
		t.Fatal("lost replay segments")
	}
	if err = ReplayToUnverifiedSink(s.Dir, project); err != nil {
		t.Fatal(err)
	}
	last := filepath.Join(s.Dir, "journal", segmentName(2)+".jsonl")
	f, _ := os.OpenFile(last, os.O_APPEND|os.O_WRONLY, 0600)
	f.WriteString(`{"incomplete":`)
	f.Close()
	called := false
	if err = ReplayToUnverifiedSink(s.Dir, func(string, []byte) error { called = true; return nil }); err == nil || called {
		t.Fatal("incomplete tail published")
	}
}
func TestTenThousandChunksBoundedStorage(t *testing.T) {
	projected := map[string][]byte{}
	s, err := New(t.TempDir(), "reviewer", identity, func(path string, data []byte) error { projected[path] = append([]byte(nil), data...); return nil })
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("x"), 512)
	for i := 0; i < 10000; i++ {
		ref, err := s.Payload(data)
		if err != nil {
			t.Fatal(err)
		}
		if err = s.Record("payloads", map[string]any{"payload": ref, "chunk": i}); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()
	payloads, _ := filepath.Glob(filepath.Join(s.Dir, "payload", "*", "*.bin"))
	journals, _ := filepath.Glob(filepath.Join(s.Dir, "journal", "*.jsonl"))
	var payloadBytes, journalBytes, projectedBytes int64
	for _, path := range payloads {
		info, _ := os.Stat(path)
		payloadBytes += info.Size()
	}
	for _, path := range journals {
		info, _ := os.Stat(path)
		journalBytes += info.Size()
	}
	for _, data := range projected {
		projectedBytes += int64(len(data))
		verifyProjection(t, data)
	}
	if len(payloads) != 2 || len(journals) != 157 || len(projected) != 314 || payloadBytes != 5120000 {
		t.Fatal("unbounded file counts", len(payloads), len(journals), len(projected), payloadBytes)
	}
	t.Logf("chunks=10000 payload_files=%d journal_files=%d projection_files=%d raw_payload_bytes=%d raw_journal_bytes=%d projection_bytes=%d legacy_payload_files=10000 legacy_payload_projection_files=10000", len(payloads), len(journals), len(projected), payloadBytes, journalBytes, projectedBytes)
	if err = ReplayToUnverifiedSink(s.Dir, func(_ string, data []byte) error { verifyProjection(t, data); return nil }); err != nil {
		t.Fatal(err)
	}
}

// A process may stop after durable payload append but before publishing its
// descriptor. Replay must preserve committed evidence and ignore orphan bytes.
func TestCrashBetweenPayloadAppendAndJournalPublication(t *testing.T) {
	s, err := New(t.TempDir(), "reviewer", identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := s.Payload([]byte("committed"))
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Record("payloads", map[string]any{"payload": ref}); err != nil {
		t.Fatal(err)
	}
	orphan, err := s.Payload([]byte("unpublished"))
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	// Simulate an incomplete orphan append. No committed range includes it.
	if err = os.Truncate(filepath.Join(s.Dir, orphan.Files[0]), int64(ref.Bytes+3)); err != nil {
		t.Fatal(err)
	}
	if err = ReplayToUnverifiedSink(s.Dir, func(_ string, data []byte) error { verifyProjection(t, data); return nil }); err != nil {
		t.Fatal(err)
	}
	got, err := ReadPayload(s.Dir, ref)
	if err != nil || string(got) != "committed" {
		t.Fatal("committed range lost", err)
	}
	if _, err = ReadPayload(s.Dir, orphan); err == nil {
		t.Fatal("incomplete orphan appears complete")
	}
	// Once a published range is damaged, the entire replay must refuse publication.
	os.Truncate(filepath.Join(s.Dir, ref.Files[0]), 3)
	called := false
	if err = ReplayToUnverifiedSink(s.Dir, func(string, []byte) error { called = true; return nil }); err == nil || called {
		t.Fatal("damaged committed range published")
	}
}
func TestOverlappingRangesAndLegacyParts(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "ranges", true: "legacy"}[legacy], func(t *testing.T) {
			s, err := New(t.TempDir(), "reviewer", identity, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			makePart := func(data []byte) Payload {
				if legacy {
					return legacyPayload(t, s, data)
				}
				ref, err := s.Payload(data)
				if err != nil {
					t.Fatal(err)
				}
				return ref
			}
			prefix := makePart([]byte("prefix"))
			for _, tail := range []string{"one", "second"} {
				part := makePart([]byte(tail))
				data := []byte("prefix" + tail)
				ref := Payload{Version: prefix.Version, Files: append(append([]string(nil), prefix.Files...), part.Files...), Ranges: append(append([]PayloadRange(nil), prefix.Ranges...), part.Ranges...), Bytes: len(data), SHA256: digest(data)}
				got, err := ReadPayload(s.Dir, ref)
				if err != nil || !bytes.Equal(got, data) {
					t.Fatal("overlapping descriptors lost data", err)
				}
				if err = s.Record("payloads", map[string]any{"payload": ref}); err != nil {
					t.Fatal(err)
				}
			}
			s.Close()
			if err = ReplayToUnverifiedSink(s.Dir, func(_ string, data []byte) error { verifyProjection(t, data); return nil }); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestProjectionScalarBudgetAndJournalAppendPosition(t *testing.T) {
	s, err := New(t.TempDir(), "reviewer", identity, func(_ string, data []byte) error {
		if len(data) > 2048 {
			t.Fatal("unbounded projection scalar")
		}
		verifyProjection(t, data)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.Record("events", map[string]any{"kind": strings.Repeat("k", 4096), "sequence": json.Number(strings.Repeat("1", 4096))}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(s.Dir, "journal", segmentName(0)+".jsonl")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	f.WriteString(" ")
	f.Close()
	if err = s.Record("events", map[string]bool{"next": true}); err == nil || s.Err() == nil {
		t.Fatal("changed append position accepted")
	}
}
