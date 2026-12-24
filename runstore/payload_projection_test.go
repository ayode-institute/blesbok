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
	"testing"
)

func legacyPayload(t *testing.T, s *Store, data []byte) Payload {
	t.Helper()
	name := filepath.Join("payload", "plegacy", "s"+strings.NewReplacer("0", "g", "1", "h", "2", "i", "3", "j", "4", "k", "5", "l", "6", "m", "7", "n", "8", "o", "9", "p").Replace(digest(data))+".bin")
	if err := SyncWrite(filepath.Join(s.Dir, name), data); err != nil {
		t.Fatal(err)
	}
	return Payload{Files: []string{name}, SassabyFiles: []string{payloadProjectionPath(name)}, Bytes: len(data), SHA256: digest(data)}
}

func TestPayloadReadAndLegacyDescriptors(t *testing.T) {
	s, err := New(t.TempDir(), "reviewer", identity)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	data := bytes.Repeat([]byte("evidence"), 400000)
	for _, legacy := range []bool{false, true} {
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
	}
}

func TestRangeFailuresAndAppendStability(t *testing.T) {
	for _, mode := range []string{"offset", "length", "hash", "missing", "symlink", "incomplete", "version", "projection"} {
		t.Run(mode, func(t *testing.T) {
			s, err := New(t.TempDir(), "reviewer", identity)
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

func TestTenThousandChunksBoundedStorage(t *testing.T) {
	s, err := New(t.TempDir(), "reviewer", identity)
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
	var payloadBytes, journalBytes int64
	for _, path := range payloads {
		info, _ := os.Stat(path)
		payloadBytes += info.Size()
	}
	for _, path := range journals {
		info, _ := os.Stat(path)
		journalBytes += info.Size()
	}
	if len(payloads) != 2 || len(journals) != 157 || payloadBytes != 5120000 {
		t.Fatal("unbounded file counts", len(payloads), len(journals), payloadBytes)
	}
	t.Logf("chunks=10000 payload_files=%d journal_files=%d raw_payload_bytes=%d raw_journal_bytes=%d", len(payloads), len(journals), payloadBytes, journalBytes)
}

func TestCrashBetweenPayloadAppendAndJournalPublication(t *testing.T) {
	s, err := New(t.TempDir(), "reviewer", identity)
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
	if err = os.Truncate(filepath.Join(s.Dir, orphan.Files[0]), int64(ref.Bytes+3)); err != nil {
		t.Fatal(err)
	}
	got, err := ReadPayload(s.Dir, ref)
	if err != nil || string(got) != "committed" {
		t.Fatal("committed range lost", err)
	}
	if _, err = ReadPayload(s.Dir, orphan); err == nil {
		t.Fatal("incomplete orphan appears complete")
	}
}

func TestOverlappingRangesAndLegacyParts(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "ranges", true: "legacy"}[legacy], func(t *testing.T) {
			s, err := New(t.TempDir(), "reviewer", identity)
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
		})
	}
}

func TestJournalAppendPositionRefused(t *testing.T) {
	s, err := New(t.TempDir(), "reviewer", identity)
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
