// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCollectionReaderDiscoversNestedRunsAndKeepsOrder(t *testing.T) {
	root := t.TempDir()
	s, err := New(root, "assistant", identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := s.Record("errors", map[string]any{"index": i}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Record("events", map[string]any{"ignored": true}); err != nil {
		t.Fatal(err)
	}
	dir := s.Dir
	s.Close()
	dirs, err := TraceDirectories(root)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, path := range dirs {
		found = found || path == dir
	}
	if !found {
		t.Fatal(dirs)
	}
	reader, err := OpenCollection(dir, "errors.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	decoder := json.NewDecoder(reader)
	for i := 0; i < 3; i++ {
		var row struct{ Index int }
		if err := decoder.Decode(&row); err != nil || row.Index != i {
			t.Fatalf("%+v %v", row, err)
		}
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		t.Fatal(err)
	}
}
func TestCollectionReaderLargePayloadAndCorruption(t *testing.T) {
	s, err := New(t.TempDir(), "assistant", identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Record("errors", map[string]any{"detail": strings.Repeat("x", 3<<20)}); err != nil {
		t.Fatal(err)
	}
	dir := s.Dir
	s.Close()
	r, err := OpenCollection(dir, "errors.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(r)
	r.Close()
	if err != nil || !strings.Contains(string(data), strings.Repeat("x", 3<<20)) {
		t.Fatal("large collection not reconstructed", err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "payload", "*", "*"))
	if err := os.Remove(files[0]); err != nil {
		t.Fatal(err)
	}
	r, err = OpenCollection(dir, "errors.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := io.ReadAll(r); err == nil {
		t.Fatal("missing payload accepted")
	}
}
