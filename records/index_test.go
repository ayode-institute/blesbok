// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package records

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func openTestIndex(t *testing.T) (*Index, string) {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	index, err := OpenIndex(root, "facts")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { index.Close() })
	return index, dir
}

func lowerIndexCap(t *testing.T, entries int, bytes int64) {
	t.Helper()
	priorEntries, priorBytes := IndexMaxEntries, IndexMaxBytes
	IndexMaxEntries, IndexMaxBytes = entries, bytes
	t.Cleanup(func() { IndexMaxEntries, IndexMaxBytes = priorEntries, priorBytes })
}

func TestIndexCandidateStateIsInvisibleUntilCommit(t *testing.T) {
	index, _ := openTestIndex(t)
	ctx := context.Background()
	if _, ok, err := index.Get(ctx, "latest/gateway/gateway-1"); err != nil || ok {
		t.Fatal("empty index reported a value", err, ok)
	}
	update, err := index.Prepare([]Entry{{Key: "latest/gateway/gateway-1", Value: []byte(`{"state":"active"}`)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := index.Get(ctx, "latest/gateway/gateway-1"); err != nil || ok {
		t.Fatal("prepared state was visible before commit", err, ok)
	}
	if stats := index.Stats(); stats.Entries != 0 || stats.Bytes != 0 {
		t.Fatalf("prepared state counted before commit: %+v", stats)
	}
	if err = update.Commit(); err != nil {
		t.Fatal(err)
	}
	value, ok, err := index.Get(ctx, "latest/gateway/gateway-1")
	if err != nil || !ok || string(value) != `{"state":"active"}` {
		t.Fatalf("committed state unreadable: %v %v %s", err, ok, value)
	}
	if stats := index.Stats(); stats.Entries != 1 || stats.Bytes == 0 {
		t.Fatalf("committed state not counted: %+v", stats)
	}
}

func TestIndexAbortDiscardsCandidates(t *testing.T) {
	index, _ := openTestIndex(t)
	update, err := index.Prepare([]Entry{{Key: "latest/gateway/gateway-1", Value: []byte(`{}`)}})
	if err != nil {
		t.Fatal(err)
	}
	if err = update.Abort(); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := index.Get(context.Background(), "latest/gateway/gateway-1"); err != nil || ok {
		t.Fatal("aborted candidate became visible", err, ok)
	}
	if stats := index.Stats(); stats.Entries != 0 || stats.Bytes != 0 {
		t.Fatalf("aborted candidate counted: %+v", stats)
	}
	if err = update.Commit(); err == nil {
		t.Fatal("an aborted update could still commit")
	}
	if err = update.Abort(); err != nil {
		t.Fatalf("second abort was not idempotent: %v", err)
	}
}

func TestIndexRefusesMalformedCandidates(t *testing.T) {
	index, _ := openTestIndex(t)
	for name, entries := range map[string][]Entry{
		"empty":          {},
		"empty-key":      {{Key: "", Value: []byte("v")}},
		"duplicate-key":  {{Key: "a", Value: []byte("1")}, {Key: "a", Value: []byte("2")}},
		"oversize-value": {{Key: "a", Value: make([]byte, indexMaxValueBytes+1)}},
		"oversize-key":   {{Key: string(make([]byte, indexMaxKeyBytes+1)), Value: []byte("v")}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := index.Prepare(entries); err == nil {
				t.Fatalf("%s accepted", name)
			}
		})
	}
	if stats := index.Stats(); stats.Entries != 0 {
		t.Fatalf("rejected candidates were counted: %+v", stats)
	}
}

func TestIndexEntryCapRefusesRatherThanGrows(t *testing.T) {
	lowerIndexCap(t, 2, 1<<20)
	index, _ := openTestIndex(t)
	for n := 0; n < 2; n++ {
		update, err := index.Prepare([]Entry{{Key: "k" + itoa(int64(n)), Value: []byte("v")}})
		if err != nil {
			t.Fatal(err)
		}
		if err = update.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := index.Prepare([]Entry{{Key: "k9", Value: []byte("v")}}); !errors.Is(err, ErrLimit) {
		t.Fatalf("entry cap did not refuse: %v", err)
	}
	if stats := index.Stats(); stats.Entries != 2 {
		t.Fatalf("refused entry was counted: %+v", stats)
	}
}

func TestIndexByteCapRefusesRatherThanGrows(t *testing.T) {
	lowerIndexCap(t, 1<<20, 64)
	index, _ := openTestIndex(t)
	update, err := index.Prepare([]Entry{{Key: "k", Value: make([]byte, 32)}})
	if err != nil {
		t.Fatal(err)
	}
	if err = update.Commit(); err != nil {
		t.Fatal(err)
	}
	second, err := index.Prepare([]Entry{{Key: "k2", Value: make([]byte, 32)}})
	if err != nil {
		t.Fatal(err)
	}
	if err = second.Commit(); !errors.Is(err, ErrLimit) {
		t.Fatalf("byte cap did not refuse: %v", err)
	}
	// A refused commit must leave the log exactly as it was: the identity and the
	// byte count a later reader relies on cannot advance for a write that failed.
	if stats := index.Stats(); stats.Entries != 1 || stats.Bytes != int64(indexFrameHeader+1+32) {
		t.Fatalf("refused commit advanced the index: %+v", stats)
	}
	if _, ok, err := index.Get(context.Background(), "k2"); err != nil || ok {
		t.Fatal("refused commit published a value", err, ok)
	}
}

func TestIndexRefusesAReplacedLog(t *testing.T) {
	index, dir := openTestIndex(t)
	if err := os.Remove(filepath.Join(dir, "facts", "data")); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := index.Get(context.Background(), "k"); err == nil || ok {
		t.Fatal("removed log still answered a read", err, ok)
	}
	if _, err := index.Prepare([]Entry{{Key: "k", Value: []byte("v")}}); err == nil {
		t.Fatal("removed log still accepted candidates")
	}
}

func TestIndexRefusesToReopenAnExistingDirectory(t *testing.T) {
	index, dir := openTestIndex(t)
	if err := index.Close(); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if _, err = OpenIndex(root, "facts"); err == nil {
		t.Fatal("existing derived directory was reused")
	}
}
