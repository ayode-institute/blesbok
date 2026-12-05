// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/ayode-institute/blesbok/records"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// startSassabyMount starts a private Sassaby mount for one test and tears it down
// with that test. It skips when SASSABY_TEST_BINARY is unset, so real FUSE
// integration only runs where it was opted into.
func startSassabyMount(t *testing.T) string {
	t.Helper()
	binary := os.Getenv("SASSABY_TEST_BINARY")
	if binary == "" {
		t.Skip("set SASSABY_TEST_BINARY for real FUSE integration")
	}
	root := t.TempDir()
	mount := filepath.Join(root, "mount")
	source := filepath.Join(root, "source")
	for _, p := range []string{mount, source} {
		if e := os.Mkdir(p, 0700); e != nil {
			t.Fatal(e)
		}
	}
	var output bytes.Buffer
	cmd := exec.Command(binary, "mount", mount, "--source", source)
	cmd.Stdout = &output
	cmd.Stderr = &output
	if e := cmd.Start(); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = exec.Command("fusermount3", "-u", mount).Run(); _ = cmd.Process.Kill(); _ = cmd.Wait() })
	ready := false
	for i := 0; i < 100; i++ {
		var stat syscall.Statfs_t
		if syscall.Statfs(mount, &stat) == nil && stat.Type == 0x65735546 {
			ready = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ready {
		t.Fatal("temporary Sassaby mount did not become ready")
	}
	if _, err := os.Stat(filepath.Join(mount, "missing")); !os.IsNotExist(err) {
		t.Fatalf("missing directory must not be implicit: %v", err)
	}
	return mount
}

// Opt in explicitly: this starts and unmounts only its own temporary filesystem.
func TestSassabyMountIntegration(t *testing.T) {
	root := t.TempDir()
	mount := startSassabyMount(t)
	project := SassabyProjector(mount)
	s, e := New(root, "atlas", identity, project)
	if e != nil {
		t.Fatal(e)
	}
	path, _ := testManifest(t)
	if _, e = s.Snapshot(path); e != nil {
		t.Fatal(e)
	}
	if e = s.Record("events", map[string]any{"kind": "integration"}); e != nil {
		t.Fatal(e)
	}
	if e = s.ProjectionError(); e != nil {
		t.Fatal(e)
	}
	virtual := filepath.Join(mount, s.Run, "@instructions")
	got, e := os.ReadFile(virtual)
	if e != nil || !bytes.Contains(got, []byte("captureEvent")) {
		t.Fatalf("snapshot projection: %s %v", got, e)
	}
	payload, err := s.Payload(bytes.Repeat([]byte("mounted payload"), 400000))
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Record("payloads", map[string]any{"payload": payload}); err != nil {
		t.Fatal(err)
	}
	registered, err := os.ReadFile(filepath.Join(mount, s.Run, records.ProjectionRoot, "s00000000000000000001", "@payloads"))
	if err != nil {
		t.Fatal(err)
	}
	first := bytes.SplitN(registered, []byte("\n"), 2)[0]
	verifyProjection(t, first)
	row, err := records.Decode(first)
	if err != nil || row.CaptureEvent == nil {
		t.Fatal(err)
	}
	ref := row.CaptureEvent.Artifact
	sourceFile, err := os.Open(ref.Path)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(io.NewSectionReader(sourceFile, ref.Offset, ref.Length))
	sourceFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	var event Event
	if err = json.Unmarshal(raw, &event); err != nil {
		t.Fatal(err)
	}
	var inventory struct{ Payload Payload }
	if err = json.Unmarshal(event.Data, &inventory); err != nil {
		t.Fatal(err)
	}
	if data, err := ReadPayload(s.Dir, inventory.Payload); err != nil || len(data) != payload.Bytes {
		t.Fatalf("payload reconstruction: %v", err)
	}
	// Exercise bounded replacement across several segments on real Sassaby.
	for i := 0; i < 200; i++ {
		if e = s.Record("progress", map[string]any{"sequence": i}); e != nil {
			t.Fatal(e)
		}
	}
	if e = s.ProjectionError(); e != nil {
		t.Fatal(e)
	}
	// an owned table's rows are the records themselves, so a FIELD is
	// addressable through Sassaby's own selectors on a real mount.
	// A STRUCT row, because that is what the gateway records: its field order is
	// not alphabetical, while Sassaby canonicalises keys on the way in. A map row
	// would marshal alphabetically by luck and hide a readback mismatch.
	for i, row := range []attemptRow{
		{RequestID: "req-mount-1", Agent: "agent", Deadlines: deadlinesRow{ContextBudgetFraction: 0.75}, Cached: 1024},
		{RequestID: "req-mount-2", Agent: "agent", Deadlines: deadlinesRow{ContextBudgetFraction: 0.5}, Cached: 93762},
	} {
		if e = s.Record("modelrouter", row); e != nil {
			t.Fatalf("owned record %d: %v", i, e)
		}
	}
	if e = s.ProjectionError(); e != nil {
		t.Fatalf("owned table projection: %v", e)
	}
	ownedTablePathname := filepath.Join(mount, s.Run, "@modelrouter")
	nested, e := os.ReadFile(ownedTablePathname + "[_last].deadlines.context_budget_fraction")
	if e != nil {
		t.Fatalf("nested selector read: %v", e)
	}
	// A selector read carries Sassaby's metadata trailer after the value.
	if firstLine(nested) != "0.5" {
		t.Fatalf("deadlines.context_budget_fraction = %q; want 0.5", firstLine(nested))
	}
	flat, e := os.ReadFile(ownedTablePathname + "[_last].prompt_tokens_cached_reported")
	if e != nil || firstLine(flat) != "93762" {
		t.Fatalf("prompt_tokens_cached_reported = %q (%v); want 93762", firstLine(flat), e)
	}
	// the owned table is RUN-LEVEL, so a walk of the projection root
	// does not cover it. Capture it explicitly, or every replay assertion below
	// silently ignores the newest artifact.
	liveOwned, err := os.ReadFile(ownedTablePathname)
	if err != nil {
		t.Fatalf("read the live owned table: %v", err)
	}
	// Save every live projected journal collection. Replay must be byte-identical.
	live := map[string][]byte{}
	err = filepath.Walk(filepath.Join(mount, s.Run, records.ProjectionRoot), func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() || !strings.HasPrefix(info.Name(), "@") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err == nil {
			live[path] = data
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	if e = Replay(s.Dir, SassabyReplayDestination(mount)); e != nil {
		t.Fatal(e)
	}
	for path, before := range live {
		after, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(before, after) {
			t.Fatalf("replay differs from live %s: %v", path, err)
		}
	}

	// Replay must reproduce the owned table itself.
	replayedOwned, err := os.ReadFile(ownedTablePathname)
	if err != nil || !bytes.Equal(liveOwned, replayedOwned) {
		t.Fatalf("replay did not reproduce the owned table: %v", err)
	}
	// A STALE table must be repaired, not tolerated.
	if err = os.WriteFile(ownedTablePathname, []byte("{\"request_id\":\"stale\"}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = Replay(s.Dir, SassabyReplayDestination(mount)); err != nil {
		t.Fatalf("repair replay after corruption: %v", err)
	}
	repaired, err := os.ReadFile(ownedTablePathname)
	if err != nil || !bytes.Equal(liveOwned, repaired) {
		t.Fatalf("a stale owned table was not repaired: %v", err)
	}
	// A MISSING table must be recreated.
	if err = os.Remove(ownedTablePathname); err != nil {
		t.Fatal(err)
	}
	if err = Replay(s.Dir, SassabyReplayDestination(mount)); err != nil {
		t.Fatalf("repair replay after deletion: %v", err)
	}
	recreated, err := os.ReadFile(ownedTablePathname)
	if err != nil || !bytes.Equal(liveOwned, recreated) {
		t.Fatalf("a missing owned table was not recreated: %v", err)
	}
	// An explicitly separate export destination may create a fresh hierarchy.
	exportProject := SassabyProjector(mount)
	if e = ReplayToUnverifiedSink(s.Dir, func(relative string, data []byte) error {
		return exportProject(filepath.Join("replayed", relative), data)
	}); e != nil {
		t.Fatal(e)
	}
	if data, err := ReadPayload(s.Dir, payload); err != nil || len(data) != payload.Bytes {
		t.Fatalf("payload reconstruction: %v", err)
	}
	replayed, e := os.ReadFile(filepath.Join(mount, "replayed", s.Run, "@instructions"))
	if e != nil || !bytes.Equal(got, replayed) {
		t.Fatalf("fresh hierarchy replay changed projection: %v", e)
	}
	after, e := os.ReadFile(virtual)
	if e != nil || !bytes.Equal(got, after) {
		t.Fatalf("replay changed projection: %v", e)
	}
}

// firstLine returns the value a Sassaby selector produced, before the snapshot's
// metadata trailer.
func firstLine(data []byte) string {
	line := strings.TrimSpace(string(data))
	if index := strings.IndexByte(line, '\n'); index >= 0 {
		line = strings.TrimSpace(line[:index])
	}
	return line
}

// attemptRow mirrors the gateway's record shape: its JSON field order is
// request_id, agent, deadlines - deliberately NOT the alphabetical order Sassaby
// canonicalises to.
type attemptRow struct {
	RequestID string       `json:"request_id"`
	Agent     string       `json:"agent"`
	Deadlines deadlinesRow `json:"deadlines"`
	Cached    int          `json:"prompt_tokens_cached_reported"`
}

type deadlinesRow struct {
	ContextBudgetFraction float64 `json:"context_budget_fraction"`
}

// TestOwnedTableBoundAppliesToReplay is the WIRING test for the bound, and it is
// separate from the helper test on purpose: that one exercises
// appendOwnedTableRow directly and would STILL PASS if replay reverted to an
// unbounded append, because it never calls Replay. This one lowers the bound,
// lets the LIVE projection truncate the table, then replays into a SECOND empty
// mount and requires byte equality — a replayed table that ignored the bound would
// carry the rows the live path dropped.
func TestOwnedTableBoundAppliesToReplay(t *testing.T) {
	liveMount := startSassabyMount(t)
	replayMount := startSassabyMount(t)

	original := ownedTableBytesLimit
	ownedTableBytesLimit = 400
	t.Cleanup(func() { ownedTableBytesLimit = original })

	store, err := New(t.TempDir(), "atlas", identity, SassabyProjector(liveMount))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	const recorded = 40
	for index := 0; index < recorded; index++ {
		row := map[string]any{
			"request_id": fmt.Sprintf("req-%03d", index),
			"deadlines":  map[string]any{"context_budget_fraction": 0.5},
		}
		if err = store.Record("modelrouter", row); err != nil {
			t.Fatalf("record %d: %v", index, err)
		}
	}
	if err = store.ProjectionError(); err != nil {
		t.Fatalf("projection: %v", err)
	}
	live, err := os.ReadFile(filepath.Join(liveMount, store.Run, "@modelrouter"))
	if err != nil {
		t.Fatalf("read the live table: %v", err)
	}
	body := stripTableMetadata(live)
	kept := bytes.Count(body, []byte("\n"))
	if kept == 0 || kept >= recorded {
		t.Fatalf("the bound did not engage: %d of %d rows kept in %d bytes", kept, recorded, len(body))
	}
	if len(body) > ownedTableBytesLimit {
		t.Fatalf("the live table body is %d bytes; the bound of %d was exceeded", len(body), ownedTableBytesLimit)
	}
	if err = store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if err = Replay(store.Dir, SassabyReplayDestination(replayMount)); err != nil {
		t.Fatalf("replay: %v", err)
	}
	replayed, err := os.ReadFile(filepath.Join(replayMount, store.Run, "@modelrouter"))
	if err != nil {
		t.Fatalf("read the replayed table: %v", err)
	}
	if !bytes.Equal(live, replayed) {
		t.Fatalf("replay published %d bytes against the live %d; a replay that ignores the %d-byte bound publishes rows the live path dropped",
			len(replayed), len(live), ownedTableBytesLimit)
	}
}

// Replay refuses EXTRA projections before any repair. The owned repair pass exempts
// owned paths from the inventory conflict check, and exempting every owned path let
// a table the journal cannot derive survive a replay that reported success — a
// direct contradiction of the documented contract (review MEDIUM 1,
// acceptance criterion 8).
func TestReplayRefusesAnOwnedTableTheJournalCannotDerive(t *testing.T) {
	mount := startSassabyMount(t)
	store, err := New(t.TempDir(), "atlas", identity, SassabyProjector(mount))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	// No modelrouter row is ever recorded, so @modelrouter cannot be derived.
	if err = store.Record("progress", map[string]any{"kind": "note"}); err != nil {
		t.Fatalf("record: %v", err)
	}
	if err = store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err = Replay(store.Dir, SassabyReplayDestination(mount)); err != nil {
		t.Fatalf("first replay: %v", err)
	}
	table := filepath.Join(mount, store.Run, "@modelrouter")
	if err = os.MkdirAll(filepath.Dir(table), 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(table, []byte("{\"request_id\":\"ghost\"}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	err = Replay(store.Dir, SassabyReplayDestination(mount))
	if err == nil || !strings.Contains(err.Error(), "unexpected owned table") {
		t.Fatalf("replay accepted an owned table the journal cannot derive: %v", err)
	}
	// The refusal must come BEFORE any repair write, so the planted table stays.
	if _, readErr := os.ReadFile(table); readErr != nil {
		t.Fatalf("the planted table was removed by a refused replay: %v", readErr)
	}
}
