// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

// The agent log on a REAL mount. Everything in this file is skipped unless
// SASSABY_TEST_BINARY names a Sassaby build, because the capabilities it proves
// are the mount's, not blesbok's:
//
//   - append through a `<file>[_count]` selector, which is how a collection stays
//     ONE file for the life of a run;
//   - the boundary selector a watchdog reads, `@liveness[_last].verdict`;
//   - a Kudu lock acquired, renewed and released through the mount;
//   - the digest invariant read back through the mount rather than off the source
//     directory.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ayode-institute/blesbok/modelrouter"
	"github.com/ayode-institute/kudu"
)

// startAgentLogMount starts one private Sassaby mount for this test. The
// capability probe comes first, so a pin that lacks append support fails with a
// NAMED capability message instead of a confusing assertion later.
func startAgentLogMount(t *testing.T) string {
	t.Helper()
	binary := os.Getenv("SASSABY_TEST_BINARY")
	if binary == "" {
		t.Skip("set SASSABY_TEST_BINARY to a Sassaby build for real FUSE integration")
	}
	root := t.TempDir()
	mount := filepath.Join(root, "mount")
	source := filepath.Join(root, "source")
	for _, dir := range []string{mount, source} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	var output bytes.Buffer
	cmd := exec.Command(binary, "mount", mount, "--source", source)
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = exec.Command("fusermount3", "-u", mount).Run()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	ready := false
	for attempt := 0; attempt < 100; attempt++ {
		var stat syscall.Statfs_t
		if syscall.Statfs(mount, &stat) == nil && stat.Type == 0x65735546 {
			ready = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ready {
		t.Fatalf("temporary Sassaby mount did not become ready: %s", output.String())
	}
	probe := filepath.Join(mount, "capability")
	if err := os.MkdirAll(probe, 0700); err != nil {
		t.Fatalf("capability: directory creation through the mount: %v", err)
	}
	collection := filepath.Join(probe, "@probe[_count]")
	if err := os.WriteFile(collection, []byte("{\"n\":1}\n"), 0600); err != nil {
		t.Fatalf("capability: append through [_count]: %v; this pin cannot support the agent log's one-file collection", err)
	}
	if err := os.WriteFile(collection, []byte("{\"n\":2}\n"), 0600); err != nil {
		t.Fatalf("capability: second append through [_count]: %v", err)
	}
	// Every selector read appends the mount's metadata trailer line, so a value is
	// the FIRST line and never the whole body.
	if count, err := os.ReadFile(filepath.Join(probe, "@probe._count")); err != nil || firstLine(count) != "2" {
		t.Fatalf("capability: @probe._count = %q (%v), want 2", count, err)
	}
	if last, err := os.ReadFile(filepath.Join(probe, "@probe[_last].n")); err != nil || firstLine(last) != "2" {
		t.Fatalf("capability: @probe[_last].n = %q (%v); this pin cannot serve the boundary selector a watchdog reads", last, err)
	}
	if err := os.MkdirAll(filepath.Join(mount, "claim-target"), 0700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(probe, "claim")
	if err := os.Symlink("../claim-target", link); err != nil {
		t.Fatalf("capability: relative symlink inside the mount: %v", err)
	}
	if target, err := os.Readlink(link); err != nil || target != "../claim-target" {
		t.Fatalf("capability: claim link = %q (%v), want ../claim-target", target, err)
	}
	if err := os.Remove(link); err != nil {
		t.Fatalf("capability: symlink removal inside the mount: %v", err)
	}
	return mount
}

// firstLine is a selector read's value: the mount appends a metadata trailer.
func firstLine(data []byte) string {
	line, _, _ := strings.Cut(string(data), "\n")
	return string(bytes.TrimSpace([]byte(line)))
}

// mountedRow reads one row through the mount: the mount serves the records
// followed by a metadata trailer, which is not a row.
func mountedRow(t *testing.T, path string) map[string]json.RawMessage {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	line, _, _ := strings.Cut(string(data), "\n")
	var row map[string]json.RawMessage
	if err := json.Unmarshal([]byte(line), &row); err != nil {
		t.Fatalf("%s is not a row: %s", path, line)
	}
	return row
}

// TestAgentLogOnRealMount is the capability evidence the plan required: the leaf
// is written through the mount, one file per collection, the watchdog's boundary
// selector reads the last row, and the claim is a relative link.
func TestAgentLogOnRealMount(t *testing.T) {
	mount := startAgentLogMount(t)
	options, store := agentLogFixture(t)
	// The pid check reads a real /proc entry: this process is the instance.
	options.pid = os.Getpid()
	options.root = mount
	options.leaf = filepath.Join(mount, "orchestrator", "00", "00", "00", "01", "orchestrator-00000001")
	options.issueRef = "ayode-institute/orchestrator#1"
	// The claim is the real one: the fleet's Kudu store under the mount, not the
	// in-memory client the unit fixtures use.
	options.claim = nil
	log, err := openAgentLog(store, options)
	if err != nil {
		t.Fatal(err)
	}
	clock := time.Now()
	log.now = func() time.Time { return clock }
	client, ok := log.claim.(*kudu.Client)
	if !ok {
		t.Fatalf("claim client is %T", log.claim)
	}
	if !log.claimHeld() || log.claimID == "" {
		t.Fatal("the worker holds no lock")
	}
	held, err := client.Status(context.Background(), kudu.StatusRequest{Resources: []string{log.claimResource()}})
	if err != nil || len(held.Leases) != 1 || held.Leases[0].Holder.Producer != "blesbok" {
		t.Fatalf("claim status = %+v (%v), want one blesbok lock", held.Leases, err)
	}
	// A second worker on the same issue is refused by the same store.
	secondOptions := options
	secondOptions.instance = "second-worker"
	secondOptions.claim = nil
	if _, err := openAgentLog(store, secondOptions); !errors.Is(err, ErrAgentLogClaim) {
		t.Fatalf("a live claim was taken: %v", err)
	}
	// The route's fleet store is untouched: the lock lives in its own store.
	if _, err := os.Stat(filepath.Join(mount, "fleet")); !os.IsNotExist(err) {
		t.Fatalf("the agent log wrote into the route fleet store: %v", err)
	}
	if err := log.ready(); err != nil {
		t.Fatal(err)
	}
	leaf := log.leaf
	if kind := string(mountedRow(t, filepath.Join(leaf, "@session[_last]"))["kind"]); kind != `"ready"` {
		t.Fatalf("@session[_last].kind = %s", kind)
	}
	// Provider rows through the mount, then the watchdog's own read.
	for ordinal := 1; ordinal <= 3; ordinal++ {
		log.ObserveFrame(modelrouter.FrameIdentity{RequestID: "req-fuse", Ordinal: ordinal},
			modelrouter.DeltaCounts{Content: int64(ordinal)})
		clock = clock.Add(time.Second)
	}
	log.flush()
	log.Attempt(modelrouter.AttemptRecord{RequestID: "req-fuse", Route: "vercel/a", Model: "m",
		Terminal: "done", TerminalFrame: &modelrouter.TerminalFrame{Kind: "stop", Source: "provider"}})
	if err := log.Sample(); err != nil {
		t.Fatal(err)
	}
	if kind := string(mountedRow(t, filepath.Join(leaf, "@provider[_last]"))["kind"]); kind != `"finish"` {
		t.Fatalf("@provider[_last].kind = %s", kind)
	}
	if verdict := string(mountedRow(t, filepath.Join(leaf, "@liveness[_last]"))["verdict"]); verdict != `"working"` {
		t.Fatalf("@liveness[_last].verdict = %s", verdict)
	}
	if failures := log.Failures(); failures != 0 {
		t.Fatalf("the mount lost %d agent-log writes", failures)
	}
	// ONE file per collection: four records files and nothing else in the leaf.
	entries, err := os.ReadDir(leaf)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	// The selector is how the file is WRITTEN; the directory entry is the collection
	// itself, without the `[_count]` the writer asked for.
	want := map[string]bool{"@provider": true, "@liveness": true, "@session": true, "@summary": true}
	for _, name := range names {
		if !want[name] {
			t.Fatalf("the leaf carries %v, want exactly the four collection files", names)
		}
	}
	if len(names) != len(want) {
		t.Fatalf("the leaf carries %v, want exactly the four collection files", names)
	}
	// The digest invariant, read through the mount: the first provider row cites
	// the SHA-256 of the journal entry's data member exactly as committed.
	row := mountedRow(t, filepath.Join(leaf, "@provider[0]"))
	var cited string
	if err := json.Unmarshal(row["srcDigest"], &cited); err != nil {
		t.Fatal(err)
	}
	lines := journalRows(t, store.Dir)
	if len(lines) == 0 {
		t.Fatal("no journal rows")
	}
	canonical := journalDataBytes(t, store.Dir, "provider")
	sum := sha256.Sum256(canonical)
	if cited != hex.EncodeToString(sum[:]) {
		t.Fatalf("row cites %s, journal data digest is %s", cited, hex.EncodeToString(sum[:]))
	}
	// Stop: the lock is released and the stop row is the session's last.
	log.Stop("test", 0)
	released, err := client.Status(context.Background(), kudu.StatusRequest{Resources: []string{log.claimResource()}})
	if err != nil || len(released.Leases) != 0 {
		t.Fatalf("stop left the claim behind: %+v (%v)", released.Leases, err)
	}
	if kind := string(mountedRow(t, filepath.Join(leaf, "@session[_last]"))["kind"]); kind != `"stop"` {
		t.Fatalf("@session[_last].kind after stop = %s", kind)
	}
	if state := string(mountedRow(t, filepath.Join(leaf, "@liveness[_last]"))["state"]); state != `"stopping"` {
		t.Fatalf("@liveness[_last].state after stop = %s", state)
	}
}

// journalDataBytes returns the exact bytes of the first marked journal row's
// `data` member for a collection, which is what the leaf row's srcDigest covers.
func journalDataBytes(t *testing.T, dir, collection string) []byte {
	t.Helper()
	segments, err := filepath.Glob(filepath.Join(dir, "journal", "*.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	for _, segment := range segments {
		data, err := os.ReadFile(segment)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			if line == "" {
				continue
			}
			var event struct {
				Collection  string          `json:"collection"`
				Unprojected bool            `json:"unprojected"`
				Data        json.RawMessage `json:"data"`
			}
			if err := json.Unmarshal([]byte(line), &event); err != nil {
				t.Fatal(err)
			}
			if event.Unprojected && event.Collection == collection {
				return event.Data
			}
		}
	}
	t.Fatalf("no marked %s row in the journal", collection)
	return nil
}
