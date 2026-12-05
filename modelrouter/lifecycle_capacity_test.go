// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ayode-institute/blesbok/records"
	"github.com/ayode-institute/blesbok/runstore"
)

// The opt-in lifetime cases retain real journal rows; they do not simulate the
// old aggregate limits by increasing a constant or resetting a gateway.
func TestLifecycleLifetimeCapacity(t *testing.T) {
	if os.Getenv("BLESBOK_CAPACITY_TEST") != "1" {
		t.Skip("set BLESBOK_CAPACITY_TEST=1 for full retained-history capacity proofs")
	}
	for _, typedOnly := range []bool{false, true} {
		name := "capture"
		if typedOnly {
			name = "typed"
		}
		t.Run(name, func(t *testing.T) {
			var count, applicationBytes int64
			stream := ""
			started := time.Now()
			project := func(path string, b []byte) error {
				if !strings.HasSuffix(path, "/@events") {
					return nil
				}
				line := b[:len(b)-1]
				if at := bytes.LastIndexByte(line, '\n'); at >= 0 {
					line = line[at+1:]
				}
				row, e := records.Decode(line)
				if e != nil {
					return e
				}
				if stream == "" {
					stream = row.StreamID
				}
				if stream != row.StreamID || row.Sequence != count+1 {
					return fmt.Errorf("identity/sequence reset: %d after %d", row.Sequence, count)
				}
				count = row.Sequence
				applicationBytes += int64(len(line) + 1)
				return nil
			}
			store, e := runstore.New(t.TempDir(), "orchestrator", func(b []byte) ([]byte, error) { return b, nil }, project)
			if e != nil {
				t.Fatal(e)
			}
			defer store.Close()
			if e = runstore.SyncWrite(filepath.Join(store.Dir, "manifest.json"), []byte(`{"synthetic":true}`)); e != nil {
				t.Fatal(e)
			}

			instructionsRoot := t.TempDir()
			roleBytes := []byte("Review synthetic fixtures only.\n")
			roleDigest := sha256.Sum256(roleBytes)
			if e = os.WriteFile(filepath.Join(instructionsRoot, "role.md"), roleBytes, 0600); e != nil {
				t.Fatal(e)
			}
			manifest := runstore.Instructions{Version: 1, Role: "orchestrator", Sources: []runstore.Source{{ID: "fixture", Root: instructionsRoot}}, Entrypoints: []string{"role"}, Order: []string{"role"}, Files: []runstore.InstructionFile{{ID: "role", Source: "fixture", Path: "role.md", SHA256: hex.EncodeToString(roleDigest[:])}}, References: []runstore.Reference{}}
			manifestWire, e := json.Marshal(manifest)
			if e != nil {
				t.Fatal(e)
			}
			manifestPath := filepath.Join(instructionsRoot, "manifest.json")
			if e = os.WriteFile(manifestPath, manifestWire, 0600); e != nil {
				t.Fatal(e)
			}
			if _, e = store.Snapshot(manifestPath); e != nil {
				t.Fatal(e)
			}
			immutableInstructions, e := os.ReadFile(filepath.Join(store.Dir, "instructions", "manifest.json"))
			if e != nil {
				t.Fatal(e)
			}
			ref, e := store.RunReference()
			if e != nil {
				t.Fatal(e)
			}
			gateway, e := StartGatewayLifecycle(store, ref, records.Known("orchestrator"), records.Unknown("synthetic lifetime proof"))
			if e != nil {
				t.Fatal(e)
			}
			begin := func() context.Context {
				ctx, e := gateway.begin(context.Background())
				if e != nil {
					t.Fatal(e)
				}
				if e = beginLifecycleAttempt(ctx, ResolvedProfile{Provider: "synthetic", ModelID: "synthetic"}); e != nil {
					t.Fatal(e)
				}
				return ctx
			}
			finish := func(ctx context.Context) {
				finishLifecycleAttempt(attemptFacts{Parent: ctx, Outcome: "success", Attempt: 1})
				if e := finishLifecycleCall(ctx, nil); e != nil {
					t.Fatal(e)
				}
			}
			active := begin()
			byteCrossCount := int64(0)
			nextLog := int64(10000)
			for count <= int64(records.MaxIndexRecords) || applicationBytes <= int64(records.MaxIndexBytes) {
				if typedOnly {
					finish(active)
					active = begin()
				} else if e = store.Record("events", map[string]any{"kind": "synthetic retained progress", "ordinal": count}); e != nil {
					t.Fatal(count, e)
				}
				if applicationBytes > int64(records.MaxIndexBytes) && byteCrossCount == 0 {
					byteCrossCount = count
					t.Logf("byte boundary crossed while active: rows=%d application_bytes=%d", count, applicationBytes)
					finish(active)
					active = begin()
				}
				if count >= nextLog {
					t.Logf("retained rows=%d application_bytes=%d elapsed=%s", count, applicationBytes, time.Since(started))
					nextLog += 10000
				}
			}
			finish(active)
			// Exercise a real local fake provider on the same gateway after both limits.
			fixture := newRouterFixture(t, WithLifecycle(gateway))
			if result, e := fixture.router.Execute(context.Background(), "orchestrator", fixture.request()); e != nil || result == nil {
				t.Fatal("post-boundary model call failed", e)
			}

			retainedInstructions, e := os.ReadFile(filepath.Join(store.Dir, "instructions", "manifest.json"))
			if e != nil || !bytes.Equal(immutableInstructions, retainedInstructions) {
				t.Fatal("instruction binding changed", e)
			}
			if _, e = store.Snapshot(manifestPath); e == nil {
				t.Fatal("second startup manifest accepted")
			}
			if e = gateway.Close(); e != nil {
				t.Fatal(e)
			}
			if e = store.Close(); e != nil {
				t.Fatal(e)
			}
			expectedCount, expectedBytes := count, applicationBytes
			var replayCount, replayBytes int64
			if e = runstore.ReplayToUnverifiedSink(store.Dir, func(path string, b []byte) error {
				if !strings.HasSuffix(path, "/@events") {
					return nil
				}
				for _, line := range bytes.Split(bytes.TrimSuffix(b, []byte{'\n'}), []byte{'\n'}) {
					row, e := records.Decode(line)
					if e != nil {
						return e
					}
					replayCount++
					replayBytes += int64(len(line) + 1)
					if row.StreamID != stream || row.Sequence != replayCount {
						return fmt.Errorf("replay identity gap")
					}
				}
				return nil
			}); e != nil {
				t.Fatal(e)
			}
			if expectedCount != replayCount || expectedBytes != replayBytes {
				t.Fatal("replay lost retained evidence", expectedCount, replayCount, expectedBytes, replayBytes)
			}
			t.Logf("PASS lifetime typed_only=%t rows=%d application_bytes=%d byte_boundary_rows=%d byte_boundary_below_count_limit=%t elapsed=%s", typedOnly, count, applicationBytes, byteCrossCount, byteCrossCount < int64(records.MaxIndexRecords), time.Since(started))
		})
	}
}
