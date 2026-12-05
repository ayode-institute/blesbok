// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ayode-institute/blesbok/modelrouter"
)

// TestGatewayWritesTheRunReferenceBeforeItServes pins the rule behind that defect: the
// requirement at the launch boundary: the attribution record and the ready
// file's trace directory exist BEFORE the listener accepts a call, so a run that
// dies has already left its trace reference behind.
func TestGatewayWritesTheRunReferenceBeforeItServes(t *testing.T) {
	path := writeTestPolicy(t)
	cfg, err := modelrouter.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(defaultTokenEnv, testToken)
	// The trace directory must satisfy the durability rule the gateway ENFORCES
	//, so it comes from the verified fixture, never t.TempDir():
	// under a tmpfs $TMPDIR a bare t.TempDir() is refused at launch and this
	// test never sees a ready file at all.
	traceDir := filepath.Join(durableTempDir(t), "modelrouter-trace")
	readyFile := filepath.Join(t.TempDir(), "runtime", "gateway.json")
	reportPath := writeTestReport(t, cfg)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errorsCh := make(chan error, 1)
	go func() {
		errorsCh <- serveHTTP(ctx, serveOptions{
			config:     cfg,
			listen:     "127.0.0.1:0",
			readyFile:  readyFile,
			reportPath: reportPath,
			tokenEnv:   defaultTokenEnv,
			traceDir:   traceDir,
			attribution: modelrouter.Attribution{
				IssueNumber: 7694,
				EntryPoint:  modelrouter.EntryPointRunPRReview,
				RunID:       "run-launch",
			},
		})
	}()

	deadline := time.Now().Add(5 * time.Second)
	var document map[string]any
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(readyFile)
		if err == nil {
			if err := json.Unmarshal(data, &document); err != nil {
				t.Fatal(err)
			}
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if document == nil {
		t.Fatalf("ready file never appeared: %v", <-errorsCh)
	}

	// The launcher's discovery surface: which issue this gateway serves and
	// where its trace lives.
	if document["trace_dir"] != traceDir {
		t.Fatalf("ready file trace_dir = %v; want %s", document["trace_dir"], traceDir)
	}
	if document["attribution_recorded"] != true {
		t.Fatalf("ready file says attribution was not recorded: %#v", document)
	}
	if number, _ := document["issue_number"].(float64); int64(number) != 7694 {
		t.Fatalf("ready file issue_number = %v; want 7694", document["issue_number"])
	}

	records, skipped, err := modelrouter.ReadRunAttributions(traceDir)
	if err != nil || skipped != 0 {
		t.Fatalf("ReadRunAttributions: err=%v skipped=%d", err, skipped)
	}
	if len(records) != 1 {
		t.Fatalf("got %d attribution records before serving; want 1", len(records))
	}
	record := records[0]
	if record.IssueNumber != 7694 || record.EntryPoint != modelrouter.EntryPointRunPRReview ||
		record.RunID != "run-launch" || record.Source != modelrouter.AttributionSourceLauncher {
		t.Fatalf("record = %+v", record)
	}
	// The identity is captured by the producing process at write time.
	if record.Producer.PID != os.Getpid() || record.Producer.StartTicks == 0 || record.Producer.BootID == "" {
		t.Fatalf("record has no usable producing identity: %+v", record.Producer)
	}
}

// TestGatewayServesUnattributedWhenNoIssueIsDeclared: an entry point that does
// not know its issue records NOTHING and says so — no default issue, and no
// attribution file.
func TestGatewayServesUnattributedWhenNoIssueIsDeclared(t *testing.T) {
	path := writeTestPolicy(t)
	cfg, err := modelrouter.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(defaultTokenEnv, testToken)
	// Same verified durable fixture as the test above: the gateway refuses a
	// tmpfs trace directory, so a bare t.TempDir() here would assert against a
	// launch that never happened.
	traceDir := filepath.Join(durableTempDir(t), "modelrouter-trace")
	readyFile := filepath.Join(t.TempDir(), "runtime", "gateway.json")
	reportPath := writeTestReport(t, cfg)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errorsCh := make(chan error, 1)
	go func() {
		errorsCh <- serveHTTP(ctx, serveOptions{
			config: cfg, listen: "127.0.0.1:0", readyFile: readyFile,
			reportPath: reportPath, tokenEnv: defaultTokenEnv, traceDir: traceDir,
		})
	}()

	deadline := time.Now().Add(5 * time.Second)
	var document map[string]any
	for time.Now().Before(deadline) {
		data, readErr := os.ReadFile(readyFile)
		if readErr == nil {
			if err := json.Unmarshal(data, &document); err != nil {
				t.Fatal(err)
			}
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if document == nil {
		// Report WHY the gateway never became ready: the original bare
		// t.Fatal("ready file never appeared") discarded the refusal that
		// explained it.
		t.Fatalf("ready file never appeared: %v", <-errorsCh)
	}
	if document["attribution_recorded"] != false {
		t.Fatalf("ready file claims attribution without an issue: %#v", document)
	}
	if _, present := document["issue_number"]; present {
		t.Fatalf("ready file invented an issue number: %#v", document)
	}
	if records, _, err := modelrouter.ReadRunAttributions(traceDir); err != nil || len(records) != 0 {
		t.Fatalf("an unattributed gateway wrote %+v (err=%v)", records, err)
	}
}

// TestAttributionFlagsRefuseAnIssueWithoutAnEntryPoint: the gateway refuses at
// STARTUP rather than writing a half-attributed trace, and it refuses before
// any listener exists.
func TestAttributionFlagsRefuseAnIssueWithoutAnEntryPoint(t *testing.T) {
	err := run([]string{"-attribution-issue", "7694", "-config", writeTestPolicy(t), "-token-env", defaultTokenEnv})
	if err == nil || !strings.Contains(err.Error(), "entry point") {
		t.Fatalf("an issue with no entry point was accepted: %v", err)
	}
	if err := run([]string{"-attribution-issue", "-3", "-attribution-entry-point", "run_pr_review"}); err == nil {
		t.Fatal("a negative issue number was accepted")
	}
}
