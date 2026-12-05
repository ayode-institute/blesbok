// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// failingStreamRouter builds a router whose SINGLE provider is unavailable, so
// every invocation makes exactly one attempt and then fails. A single attempt
// keeps the record count unambiguously one per request, which is what the
// directory-creation and repetition cases need to assert.
func failingStreamRouter(t *testing.T, recorder *PayloadRecorder) *Router {
	t.Helper()
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(unavailable.Close)
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", unavailable.URL, 1)
	return NewRouter(mustParse(t, doc), WithAttemptRecorder(recorder.AppendAttemptRecord))
}

// unwritableTraceDirectory returns a trace path whose parent is a REGULAR FILE,
// so MkdirAll fails deterministically. Unlike a permission bit, this blocks
// even a test running as root, and it needs no chmod cleanup.
func unwritableTraceDirectory(t *testing.T) string {
	t.Helper()
	blocker := filepath.Join(t.TempDir(), "trace-parent-is-a-file")
	if err := os.WriteFile(blocker, []byte("not a directory"), 0o600); err != nil {
		t.Fatalf("create blocking file: %v", err)
	}
	return filepath.Join(blocker, "trace")
}

// TestFirstFailedAttemptCreatesTraceDirectoryBeforeAnyPayload is the first
// acceptance case. A streaming attempt reaches appendJSONLine BEFORE any payload
// is recorded, so the trace directory must already be created by that write. A
// directory that does not pre-exist is the normal fleet case, not an edge case.
func TestFirstFailedAttemptCreatesTraceDirectoryBeforeAnyPayload(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fresh-trace-root")
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("precondition: trace directory already exists (%v)", err)
	}

	var diagnostics bytes.Buffer
	recorder := &PayloadRecorder{Dir: dir, Diagnostics: &diagnostics}
	router := failingStreamRouter(t, recorder)

	ctx := WithRequestID(context.Background(), "first-failure-7735")
	if _, err := router.ExecuteStream(ctx, "implementer", streamBody(), nil, &syncBuffer{}, nil); err == nil {
		t.Fatal("an unavailable provider must fail the request")
	}

	records := readAttemptRecords(t, dir)
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want the first failed attempt", len(records))
	}
	if records[0].RequestID != "first-failure-7735" {
		t.Fatalf("request id = %q; want the failed call's join key", records[0].RequestID)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("trace directory was not created: %v", err)
	}
	if info.Mode().Perm() != 0o700 {
		t.Fatalf("trace directory mode = %o; want 700", info.Mode().Perm())
	}
	if diagnostics.Len() != 0 {
		t.Fatalf("a writable trace directory produced a diagnostic: %s", diagnostics.String())
	}
}

// TestRepeatedFailuresBeforeAnySuccessRemainObservable covers the second
// acceptance case: the loss was not limited to the FIRST record. Two failures
// with no successful call in between must both be present, or the artifact
// still hides the failure pattern it exists to explain.
func TestRepeatedFailuresBeforeAnySuccessRemainObservable(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fresh-trace-root", "nested")
	var diagnostics bytes.Buffer
	recorder := &PayloadRecorder{Dir: dir, Diagnostics: &diagnostics}
	router := failingStreamRouter(t, recorder)

	want := []string{"repeated-failure-1", "repeated-failure-2"}
	for _, requestID := range want {
		ctx := WithRequestID(context.Background(), requestID)
		if _, err := router.ExecuteStream(ctx, "implementer", streamBody(), nil, &syncBuffer{}, nil); err == nil {
			t.Fatalf("%s: an unavailable provider must fail the request", requestID)
		}
	}

	records := readAttemptRecords(t, dir)
	if len(records) != len(want) {
		t.Fatalf("attempt records = %d; want %d (one per failed request)", len(records), len(want))
	}
	for index, requestID := range want {
		if records[index].RequestID != requestID {
			t.Fatalf("attempt %d request id = %q; want %q", index+1, records[index].RequestID, requestID)
		}
	}
	if diagnostics.Len() != 0 {
		t.Fatalf("a writable trace directory produced a diagnostic: %s", diagnostics.String())
	}
}

// TestUnwritableTraceLocationReportsDroppedRecords covers the fourth
// acceptance case and its best-effort contract. The diagnostic record cannot be
// written; the REQUEST must still fail with the provider error, not with a
// diagnostic error, and the loss must be visible with a running count instead
// of leaving an artifact that reads as "no events happened".
func TestUnwritableTraceLocationReportsDroppedRecords(t *testing.T) {
	dir := unwritableTraceDirectory(t)
	var diagnostics bytes.Buffer
	recorder := &PayloadRecorder{Dir: dir, Diagnostics: &diagnostics}
	router := failingStreamRouter(t, recorder)

	first := WithRequestID(context.Background(), "unwritable-7735-1")
	_, err := router.ExecuteStream(first, "implementer", streamBody(), nil, &syncBuffer{}, nil)
	if err == nil {
		t.Fatal("an unavailable provider must fail the request")
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("routing error was replaced by a diagnostic failure: %v", err)
	}

	second := WithRequestID(context.Background(), "unwritable-7735-2")
	if _, err := router.ExecuteStream(second, "implementer", streamBody(), nil, &syncBuffer{}, nil); err == nil {
		t.Fatal("an unavailable provider must fail the request")
	}

	got := diagnostics.String()
	for _, want := range []string{
		"modelrouter: trace record dropped",
		"file=attempts.jsonl",
		"create trace directory",
		"dropped=1",
		"dropped=2",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("diagnostic does not contain %q:\n%s", want, got)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "attempts.jsonl")); err == nil {
		t.Fatal("an artifact was written at a location that must be unwritable")
	}
}

// TestDroppedTraceRecordReportsToStderrByDefault pins the DEFAULT diagnostic
// destination. The gateway constructs its recorder without a Diagnostics writer,
// so the explicit diagnostic has to reach stderr; a test-only writer is not the
// product's visibility guarantee.
func TestDroppedTraceRecordReportsToStderrByDefault(t *testing.T) {
	dir := unwritableTraceDirectory(t)

	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	defer reader.Close()
	originalStderr := os.Stderr
	os.Stderr = writer
	defer func() { os.Stderr = originalStderr }()

	recorder := &PayloadRecorder{Dir: dir}
	recorder.AppendAttemptRecord(AttemptRecord{RequestID: "stderr-7735"})

	os.Stderr = originalStderr
	if err := writer.Close(); err != nil {
		t.Fatalf("close pipe writer: %v", err)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read stderr: %v", err)
	}
	for _, want := range []string{"modelrouter: trace record dropped", "file=attempts.jsonl", "dropped=1"} {
		if !strings.Contains(string(data), want) {
			t.Fatalf("stderr diagnostic does not contain %q:\n%s", want, data)
		}
	}
}
