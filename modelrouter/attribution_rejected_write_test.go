// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRejectedRunReferenceWriteStampsNoRequestAttribution is carry-forward item
// 1 request attribution was stamped even when persistence
// rejected the run reference. The result was a request id — in a file whose only
// purpose is to be joined — pointing at a run row that does not exist. That
// reads as attributable while being unattributable, which is worse than
// recording nothing.
//
// The persist failure is REAL and SELECTIVE rather than simulated: a directory
// sits where attribution.jsonl must go, so opening it for append fails with
// EISDIR, while request-ids.jsonl in the same trace directory stays perfectly
// writable. Only the run-reference write can fail, so a stamped request id here
// is the defect and nothing else.
func TestRejectedRunReferenceWriteStampsNoRequestAttribution(t *testing.T) {
	server, _, _ := newTestServer(t)
	traceDir := t.TempDir()
	procRoot := t.TempDir()
	writeSyntheticProc(t, procRoot, 4242, 8100, "boot-reject")

	if err := os.MkdirAll(filepath.Join(traceDir, AttributionFileName), 0o700); err != nil {
		t.Fatalf("prepare the rejected-write fixture: %v", err)
	}
	var logged []string
	server.SetTrace(&PayloadRecorder{Dir: traceDir})
	setAttribution(server, &AttributionRecorder{Dir: traceDir, ProcRoot: procRoot, PID: 4242},
		Attribution{}, func(format string, args ...any) {
			logged = append(logged, strings.TrimSpace(fmt.Sprintf(format, args...)))
		})

	body := `{"model":"orchestrator/deepseek-flash-max","stream":false,"messages":[{"role":"user","content":"hi"}]}`
	send := func() *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer "+testGatewayToken)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set(testHeaderIssue, "7750")
		request.Header.Set(testHeaderEntryPoint, EntryPointRunPRReview)
		request.Header.Set(testHeaderRun, "run-rejected")
		recorder := httptest.NewRecorder()
		server.Handler().ServeHTTP(recorder, request)
		return recorder
	}

	recorder := send()
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d; a rejected attribution write must never fail the model call", recorder.Code)
	}
	requestID := recorder.Header().Get("X-Modelrouter-Request-Id")
	if requestID == "" {
		t.Fatal("the call issued no request id; the fixture proves nothing")
	}
	// THE FINDING: a rejected run reference must leave NO attribution behind.
	if data, err := os.ReadFile(filepath.Join(traceDir, RequestIDFileName)); err == nil {
		t.Fatalf("request id stamped despite the run reference being rejected: %s", data)
	} else if !os.IsNotExist(err) {
		t.Fatalf("read %s: %v", RequestIDFileName, err)
	}
	// The rejection really happened, was reported rather than swallowed, and
	// named the id it declined to stamp.
	if len(logged) == 0 {
		t.Fatal("a rejected run-reference write was silent")
	}
	if !strings.Contains(logged[0], "NOT written") || !strings.Contains(logged[0], "NOT stamped") ||
		!strings.Contains(logged[0], requestID) {
		t.Fatalf("rejection log = %q; want the failure, the declined id and why", logged[0])
	}

	// CONTROL: once the run reference CAN be written, the same server stamps
	// both. The SECOND call is a dedupe hit — RecordAttribution writes nothing
	// new because the run is already persisted — and must still stamp its own
	// request id, so the guard cannot be tightened into "only the first write
	// stamps".
	if err := os.Remove(filepath.Join(traceDir, AttributionFileName)); err != nil {
		t.Fatalf("clear the rejected-write fixture: %v", err)
	}
	for call := 1; call <= 2; call++ {
		if code := send().Code; code != http.StatusOK {
			t.Fatalf("control call %d status = %d", call, code)
		}
	}
	data, err := os.ReadFile(filepath.Join(traceDir, RequestIDFileName))
	if err != nil {
		t.Fatalf("the control calls stamped no request id: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("request id lines = %d; want 2 (one per call of the same run): %s", len(lines), data)
	}
	for _, line := range lines {
		if !strings.Contains(line, "run-rejected") {
			t.Fatalf("control request id line lost its run: %s", line)
		}
	}
}
