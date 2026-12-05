// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The four slot names are the test's own: the gateway holds no header name, so
// a test proves the mapping works rather than that a constant still says what
// it said yesterday. These are the names a launcher declares.
const (
	testHeaderIssue      = "X-Run-Issue"
	testHeaderEntryPoint = "X-Run-Entry-Point"
	testHeaderWorkPath   = "X-Run-Work-Path"
	testHeaderRun        = "X-Run-Id"
)

var testAttributionHeaders = AttributionHeaders{
	Issue:      testHeaderIssue,
	EntryPoint: testHeaderEntryPoint,
	WorkPath:   testHeaderWorkPath,
	Run:        testHeaderRun,
}

// setAttribution installs the launcher-scoped attribution and the header
// mapping together, which is how a real launch does it.
func setAttribution(server *Server, recorder *AttributionRecorder, base Attribution, logf func(string, ...any)) {
	server.SetAttribution(recorder, base, logf)
	server.SetAttributionHeaders(testAttributionHeaders)
}

// writeSyntheticProc builds a /proc-shaped tree with one process whose start
// ticks are known, plus a boot id. It is the identity seam: no test reads the
// real process table.
func writeSyntheticProc(t *testing.T, root string, pid int, startTicks uint64, bootID string) {
	t.Helper()
	processDir := filepath.Join(root, itoa(pid))
	if err := os.MkdirAll(processDir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", processDir, err)
	}
	// Field 22 (starttime) is the 20th field AFTER the parenthesised comm.
	stat := "4242 (modelrouter) S 1 1 1 0 -1 4194560 100 0 0 0 0 0 0 0 20 0 1 0 " + utoa(startTicks) + " 0 0\n"
	if err := os.WriteFile(filepath.Join(processDir, "stat"), []byte(stat), 0o644); err != nil {
		t.Fatalf("write stat: %v", err)
	}
	bootDir := filepath.Join(root, "sys", "kernel", "random")
	if err := os.MkdirAll(bootDir, 0o755); err != nil {
		t.Fatalf("mkdir boot dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(bootDir, "boot_id"), []byte(bootID+"\n"), 0o644); err != nil {
		t.Fatalf("write boot id: %v", err)
	}
}

func itoa(value int) string {
	if value == 0 {
		return "0"
	}
	digits := ""
	for value > 0 {
		digits = string(rune('0'+value%10)) + digits
		value /= 10
	}
	return digits
}

func utoa(value uint64) string {
	if value == 0 {
		return "0"
	}
	digits := ""
	for value > 0 {
		digits = string(rune('0'+value%10)) + digits
		value /= 10
	}
	return digits
}

// TestZeroAttributionRecordsNothing is requirement 3 an entry
// point that does not know its issue records NOTHING — no file, no placeholder,
// no default issue.
func TestZeroAttributionRecordsNothing(t *testing.T) {
	dir := t.TempDir()
	recorder := &AttributionRecorder{Dir: dir, PID: 4242, ProcRoot: t.TempDir()}
	record, written, err := recorder.RecordAttribution(Attribution{}, "reviewer", AttributionSourceLauncher, "req-1")
	if err != nil {
		t.Fatalf("zero attribution returned an error: %v", err)
	}
	if written || record != (RunAttribution{}) {
		t.Fatalf("zero attribution wrote something: written=%v record=%+v", written, record)
	}
	if err := recorder.RecordRequestID(Attribution{}, "req-1", "reviewer"); err != nil {
		t.Fatalf("zero attribution request id returned an error: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read trace dir: %v", err)
	}
	if len(entries) != 0 {
		names := []string{}
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("an unattributed run created %v; it must create nothing", names)
	}
}

// TestAttributionRecordCarriesIssueEntryPointAndProducingIdentity pins the
// record's shape: the issue, the entry point, the run id, and the identity
// triple captured at write time.
func TestAttributionRecordCarriesIssueEntryPointAndProducingIdentity(t *testing.T) {
	// A NESTED directory, so the recorder creates it and its permissions are
	// the recorder's own rather than whatever t.TempDir() happened to apply.
	traceDir := filepath.Join(t.TempDir(), "trace")
	procRoot := t.TempDir()
	writeSyntheticProc(t, procRoot, 4242, 987654321, "boot-abc")
	recorder := &AttributionRecorder{Dir: traceDir, ProcRoot: procRoot, PID: 4242}

	record, written, err := recorder.RecordAttribution(
		Attribution{IssueNumber: 7694, WorkPath: "fleet-a/train-7/car-3", EntryPoint: " Run_PR_Review ", RunID: "run-7"},
		"reviewer", AttributionSourceRequest, "req-first")
	if err != nil {
		t.Fatalf("RecordAttribution: %v", err)
	}
	if !written {
		t.Fatal("the first attribution of a run was not written")
	}
	if record.IssueNumber != 7694 || record.EntryPoint != EntryPointRunPRReview || record.RunID != "run-7" {
		t.Fatalf("record lost its attribution: %+v", record)
	}
	if record.WorkPath != "fleet-a/train-7/car-3" || record.Agent != "reviewer" || record.Source != AttributionSourceRequest {
		t.Fatalf("record lost its context: %+v", record)
	}
	if record.Producer.PID != 4242 || record.Producer.StartTicks != 987654321 || record.Producer.BootID != "boot-abc" {
		t.Fatalf("record lost the producing identity: %+v", record.Producer)
	}
	if record.Version != attributionVersion || record.RecordedAt == "" || record.FirstRequestID != "req-first" {
		t.Fatalf("record incomplete: %+v", record)
	}
	if record.TraceDir != traceDir {
		t.Fatalf("trace_dir = %q; want %q", record.TraceDir, traceDir)
	}

	// The file is 0600 in a 0700 directory: the record names an issue and a
	// process identity, and neither is world-readable on a shared host.
	path := filepath.Join(traceDir, AttributionFileName)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %o; want 600", info.Mode().Perm())
	}
	dirInfo, err := os.Stat(traceDir)
	if err != nil || dirInfo.Mode().Perm() != 0o700 {
		t.Fatalf("trace directory mode = %v", dirInfo.Mode().Perm())
	}

	// One line, readable back through the public reader.
	records, skipped, err := ReadRunAttributions(traceDir)
	if err != nil || skipped != 0 {
		t.Fatalf("ReadRunAttributions: err=%v skipped=%d", err, skipped)
	}
	if len(records) != 1 || records[0] != record {
		t.Fatalf("read back = %+v; want %+v", records, record)
	}
}

// TestAttributionIsWrittenOncePerRunAndNotPerCall: a run makes many calls, and
// the record must be one reference per RUN. A different run id is a different
// run and gets its own line, which is what makes two runs of the same agent
// distinguishable.
func TestAttributionIsWrittenOncePerRunAndNotPerCall(t *testing.T) {
	traceDir := t.TempDir()
	procRoot := t.TempDir()
	writeSyntheticProc(t, procRoot, 4242, 1000, "boot-a")
	recorder := &AttributionRecorder{Dir: traceDir, ProcRoot: procRoot, PID: 4242}

	first := Attribution{IssueNumber: 7694, EntryPoint: EntryPointRunCrossCheck, RunID: "run-1"}
	if _, written, err := recorder.RecordAttribution(first, "change-reviewer", AttributionSourceRequest, "req-1"); err != nil || !written {
		t.Fatalf("first call: written=%v err=%v", written, err)
	}
	for _, requestID := range []string{"req-2", "req-3"} {
		if _, written, err := recorder.RecordAttribution(first, "change-reviewer", AttributionSourceRequest, requestID); err != nil {
			t.Fatalf("%s: %v", requestID, err)
		} else if written {
			t.Fatalf("%s wrote a second line for the same run", requestID)
		}
		if err := recorder.RecordRequestID(first, requestID, "change-reviewer"); err != nil {
			t.Fatalf("%s request id: %v", requestID, err)
		}
	}
	second := Attribution{IssueNumber: 7700, EntryPoint: EntryPointRunPRReview, RunID: "run-2"}
	if _, written, err := recorder.RecordAttribution(second, "reviewer", AttributionSourceRequest, "req-4"); err != nil || !written {
		t.Fatalf("second run: written=%v err=%v", written, err)
	}

	records, _, err := ReadRunAttributions(traceDir)
	if err != nil {
		t.Fatalf("ReadRunAttributions: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("got %d attribution records; want one per run (2)", len(records))
	}
	if records[0].IssueNumber != 7694 || records[1].IssueNumber != 7700 {
		t.Fatalf("records = %+v", records)
	}
	// Two runs of the SAME producing process are told apart by run id and by
	// their own first request id — never by the agent name, which repeats.
	if records[0].RunID == records[1].RunID || records[0].FirstRequestID == records[1].FirstRequestID {
		t.Fatalf("two runs are not distinguishable: %+v", records)
	}

	requests, skipped, err := ReadIssuedRequestIDs(traceDir)
	if err != nil || skipped != 0 {
		t.Fatalf("ReadIssuedRequestIDs: err=%v skipped=%d", err, skipped)
	}
	if len(requests) != 2 {
		t.Fatalf("got %d request id records; want 2 (req-2, req-3)", len(requests))
	}
	if requests[0].RequestID != "req-2" || requests[1].RequestID != "req-3" {
		t.Fatalf("request ids = %+v", requests)
	}
	for _, request := range requests {
		if request.IssueNumber != 7694 || request.RunID != "run-1" {
			t.Fatalf("request id lost its attribution: %+v", request)
		}
		if request.IssuedAt == "" {
			t.Fatalf("request id carries no issuance time: %+v", request)
		}
	}
}

// TestAnIssueWithoutAnEntryPointIsRefused: the pair is what makes a row useful,
// and the gateway refuses at startup rather than writing a half-attributed
// trace that cannot answer "which entry point failed".
func TestAnIssueWithoutAnEntryPointIsRefused(t *testing.T) {
	traceDir := t.TempDir()
	recorder := &AttributionRecorder{Dir: traceDir, PID: 4242, ProcRoot: t.TempDir()}
	if _, _, err := recorder.RecordAttribution(Attribution{IssueNumber: 7694}, "agent", AttributionSourceLauncher, "req"); err == nil {
		t.Fatal("an issue with no entry point was recorded")
	}
	if _, err := os.Stat(filepath.Join(traceDir, AttributionFileName)); !os.IsNotExist(err) {
		t.Fatalf("a refused attribution still wrote a file (stat err = %v)", err)
	}
	if err := attributionIssueWithNoEntryPoint().Validate(); err == nil {
		t.Fatal("Attribution.Validate accepted an issue with no entry point")
	}
}

func attributionIssueWithNoEntryPoint() Attribution {
	return Attribution{IssueNumber: 7694}
}

// TestAttributionRefusesAnImpossibleIssue: a negative number is a caller bug,
// not "unknown" — unknown is 0, and 0 records nothing.
func TestAttributionRefusesAnImpossibleIssue(t *testing.T) {
	if err := (Attribution{IssueNumber: -5, EntryPoint: EntryPointRunPRReview}).Validate(); err == nil {
		t.Fatal("a negative issue number was accepted")
	}
	if err := (Attribution{}).Validate(); err != nil {
		t.Fatalf("the zero (unattributed) attribution must validate: %v", err)
	}
}

// TestProducerIdentityFailsRatherThanClaimingZero: an identity that cannot be
// read must be an error. A record claiming pid 0 would be an identity that can
// never be verified against /proc, which is exactly the false positive
// this replaces.
func TestProducerIdentityFailsRatherThanClaimingZero(t *testing.T) {
	if _, err := ReadProducerIdentity(t.TempDir(), 4242); err == nil {
		t.Fatal("a missing /proc tree produced an identity")
	}
	if _, err := ReadProducerIdentity(t.TempDir(), 0); err == nil {
		t.Fatal("pid 0 produced an identity")
	}
}

// TestReadToleratesAPartlyWrittenTrailingLine: a gateway is still appending
// while this reader runs, so a truncated last line is expected and must be
// SKIPPED AND COUNTED rather than failing the read or being silently dropped.
func TestReadToleratesAPartlyWrittenTrailingLine(t *testing.T) {
	traceDir := t.TempDir()
	procRoot := t.TempDir()
	writeSyntheticProc(t, procRoot, 4242, 55, "boot-b")
	recorder := &AttributionRecorder{Dir: traceDir, ProcRoot: procRoot, PID: 4242}
	if _, _, err := recorder.RecordAttribution(
		Attribution{IssueNumber: 7694, EntryPoint: EntryPointDocsReadiness}, "agent", AttributionSourceLauncher, "req"); err != nil {
		t.Fatalf("record: %v", err)
	}
	file, err := os.OpenFile(filepath.Join(traceDir, AttributionFileName), os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := file.WriteString(`{"version":1,"issue_number":77`); err != nil {
		t.Fatalf("append partial line: %v", err)
	}
	file.Close()

	records, skipped, err := ReadRunAttributions(traceDir)
	if err != nil {
		t.Fatalf("a partially written trailing line failed the read: %v", err)
	}
	if len(records) != 1 || skipped != 1 {
		t.Fatalf("records=%d skipped=%d; want the complete line kept and the partial one counted", len(records), skipped)
	}
}

// TestReadOfAMissingTraceDirectoryIsEmptyNotAnError: a host that has not
// attributed anything is a fact, not a fault.
func TestReadOfAMissingTraceDirectoryIsEmptyNotAnError(t *testing.T) {
	records, skipped, err := ReadRunAttributions(filepath.Join(t.TempDir(), "absent"))
	if err != nil || len(records) != 0 || skipped != 0 {
		t.Fatalf("records=%v skipped=%d err=%v", records, skipped, err)
	}
}

// TestAttributionFromHeaders pins the per-request contract a call site uses.
func TestAttributionFromHeaders(t *testing.T) {
	header := http.Header{}
	attribution, present := AttributionFromHeaders(header, testAttributionHeaders)
	if present || attribution != (Attribution{}) {
		t.Fatalf("no headers must be absent and zero, got present=%v %+v", present, attribution)
	}

	header.Set(testHeaderIssue, "7694")
	header.Set(testHeaderWorkPath, "fleet-a/train-7/car-3")
	header.Set(testHeaderEntryPoint, "run_pr_review")
	header.Set(testHeaderRun, "run-9")
	attribution, present = AttributionFromHeaders(header, testAttributionHeaders)
	if !present || attribution.IssueNumber != 7694 || attribution.EntryPoint != EntryPointRunPRReview ||
		attribution.WorkPath != "fleet-a/train-7/car-3" || attribution.RunID != "run-9" {
		t.Fatalf("headers not decoded: present=%v %+v", present, attribution)
	}

	// Context without an issue cannot attribute anything: present, but unknown.
	issueLess := http.Header{}
	issueLess.Set(testHeaderEntryPoint, "run_cross_check")
	attribution, present = AttributionFromHeaders(issueLess, testAttributionHeaders)
	if !present || attribution.Known() {
		t.Fatalf("issue-less headers = present=%v %+v; want present but unattributed", present, attribution)
	}

	// A non-numeric issue is not silently coerced to a number.
	broken := http.Header{}
	broken.Set(testHeaderIssue, "seven")
	if attribution, present = AttributionFromHeaders(broken, testAttributionHeaders); !present || attribution.Known() {
		t.Fatalf("non-numeric issue = present=%v %+v", present, attribution)
	}
}

// TestRequestAttributionWithoutRunIDIsOneCallPerRun is the review finding that a
// standing gateway's runs collapse when run_id is omitted: the dedupe key is
// (issue, work path, entry point, run id), so with an empty run id two DISTINCT runs
// of the same issue and entry point share one key and the second run's first call
// is swallowed as "already recorded". A request-scoped attribution that omits
// X-Modelrouter-Run therefore takes the call's own request id as its run identity:
// the call IS the run. Non-vacuous — without the derivation the second call
// reports written=false and only ONE record exists.
func TestRequestAttributionWithoutRunIDIsOneCallPerRun(t *testing.T) {
	traceDir := t.TempDir()
	procRoot := t.TempDir()
	writeSyntheticProc(t, procRoot, 4242, 9100, "boot-f")
	recorder := &AttributionRecorder{Dir: traceDir, ProcRoot: procRoot, PID: 4242}

	base := Attribution{IssueNumber: 7694, EntryPoint: EntryPointRunPRReview}
	runIDs := []string{}
	for _, requestID := range []string{"req-a", "req-b"} {
		attribution := base.WithRequestRunIdentity(AttributionSourceRequest, requestID)
		if attribution.RunID != requestID {
			t.Fatalf("derived run id = %q; want the request id %q", attribution.RunID, requestID)
		}
		record, written, err := recorder.RecordAttribution(attribution, "reviewer",
			AttributionSourceRequest, requestID)
		if err != nil {
			t.Fatalf("%s: %v", requestID, err)
		}
		if !written {
			t.Fatalf("%s: the second distinct run was swallowed as already recorded", requestID)
		}
		if record.RunID != requestID {
			t.Fatalf("%s: record run id = %q; want %q", requestID, record.RunID, requestID)
		}
		runIDs = append(runIDs, record.RunID)
		if err := recorder.RecordRequestID(attribution, requestID, "reviewer"); err != nil {
			t.Fatalf("%s request id: %v", requestID, err)
		}
	}
	if runIDs[0] == runIDs[1] {
		t.Fatalf("two distinct runs share run id %q", runIDs[0])
	}
	records, skipped, err := ReadRunAttributions(traceDir)
	if err != nil || skipped != 0 {
		t.Fatalf("ReadRunAttributions: err=%v skipped=%d", err, skipped)
	}
	if len(records) != 2 {
		t.Fatalf("got %d run records; want 2 — two distinct runs of one standing gateway", len(records))
	}
	for index, record := range records {
		if record.RunID != runIDs[index] || record.FirstRequestID != runIDs[index] {
			t.Fatalf("record %d = %+v; want run/first-request id %q", index, record, runIDs[index])
		}
	}
}

// TestWithRequestRunIdentityLeavesDeclaredIdentitiesAlone: the derivation is a
// FALLBACK for a call that named no run, never a rewrite. A launcher-scoped
// attribution is one process's run, and a request that DID send
// X-Modelrouter-Run owns its grouping — guessing over either would be worse than
// the empty-run collapse it prevents.
func TestWithRequestRunIdentityLeavesDeclaredIdentitiesAlone(t *testing.T) {
	launch := Attribution{IssueNumber: 7694, EntryPoint: EntryPointRunPRReview}
	if got := launch.WithRequestRunIdentity(AttributionSourceLauncher, "req-launch"); got.RunID != "" {
		t.Fatalf("launcher-scoped attribution gained run id %q; the process is the run", got.RunID)
	}
	declared := Attribution{IssueNumber: 7694, EntryPoint: EntryPointRunPRReview, RunID: "run-declared"}
	if got := declared.WithRequestRunIdentity(AttributionSourceRequest, "req-x"); got.RunID != "run-declared" {
		t.Fatalf("declared run id was rewritten to %q", got.RunID)
	}
}

// TestGatewayRecordsTheRunBeforeDispatchingTheCall is the death requirement: the
// attribution line and the request id must be ON DISK before the call is
// dispatched, so a call that never returns — the 502 case measured
// — still has its trace reference and join key behind.
func TestGatewayRecordsTheRunBeforeDispatchingTheCall(t *testing.T) {
	server, upstream, fixture := newTestServer(t)
	_ = fixture
	traceDir := t.TempDir()
	procRoot := t.TempDir()
	writeSyntheticProc(t, procRoot, 4242, 7000, "boot-c")
	server.SetTrace(&PayloadRecorder{Dir: traceDir})
	setAttribution(server, &AttributionRecorder{Dir: traceDir, ProcRoot: procRoot, PID: 4242},
		Attribution{IssueNumber: 7694, EntryPoint: EntryPointRunPRReview, RunID: "run-launcher"},
		func(format string, args ...any) { t.Logf(format, args...) })
	_ = upstream

	body := `{"model":"orchestrator/deepseek-flash-max","stream":false,"messages":[{"role":"user","content":"hi"}]}`
	recorder := doRequest(server.Handler(), http.MethodPost, "/v1/chat/completions", testGatewayToken, body)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d; body=%s", recorder.Code, recorder.Body.String())
	}
	requestID := recorder.Header().Get("X-Modelrouter-Request-Id")
	if requestID == "" {
		t.Fatal("the response does not carry the request id of the call it answered")
	}

	records, _, err := ReadRunAttributions(traceDir)
	if err != nil || len(records) != 1 {
		t.Fatalf("records=%+v err=%v; want the launch-scoped attribution written", records, err)
	}
	if records[0].IssueNumber != 7694 || records[0].Source != AttributionSourceRequest &&
		records[0].Source != AttributionSourceLauncher {
		t.Fatalf("record = %+v", records[0])
	}
	if records[0].FirstRequestID != requestID {
		t.Fatalf("first_request_id = %q; want the id this call was answered with (%q)",
			records[0].FirstRequestID, requestID)
	}
	requests, _, err := ReadIssuedRequestIDs(traceDir)
	if err != nil || len(requests) != 1 || requests[0].RequestID != requestID {
		t.Fatalf("issued request ids = %+v err=%v; want the answered call's id", requests, err)
	}

	// The call record carries the same attribution, so a reader needs no
	// second lookup.
	callData, err := os.ReadFile(filepath.Join(traceDir, "calls.jsonl"))
	if err != nil {
		t.Fatalf("calls.jsonl: %v", err)
	}
	var call CallRecord
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(callData))), &call); err != nil {
		t.Fatalf("call record: %v", err)
	}
	if call.IssueNumber != 7694 || call.RunID != "run-launcher" {
		t.Fatalf("call record lost its attribution: %+v", call)
	}
	if call.RequestID != requestID {
		t.Fatalf("call record req_id = %q; want %q", call.RequestID, requestID)
	}
}

// TestPerRequestAttributionOverridesTheLaunchScope: a standing gateway serves
// MANY runs, so a request that declares its own issue must not be filed under
// the process's launch-scoped issue.
func TestPerRequestAttributionOverridesTheLaunchScope(t *testing.T) {
	server, _, _ := newTestServer(t)
	traceDir := t.TempDir()
	procRoot := t.TempDir()
	writeSyntheticProc(t, procRoot, 4242, 8000, "boot-d")
	server.SetTrace(&PayloadRecorder{Dir: traceDir})
	setAttribution(server, &AttributionRecorder{Dir: traceDir, ProcRoot: procRoot, PID: 4242},
		Attribution{IssueNumber: 7000, EntryPoint: EntryPointRunPRReview, RunID: "launch-scope"},
		func(format string, args ...any) { t.Logf(format, args...) })

	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"orchestrator/deepseek-flash-max","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	request.Header.Set("Authorization", "Bearer "+testGatewayToken)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(testHeaderIssue, "7694")
	request.Header.Set(testHeaderEntryPoint, EntryPointRunCrossCheck)
	request.Header.Set(testHeaderRun, "run-7694")
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d", recorder.Code)
	}

	records, _, err := ReadRunAttributions(traceDir)
	if err != nil {
		t.Fatalf("ReadRunAttributions: %v", err)
	}
	if len(records) != 1 || records[0].IssueNumber != 7694 || records[0].EntryPoint != EntryPointRunCrossCheck ||
		records[0].RunID != "run-7694" || records[0].Source != AttributionSourceRequest {
		t.Fatalf("per-request attribution did not win: %+v", records)
	}
}

// TestStandingGatewayKeepsDistinctRunsApartWhenRunHeaderIsOmitted is the review
// finding end to end: one standing gateway (zero launch scope) serves two calls
// that declare the same issue and entry point but NO run id. Each call is its own
// run — its request id becomes the run id — so both leave their own record. The
// CONTROL proves grouping still works when the caller DOES name its run: two calls
// carrying the same X-Modelrouter-Run produce ONE record.
func TestStandingGatewayKeepsDistinctRunsApartWhenRunHeaderIsOmitted(t *testing.T) {
	server, _, _ := newTestServer(t)
	traceDir := t.TempDir()
	procRoot := t.TempDir()
	writeSyntheticProc(t, procRoot, 4242, 9200, "boot-g")
	server.SetTrace(&PayloadRecorder{Dir: traceDir})
	setAttribution(server, &AttributionRecorder{Dir: traceDir, ProcRoot: procRoot, PID: 4242},
		Attribution{}, func(format string, args ...any) { t.Logf(format, args...) })

	body := `{"model":"orchestrator/deepseek-flash-max","stream":false,"messages":[{"role":"user","content":"hi"}]}`
	send := func(runHeader string) string {
		request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer "+testGatewayToken)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set(testHeaderIssue, "7694")
		request.Header.Set(testHeaderEntryPoint, EntryPointRunPRReview)
		if runHeader != "" {
			request.Header.Set(testHeaderRun, runHeader)
		}
		recorder := httptest.NewRecorder()
		server.Handler().ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d; body=%s", recorder.Code, recorder.Body.String())
		}
		return recorder.Header().Get("X-Modelrouter-Request-Id")
	}

	firstRequest := send("")
	secondRequest := send("")
	if firstRequest == "" || secondRequest == "" || firstRequest == secondRequest {
		t.Fatalf("request ids = %q, %q; want two distinct minted ids", firstRequest, secondRequest)
	}
	records, _, err := ReadRunAttributions(traceDir)
	if err != nil {
		t.Fatalf("ReadRunAttributions: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("got %d run records; want 2 — the standing gateway's distinct runs merged into one", len(records))
	}
	for index, requestID := range []string{firstRequest, secondRequest} {
		if records[index].RunID != requestID || records[index].FirstRequestID != requestID {
			t.Fatalf("record %d = %+v; want run id and first request id %q", index, records[index], requestID)
		}
		if records[index].Source != AttributionSourceRequest {
			t.Fatalf("record %d source = %q; want %q", index, records[index].Source, AttributionSourceRequest)
		}
	}

	// CONTROL: an explicitly named run still dedupes to one record.
	send("run-standing")
	send("run-standing")
	records, _, err = ReadRunAttributions(traceDir)
	if err != nil {
		t.Fatalf("ReadRunAttributions after control: %v", err)
	}
	if len(records) != 3 {
		t.Fatalf("got %d run records after two calls of one declared run; want 3", len(records))
	}
	if records[2].RunID != "run-standing" {
		t.Fatalf("declared run record run id = %q; want run-standing", records[2].RunID)
	}
}

// TestLauncherPreWriteIsRefinedByTheFirstRequestsJoinKey is the review finding
// that the launcher's pre-write made the first call's metadata unrecordable: the
// launcher writes the run reference before any request exists (which is what
// makes a run that dies at startup attributable) and the recorder then treated
// that run as FINAL, so first_request_id could never land for exactly the runs a
// launcher knows the most about. The pre-write stays, and the first attributed
// call REFINES it with its join key.
func TestLauncherPreWriteIsRefinedByTheFirstRequestsJoinKey(t *testing.T) {
	traceDir := t.TempDir()
	procRoot := t.TempDir()
	writeSyntheticProc(t, procRoot, 4242, 9000, "boot-e")
	recorder := &AttributionRecorder{Dir: traceDir, ProcRoot: procRoot, PID: 4242}
	launch := Attribution{IssueNumber: 7694, EntryPoint: EntryPointRunPRReview, RunID: "run-launch"}

	// The launcher's pre-write: no request exists yet, so no join key.
	preWritten, written, err := recorder.RecordAttribution(launch, "", AttributionSourceLauncher, "")
	if err != nil || !written {
		t.Fatalf("pre-write: written=%v err=%v", written, err)
	}
	if preWritten.FirstRequestID != "" {
		t.Fatalf("the pre-write invented a join key: %+v", preWritten)
	}

	// A call for a different run is untouched by the pre-write and writes its own
	// line.
	other := Attribution{IssueNumber: 7694, EntryPoint: EntryPointRunCrossCheck, RunID: "run-other"}
	if _, written, err := recorder.RecordAttribution(other, "change-reviewer", AttributionSourceRequest, "req-other"); err != nil || !written {
		t.Fatalf("other run: written=%v err=%v", written, err)
	}

	// The FIRST attributed call of the pre-written run supplies the join key.
	refined, written, err := recorder.RecordAttribution(launch, "reviewer", AttributionSourceLauncher, "req-first")
	if err != nil {
		t.Fatalf("refinement: %v", err)
	}
	if !written {
		t.Fatal("the first call did not refine the launcher's pre-written run; its join key can never be recorded")
	}
	if refined.FirstRequestID != "req-first" || refined.RunID != "run-launch" {
		t.Fatalf("refinement = %+v; want run-launch with req-first", refined)
	}
	// It is the SAME run reference: a refinement may not drop the producing
	// identity or the attribution the pre-write carried.
	if refined.Producer != preWritten.Producer || refined.IssueNumber != preWritten.IssueNumber ||
		refined.EntryPoint != preWritten.EntryPoint || refined.Source != preWritten.Source {
		t.Fatalf("refinement changed the run's identity: pre=%+v refined=%+v", preWritten, refined)
	}

	// EXACTLY ONE refinement: once the run carries a join key it is final, so a
	// long-lived run cannot grow a line per call.
	if _, written, err := recorder.RecordAttribution(launch, "reviewer", AttributionSourceLauncher, "req-second"); err != nil || written {
		t.Fatalf("a complete run was rewritten again: written=%v err=%v", written, err)
	}

	// The file is append-only: the pre-write, the other run, and one refinement.
	raw, err := os.ReadFile(filepath.Join(traceDir, AttributionFileName))
	if err != nil {
		t.Fatalf("read %s: %v", AttributionFileName, err)
	}
	if lines := strings.Count(strings.TrimSpace(string(raw)), "\n") + 1; lines != 3 {
		t.Fatalf("%s holds %d lines; want the pre-write, the other run and ONE refinement: %s", AttributionFileName, lines, raw)
	}

	// The reader collapses the refinement onto its pre-write, so a reader counts
	// two RUNS — never a phantom third run — and the pre-written one now carries
	// the join key of its first call.
	records, skipped, err := ReadRunAttributions(traceDir)
	if err != nil || skipped != 0 {
		t.Fatalf("ReadRunAttributions: err=%v skipped=%d", err, skipped)
	}
	if len(records) != 2 {
		t.Fatalf("got %d run records; want 2 (the refinement must not read as a third)", len(records))
	}
	byRun := map[string]RunAttribution{}
	for _, record := range records {
		byRun[record.RunID] = record
	}
	if byRun["run-launch"].FirstRequestID != "req-first" {
		t.Fatalf("run-launch first_request_id = %q; want req-first", byRun["run-launch"].FirstRequestID)
	}
	if byRun["run-other"].FirstRequestID != "req-other" {
		t.Fatalf("run-other first_request_id = %q; want req-other", byRun["run-other"].FirstRequestID)
	}
}

// TestAPreWrittenRunStillRecordsItsFirstRequestJoinKey drives the same
// requirement through the gateway: the launcher pre-writes, the listener serves,
// and the first call's id — the one the caller is handed in
// X-Modelrouter-Request-Id — must end up as that run's join key.
func TestAPreWrittenRunStillRecordsItsFirstRequestJoinKey(t *testing.T) {
	server, _, _ := newTestServer(t)
	traceDir := t.TempDir()
	procRoot := t.TempDir()
	writeSyntheticProc(t, procRoot, 4242, 9100, "boot-f")
	recorder := &AttributionRecorder{Dir: traceDir, ProcRoot: procRoot, PID: 4242}
	launch := Attribution{IssueNumber: 7694, EntryPoint: EntryPointRunPRReview, RunID: "run-launched"}
	// Exactly what cmd/blesbok does before its listener exists.
	if _, written, err := recorder.RecordAttribution(launch, "", AttributionSourceLauncher, ""); err != nil || !written {
		t.Fatalf("pre-write: written=%v err=%v", written, err)
	}
	server.SetTrace(&PayloadRecorder{Dir: traceDir})
	setAttribution(server, recorder, launch, func(format string, args ...any) { t.Logf(format, args...) })

	response := doRequest(server.Handler(), http.MethodPost, "/v1/chat/completions", testGatewayToken,
		`{"model":"orchestrator/deepseek-flash-max","stream":false,"messages":[{"role":"user","content":"hi"}]}`)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d; body=%s", response.Code, response.Body.String())
	}
	requestID := response.Header().Get("X-Modelrouter-Request-Id")
	if requestID == "" {
		t.Fatal("the response does not carry the request id of the call it answered")
	}

	records, skipped, err := ReadRunAttributions(traceDir)
	if err != nil || skipped != 0 {
		t.Fatalf("ReadRunAttributions: err=%v skipped=%d", err, skipped)
	}
	if len(records) != 1 {
		t.Fatalf("got %d run records; want the single pre-written run", len(records))
	}
	if records[0].FirstRequestID != requestID {
		t.Fatalf("first_request_id = %q; the launcher's pre-write hid the answered call's id (%q)",
			records[0].FirstRequestID, requestID)
	}
	requests, _, err := ReadIssuedRequestIDs(traceDir)
	if err != nil || len(requests) != 1 || requests[0].RequestID != requestID {
		t.Fatalf("issued request ids = %+v err=%v; want the answered call's id", requests, err)
	}
}

// TestUnattributedGatewayWritesNoAttributionFile: with neither a launch scope
// nor headers, a gateway serves calls and records NOTHING about attribution.
func TestUnattributedGatewayWritesNoAttributionFile(t *testing.T) {
	server, _, _ := newTestServer(t)
	traceDir := t.TempDir()
	server.SetTrace(&PayloadRecorder{Dir: traceDir})
	setAttribution(server, &AttributionRecorder{Dir: traceDir, ProcRoot: t.TempDir(), PID: 4242}, Attribution{},
		func(format string, args ...any) { t.Logf(format, args...) })

	recorder := doRequest(server.Handler(), http.MethodPost, "/v1/chat/completions", testGatewayToken,
		`{"model":"orchestrator/deepseek-flash-max","stream":false,"messages":[{"role":"user","content":"hi"}]}`)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d", recorder.Code)
	}
	for _, name := range []string{AttributionFileName, RequestIDFileName} {
		if _, err := os.Stat(filepath.Join(traceDir, name)); !os.IsNotExist(err) {
			t.Fatalf("%s exists for an unattributed run (stat err = %v)", name, err)
		}
	}
}

// TestErrorRecordCarriesTheAttribution is the ingest half's input: the row a
// trace ingester reads names its issue, so no join or heuristic is needed.
func TestErrorRecordCarriesTheAttribution(t *testing.T) {
	traceDir := t.TempDir()
	recorder := &PayloadRecorder{Dir: traceDir}
	server := &Server{trace: recorder}
	exhausted := &ExhaustedError{Agent: "reviewer", Attempted: []AttemptError{
		{Provider: "vercel", Category: FailureNetwork},
	}}
	server.appendErrorRecord(context.Background(), Attribution{IssueNumber: 7694, RunID: "run-x"}, exhausted, "req-e",
		http.StatusBadGateway, 5*time.Minute, nil)

	data, err := os.ReadFile(filepath.Join(traceDir, "errors.jsonl"))
	if err != nil {
		t.Fatalf("errors.jsonl: %v", err)
	}
	var record ErrorRecord
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(data))), &record); err != nil {
		t.Fatalf("error record: %v", err)
	}
	if record.IssueNumber != 7694 || record.RunID != "run-x" {
		t.Fatalf("error record lost its attribution: %+v", record)
	}
	if record.RequestID != "req-e" || record.Status != http.StatusBadGateway {
		t.Fatalf("error record lost its own facts: %+v", record)
	}

	// And an UNATTRIBUTED error row omits the fields entirely rather than
	// writing issue 0 — the reader must see absence, not a default.
	server.appendErrorRecord(context.Background(), Attribution{}, exhausted, "req-f", http.StatusBadGateway, time.Second, nil)
	data, err = os.ReadFile(filepath.Join(traceDir, "errors.jsonl"))
	if err != nil {
		t.Fatalf("errors.jsonl: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d error records; want 2", len(lines))
	}
	if strings.Contains(lines[1], "issue_number") || strings.Contains(lines[1], "run_id") {
		t.Fatalf("an unattributed error row named an attribution: %s", lines[1])
	}
}

// TestWorkPathIsAnOpaqueBoundedHierarchy pins the two properties the field has:
// it may describe a hierarchy, and this gateway never reads a level. The bounds
// are the whole contract, so they are tested at their edges.
func TestWorkPathIsAnOpaqueBoundedHierarchy(t *testing.T) {
	eight := strings.Join([]string{"1", "2", "3", "4", "5", "6", "7", "8"}, "/")
	nine := strings.Join([]string{"1", "2", "3", "4", "5", "6", "7", "8", "9"}, "/")
	valid := []string{
		"",
		"fleet-a",
		"fleet-a/train-7",
		"fleet-a/train-7/car-3",
		strings.Repeat("a", 64),
		eight,
	}
	for _, path := range valid {
		a := Attribution{IssueNumber: 1, EntryPoint: EntryPointRunPRReview, WorkPath: path}
		if err := a.Validate(); err != nil {
			t.Fatalf("valid work path %q refused: %v", path, err)
		}
	}
	invalid := []string{
		"/fleet",
		"fleet/",
		"a//b",
		"a/../b",
		"a/.",
		"a b",
		"fleet-" + strings.Repeat("b", 65),
		nine,
		strings.Repeat("c", WorkPathMaxBytes+1),
	}
	for _, path := range invalid {
		a := Attribution{IssueNumber: 1, EntryPoint: EntryPointRunPRReview, WorkPath: path}
		if err := a.Validate(); err == nil {
			t.Fatalf("invalid work path %q accepted", path)
		}
	}
	if (Attribution{IssueNumber: 1, WorkPath: "fleet-a/train-7"}).key() ==
		(Attribution{IssueNumber: 1, WorkPath: "fleet-b/train-7"}).key() {
		t.Fatal("the work path must participate in the run's dedupe identity")
	}
}

// TestParseAttributionHeadersRefusesWhatCannotWork pins the launch-time checks:
// a partial mapping would leave a slot silently unread, and a name that is not a
// header token (or is one the gateway owns) would overwrite its own traffic.
func TestParseAttributionHeadersRefusesWhatCannotWork(t *testing.T) {
	valid := []string{"issue=X-Run-Issue", "entry-point=X-Run-Entry-Point",
		"work-path=X-Run-Work-Path", "run=X-Run-Id"}
	headers, err := ParseAttributionHeaders(valid)
	if err != nil {
		t.Fatalf("valid mapping refused: %v", err)
	}
	if headers.Issue != "X-Run-Issue" || headers.EntryPoint != "X-Run-Entry-Point" ||
		headers.WorkPath != "X-Run-Work-Path" || headers.Run != "X-Run-Id" {
		t.Fatalf("mapping not applied: %+v", headers)
	}
	if lowered, err := ParseAttributionHeaders([]string{"issue=x-run-issue", "entry-point=x-run-entry-point",
		"work-path=x-run-work-path", "run=x-run-id"}); err != nil || lowered.Issue != "X-Run-Issue" {
		t.Fatalf("declared names must be canonicalised: %+v %v", lowered, err)
	}
	if empty, err := ParseAttributionHeaders(nil); err != nil || !empty.Empty() {
		t.Fatalf("no declaration must be a valid, empty mapping: %+v %v", empty, err)
	}
	invalid := map[string][]string{
		"partial mapping":  {"issue=X-Run-Issue"},
		"unknown slot":     {"issue=A", "entry-point=B", "work-path=C", "run=D", "extra=E"},
		"duplicate slot":   {"issue=A", "entry-point=B", "work-path=C", "run=D", "issue=E"},
		"duplicate header": {"issue=A", "entry-point=B", "work-path=C", "run=A"},
		"not a pair":       {"issue=X-Run-Issue", "entry-point=B", "work-path=C", "run"},
		"not a token":      {"issue=A", "entry-point=B", "work-path=C", "run=X Run"},
		"reserved":         {"issue=Authorization", "entry-point=B", "work-path=C", "run=D"},
	}
	for name, pairs := range invalid {
		if _, err := ParseAttributionHeaders(pairs); err == nil {
			t.Fatalf("%s accepted: %v", name, pairs)
		}
	}
}

// TestRequestAttributionNeedsADeclaredMapping pins the other half: with no
// mapping the gateway reads no header at all, rather than guessing a name.
func TestRequestAttributionNeedsADeclaredMapping(t *testing.T) {
	header := http.Header{}
	header.Set("X-Run-Issue", "42")
	header.Set("X-Run-Entry-Point", EntryPointRunPRReview)
	if _, present := AttributionFromHeaders(header, AttributionHeaders{}); present {
		t.Fatal("an undeclared mapping must read no header")
	}
	attribution, present := AttributionFromHeaders(header, testAttributionHeaders)
	if !present || attribution.IssueNumber != 42 || attribution.EntryPoint != EntryPointRunPRReview {
		t.Fatalf("declared mapping did not read the headers: %+v %v", attribution, present)
	}
}
