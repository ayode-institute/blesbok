// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestReasoningProgressRejectsLivenessAndDuplicates(t *testing.T) {
	p := newReasoningProgress()
	for _, input := range []string{`{}`, `{"choices":[{"delta":{"role":"assistant"}}]}`, `{"choices":[{"delta":{"reasoning":"  ","reasoning_details":[{"signature":"opaque"}]}}]}`} {
		if p.observe([]byte(input)) {
			t.Fatalf("liveness counted: %s", input)
		}
	}
	for i, input := range []string{`{"id":"a","choices":[{"delta":{"reasoning":"step"}}]}`, `{"id":"b","choices":[{"delta":{"reasoning_details":[{"text":"step"}]}}]}`} {
		if got := p.observe([]byte(input)); got != (i == 0) {
			t.Fatalf("frame %d progress=%v", i, got)
		}
	}
}

func TestProgressScopeIsolationAndAuthentication(t *testing.T) {
	s, _, _ := newTestServer(t)
	const a, b = "coordinator-reviewer-aaaaaaaa", "coordinator-reviewer-bbbbbbbb"
	observe, finish, err := s.progress.begin(a, "orchestrator")
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	snapshot, changed := observe([]byte("new reasoning"))
	if !changed || snapshot.Sequence == 0 {
		t.Fatal(snapshot)
	}
	if _, changed = observe([]byte("new reasoning")); changed {
		t.Fatal("duplicate renewed scope")
	}
	if got := s.progress.snapshot(b); got.Sequence != 0 || got.Active != 0 {
		t.Fatalf("cross-scope progress: %+v", got)
	}
	if _, _, err := s.progress.begin(a, "other"); err == nil {
		t.Fatal("cross-role key accepted")
	}
	for _, token := range []string{"", "incorrect"} {
		if got := doRequest(s.Handler(), "GET", "/v1/progress/"+a, token, ""); got.Code != 401 {
			t.Fatal(got.Code)
		}
	}
	got := doRequest(s.Handler(), "GET", "/v1/progress/"+a, testGatewayToken, "")
	// The scope reports counters, never the text they counted. The class fields
	// added for the agent log are named reasoningChars/contentChars/toolArgChars,
	// so the assertion is on the OBSERVED PAYLOAD rather than on a field name that
	// now legitimately contains "reasoning".
	if got.Code != 200 || strings.Contains(got.Body.String(), "new reasoning") {
		t.Fatal(got.Body.String())
	}
	var decoded ProgressSnapshot
	if err := json.Unmarshal(got.Body.Bytes(), &decoded); err != nil || decoded != snapshot {
		t.Fatalf("snapshot mismatch: %+v %v", decoded, err)
	}
	finish()
	finish()
	if s.progress.snapshot(a).Active != 0 {
		t.Fatal("finish is not idempotent")
	}
	_, again, err := s.progress.begin(a, "orchestrator")
	if err != nil {
		t.Fatal(err)
	}
	again()
	if _, changed = observe([]byte("new reasoning")); changed {
		t.Fatal("retry reset deduplication")
	}
}

func TestProgressRegistryBoundAndExpiry(t *testing.T) {
	var p progressRegistry
	for i := 0; i < 64; i++ {
		_, done, err := p.begin(fmt.Sprintf("runtime-scope-%016d", i), "role")
		if err != nil {
			t.Fatal(err)
		}
		done()
	}
	if _, _, err := p.begin("runtime-scope-overflow", "role"); err == nil {
		t.Fatal("unbounded scope allocation")
	}
	for _, entry := range p.entries {
		entry.updated = time.Now().Add(-2 * time.Hour)
	}
	if _, done, err := p.begin("runtime-scope-overflow", "role"); err != nil {
		t.Fatal(err)
	} else {
		done()
	}
	for i := 0; i < 1000; i++ {
		p.snapshot(fmt.Sprintf("unknown-scope-%016d", i))
	}
	if len(p.entries) != 1 {
		t.Fatal("polling allocated scopes")
	}
}

func TestGatewayReportsBufferedReasoningBeforeCommit(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	reasoning := make(chan struct{})
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(ProgressKeyHeader) != "" {
			t.Error("scope header leaked upstream")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"reasoning\":\"distinct measured work\"}}]}\n\n")
		w.(http.Flusher).Flush()
		close(reasoning)
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"done\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer upstream.Close()
	cfg := mustParse(t, singleProviderStreamConfig(t, upstream.URL))
	router := NewRouter(cfg)
	server, err := NewServer(cfg, router, testGatewayToken)
	if err != nil {
		t.Fatal(err)
	}
	const key = "coordinator-reviewer-wiretest"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	payload := streamBody()
	payload["model"] = json.RawMessage(`"orchestrator/deepseek-flash-max"`)
	body, _ := json.Marshal(payload)
	request := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(string(body))).WithContext(ctx)
	request.Header.Set("Authorization", "Bearer "+testGatewayToken)
	request.Header.Set(ProgressKeyHeader, key)
	output := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { defer close(done); server.Handler().ServeHTTP(output, request) }()
	select {
	case <-reasoning:
	case <-done:
		t.Fatalf("request ended before upstream: %d %s", output.Code, output.Body.String())
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	deadline := time.Now().Add(2 * time.Second)
	for server.progress.snapshot(key).Sequence == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	snapshot := server.progress.snapshot(key)
	close(release)
	<-done
	if snapshot.Sequence == 0 || snapshot.Active != 1 {
		t.Fatalf("buffered reasoning invisible: %+v", snapshot)
	}
	if output.Code != 200 || !strings.Contains(output.Body.String(), "done") {
		t.Fatalf("response=%d %s", output.Code, output.Body.String())
	}
	if server.progress.snapshot(key).Active != 0 {
		t.Fatal("request remained active")
	}
}

func TestOptionalAttemptDeadlinePreservesCancellation(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	ctx, stop := optionalAttemptContext(parent, 0)
	defer stop()
	if _, exists := ctx.Deadline(); exists {
		t.Fatal("implicit hard deadline")
	}
	cancel()
	<-ctx.Done()
	capped, stopCap := optionalAttemptContext(context.Background(), time.Millisecond)
	defer stopCap()
	<-capped.Done()
	if capped.Err() != context.DeadlineExceeded {
		t.Fatal(capped.Err())
	}
}
