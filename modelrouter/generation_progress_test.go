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

func TestModelProgressSemanticFrames(t *testing.T) {
	p := newModelProgress()
	cases := []struct {
		payload string
		want    bool
	}{
		{`{"choices":[{"delta":{"reasoning":"same text"}}]}`, true},
		{`{"choices":[{"delta":{"content":"same text"}}]}`, true},
		{`{"id":"changed","choices":[{"delta":{"content":"same text"}}]}`, false},
		{`{"choices":[{"delta":{"content":"  ","tool_calls":[{"id":"call","index":0,"function":{"name":"read"}}]}}]}`, false},
		{`{"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"same text"}}]}}]}`, true},
		{`{"choices":[{"delta":{"tool_calls":[{"id":"different","function":{"arguments":"same text"}}]}}]}`, false},
		{`{"choices":[{"delta":{"tool_calls":[{"function":{"arguments":" "}}]}}]}`, false},
		{`{"choices":[{"delta":{"content":{"metadata":"not text"}}}],"usage":{"total_tokens":99}}`, false},
		{`[DONE]`, false},
		{`{"choices":[{"delta":{"content":"next answer fragment"}}]}`, true},
	}
	for i, c := range cases {
		if got := p.observe([]byte(c.payload)); got != c.want {
			t.Fatalf("frame %d progress=%v want=%v", i, got, c.want)
		}
	}
	p.seen = make(map[[32]byte]struct{}, 100000)
	for i := 0; i < 100000; i++ {
		var h [32]byte
		h[0] = byte(i)
		h[1] = byte(i >> 8)
		h[2] = byte(i >> 16)
		p.seen[h] = struct{}{}
	}
	if p.observe([]byte(`{"choices":[{"delta":{"content":"past bound"}}]}`)) {
		t.Fatal("unbounded progress admission")
	}
}

func TestGatewayReportsAnswerAndToolProgressAfterReasoning(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "synthetic-key")
	type frame struct {
		body    string
		written chan struct{}
	}
	frames := make(chan frame)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(ProgressKeyHeader) != "" {
			t.Error("scope leaked upstream")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for {
			select {
			case f, ok := <-frames:
				if !ok {
					fmt.Fprint(w, "data: [DONE]\n\n")
					return
				}
				fmt.Fprintf(w, "data: %s\n\n", f.body)
				w.(http.Flusher).Flush()
				close(f.written)
			case <-r.Context().Done():
				return
			}
		}
	}))
	defer upstream.Close()
	cfg := mustParse(t, singleProviderStreamConfig(t, upstream.URL))
	server, err := NewServer(cfg, NewRouter(cfg), testGatewayToken)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const key = "coordinator-reviewer-generated"
	payload := streamBody()
	payload["model"] = json.RawMessage(`"orchestrator/deepseek-flash-max"`)
	body, _ := json.Marshal(payload)
	request := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(string(body))).WithContext(ctx)
	request.Header.Set("Authorization", "Bearer "+testGatewayToken)
	request.Header.Set(ProgressKeyHeader, key)
	output := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { defer close(done); server.Handler().ServeHTTP(output, request) }()
	defer func() { cancel(); <-done }()
	steps := []struct {
		delta    string
		sequence uint64
	}{
		{`{"reasoning":"measured reasoning"}`, 1},
		{`{"content":"first answer fragment"}`, 2},
		{`{"content":"first answer fragment"}`, 2},
		{`{"content":" ","role":"assistant"}`, 2},
		{`{"tool_calls":[{"index":0,"id":"call","function":{"name":"read"}}]}`, 2},
		{`{"tool_calls":[{"index":0,"function":{"arguments":"distinct arguments"}}]}`, 3},
		{`{"tool_calls":[{"index":0,"function":{"arguments":"distinct arguments"}}]}`, 3},
		{`{"content":"second answer fragment"}`, 4},
	}
	snapshot := func() ProgressSnapshot {
		t.Helper()
		response := doRequest(server.Handler(), "GET", "/v1/progress/"+key, testGatewayToken, "")
		var got ProgressSnapshot
		if response.Code != 200 || json.Unmarshal(response.Body.Bytes(), &got) != nil {
			t.Fatalf("invalid scoped progress response: %d", response.Code)
		}
		if strings.Contains(response.Body.String(), "fragment") || strings.Contains(response.Body.String(), "arguments") {
			t.Fatal("generated content exposed")
		}
		return got
	}
	for i, step := range steps {
		f := frame{body: `{"choices":[{"delta":` + step.delta + `}]}`, written: make(chan struct{})}
		select {
		case frames <- f:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		select {
		case <-f.written:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		deadline := time.Now().Add(time.Second)
		var got ProgressSnapshot
		for {
			got = snapshot()
			if got.Sequence >= step.sequence || time.Now().After(deadline) {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if got.Sequence != step.sequence || got.Active != 1 {
			t.Fatalf("semantic frame %d invisible or duplicated: %+v want sequence %d", i, got, step.sequence)
		}
	}
	close(frames)
	<-done
	if output.Code != 200 {
		t.Fatalf("request failed: %d", output.Code)
	}
	if got := snapshot(); got.Sequence != 4 || got.Active != 0 {
		t.Fatalf("terminal counter %+v", got)
	}
}
