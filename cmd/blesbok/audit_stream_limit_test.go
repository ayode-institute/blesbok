// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ayode-institute/blesbok/modelrouter"
)

func TestAuditedProgressingStreamIsByteBounded(t *testing.T) {
	for _, giantLine := range []bool{false, true} {
		name := "frames"
		if giantLine {
			name = "unterminated-frame"
		}
		t.Run(name, func(t *testing.T) { testAuditedProgressingStreamBound(t, giantLine) })
	}
}

func testAuditedProgressingStreamBound(t *testing.T, giantLine bool) {
	a := testAudit(t)
	var attempts atomic.Int32
	stopped := make(chan struct{})
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		defer close(stopped)
		w.Header().Set("Content-Type", "text/event-stream")
		first := true
		for {
			frame := "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\n"
			if giantLine && !first {
				frame = strings.Repeat("x", 64)
			}
			first = false
			if _, err := io.WriteString(w, frame); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}))
	defer provider.Close()
	cfg, err := modelrouter.LoadFile("../../examples/agents.json")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AI_GATEWAY_API_KEY", "synthetic-provider-key")
	p := cfg.Providers["vercel"]
	p.BaseURL = provider.URL
	cfg.Providers["vercel"] = p
	role := cfg.Agents["assistant"]
	role.Choices = role.Choices[:1]
	cfg.Agents["assistant"] = role
	limits := modelrouter.DefaultTimeouts()
	limits.StreamBody = 512
	limits.IdleChunk = 200 * time.Millisecond
	recorder := &modelrouter.PayloadRecorder{Dir: t.TempDir(), EventSink: a.store.Record, PayloadSink: a.payload}
	router := modelrouter.NewRouter(cfg, modelrouter.WithTimeouts(limits), modelrouter.WithAttemptRecorder(recorder.AppendAttemptRecord), modelrouter.WithAttemptRequestRecorder(recorder.RecordAttemptRequest), modelrouter.WithTransportDecorator(func(base http.RoundTripper) http.RoundTripper { return &auditedTransport{base: base, audit: a} }))
	server, err := modelrouter.NewServer(cfg, router, a.token)
	if err != nil {
		t.Fatal(err)
	}
	server.SetTrace(recorder)
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"assistant/default","stream":true,"messages":[{"role":"user","content":"test"}]}`))
	req.Header.Set("Authorization", "Bearer "+a.token)
	ctx, cancel := context.WithTimeout(req.Context(), 2*time.Second)
	defer cancel()
	response := httptest.NewRecorder()
	a.handler(server.Handler()).ServeHTTP(response, req.WithContext(ctx))
	if ctx.Err() != nil {
		t.Fatal("only caller deadline terminated progressing stream")
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("provider not cancelled")
	}
	if attempts.Load() != 1 || !strings.Contains(response.Body.String(), "answer") || strings.Contains(response.Body.String(), "[DONE]") {
		t.Fatalf("wrong terminal/replay: attempts=%d body=%s", attempts.Load(), response.Body.String())
	}
	if err := a.store.Close(); err != nil {
		t.Fatal(err)
	}
	evidence := allEvidence(t, a.store.Dir)
	if !strings.Contains(evidence, "response_body_limit") || !strings.Contains(evidence, "partial_stream") || strings.Contains(evidence, a.token) {
		t.Fatalf("capture checks: namedLimit=%v partial=%v leakedSecret=%v", strings.Contains(evidence, "response_body_limit"), strings.Contains(evidence, "partial_stream"), strings.Contains(evidence, a.token))
	}
	var captured int64
	paths, err := filepath.Glob(filepath.Join(a.store.Dir, "journal", "*.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		scan := bufio.NewScanner(f)
		scan.Buffer(make([]byte, 4096), 8<<20)
		for scan.Scan() {
			var row struct {
				Collection string `json:"collection"`
				Data       struct {
					Bytes int64 `json:"bytes"`
					SSE   bool  `json:"sse"`
				} `json:"data"`
			}
			if err := json.Unmarshal(scan.Bytes(), &row); err != nil {
				t.Fatal(err)
			}
			if row.Collection == "streams" && row.Data.SSE {
				captured += row.Data.Bytes
			}
		}
		err = scan.Err()
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	if captured == 0 || captured > limits.StreamBody+1 {
		t.Fatalf("audit buffer escaped limit: captured=%d limit=%d", captured, limits.StreamBody)
	}
}
