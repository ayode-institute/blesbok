// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ayode-institute/blesbok/modelrouter"
)

// Deliberately expose only ResponseWriter, like an embedding middleware that
// buffers writes and does not implement optional flushing or unwrapping.
type nonFlushingResponseWriter struct{ recorder *httptest.ResponseRecorder }

func (w *nonFlushingResponseWriter) Header() http.Header         { return w.recorder.Header() }
func (w *nonFlushingResponseWriter) WriteHeader(status int)      { w.recorder.WriteHeader(status) }
func (w *nonFlushingResponseWriter) Write(p []byte) (int, error) { return w.recorder.Write(p) }

func TestAuditedHandlerWithoutFlushSupport(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			a := testAudit(t)
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if stream {
					w.Header().Set("Content-Type", "text/event-stream")
					io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
				} else {
					w.Header().Set("Content-Type", "application/json")
					io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"answer"}}]}`)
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
			server, err := modelrouter.NewServer(cfg, modelrouter.NewRouter(cfg), a.token)
			if err != nil {
				t.Fatal(err)
			}
			trace := &modelrouter.PayloadRecorder{Dir: t.TempDir()}
			server.SetTrace(trace)
			req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(fmt.Sprintf(`{"model":"assistant/default","stream":%t,"messages":[{"role":"user","content":"test"}]}`, stream)))
			req.Header.Set("Authorization", "Bearer "+a.token)
			recorder := httptest.NewRecorder()
			var aborted any
			func() {
				defer func() { aborted = recover() }()
				a.handler(server.Handler()).ServeHTTP(&nonFlushingResponseWriter{recorder}, req)
			}()
			if aborted != nil {
				t.Errorf("unsupported flush aborted handler: %v", aborted)
			}
			if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), "answer") || (stream && !strings.Contains(recorder.Body.String(), "[DONE]")) {
				t.Errorf("response incomplete: status=%d body=%s", recorder.Code, recorder.Body.String())
			}
			if strings.Contains(allEvidence(t, a.store.Dir), "client_flush") {
				t.Error("unsupported optional flush recorded as delivery failure")
			}
			calls, err := os.ReadFile(filepath.Join(trace.Dir, "calls.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			var call modelrouter.CallRecord
			if err := json.Unmarshal(bytes.TrimSpace(calls), &call); err != nil {
				t.Fatal(err)
			}
			if call.Outcome != "success" {
				t.Errorf("successful response recorded as %q", call.Outcome)
			}
		})
	}
}
