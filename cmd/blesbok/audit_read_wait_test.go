// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute
package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ayode-institute/blesbok/modelrouter"
	"github.com/ayode-institute/blesbok/runstore"
)

func TestAuditedStreamReadWaitExcludesLocalPersistence(t *testing.T) {
	for _, stalled := range []bool{false, true} {
		name := "ready-upstream"
		if stalled {
			name = "real-upstream-stall"
		}
		t.Run(name, func(t *testing.T) {
			filter := &secretFilter{}
			filter.add("synthetic-gateway-token")
			captureStarted := make(chan struct{})
			var once sync.Once
			var delays atomic.Int32
			store, err := runstore.New(t.TempDir(), "atlas", func(b []byte) ([]byte, error) {
				if bytes.HasPrefix(b, []byte("data:")) && bytes.Contains(b, []byte("captured-ready-answer")) {
					once.Do(func() { delays.Add(1); close(captureStarted); time.Sleep(200 * time.Millisecond) })
				}
				return filter.clean(b)
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			audit := &runAudit{store: store, filter: filter, token: "synthetic-gateway-token"}
			var attempts atomic.Int32
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"captured-ready-answer\"}}]}\n\n")
				w.(http.Flusher).Flush()
				if stalled {
					<-r.Context().Done()
					return
				}
				select {
				case <-captureStarted:
				case <-r.Context().Done():
					return
				}
				select {
				case <-time.After(100 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
				io.WriteString(w, "data: [DONE]\n\n")
				w.(http.Flusher).Flush()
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
			limits.IdleChunk = 50 * time.Millisecond
			recorder := &modelrouter.PayloadRecorder{Dir: t.TempDir(), EventSink: store.Record, PayloadSink: audit.payload}
			router := modelrouter.NewRouter(cfg, modelrouter.WithTimeouts(limits), modelrouter.WithAttemptRecorder(recorder.AppendAttemptRecord), modelrouter.WithAttemptRequestRecorder(recorder.RecordAttemptRequest), modelrouter.WithTransportDecorator(func(base http.RoundTripper) http.RoundTripper { return &auditedTransport{base: base, audit: audit} }))
			server, err := modelrouter.NewServer(cfg, router, audit.token)
			if err != nil {
				t.Fatal(err)
			}
			server.SetTrace(recorder)
			request := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"assistant/default","stream":true,"messages":[{"role":"user","content":"synthetic check"}]}`))
			request.Header.Set("Authorization", "Bearer "+audit.token)
			ctx, cancel := context.WithTimeout(request.Context(), 5*time.Second)
			defer cancel()
			response := httptest.NewRecorder()
			audit.handler(server.Handler()).ServeHTTP(response, request.WithContext(ctx))
			if ctx.Err() != nil {
				t.Fatal("caller deadline fired instead of transport-specific handling")
			}
			if attempts.Load() != 1 || delays.Load() != 1 {
				t.Fatalf("attempts=%d local delays=%d", attempts.Load(), delays.Load())
			}
			body := response.Body.String()
			if !strings.Contains(body, "captured-ready-answer") {
				t.Fatalf("captured content missing: %s", body)
			}
			if stalled {
				if strings.Contains(body, "[DONE]") || !strings.Contains(allEvidence(t, store.Dir), `"idle_watchdog_fired":true`) || !strings.Contains(allEvidence(t, store.Dir), "partial_stream") {
					t.Fatalf("genuine stall was not retained as partial: %s", body)
				}
			} else if !strings.Contains(body, "[DONE]") || strings.Contains(body, "partial_stream") {
				t.Fatalf("local capture delay became provider silence: %s", body)
			}
			if store.Err() != nil {
				t.Fatal(store.Err())
			}
			if !strings.Contains(allEvidence(t, store.Dir), "captured-ready-answer") {
				t.Fatal("provider evidence not persisted")
			}
		})
	}
}
