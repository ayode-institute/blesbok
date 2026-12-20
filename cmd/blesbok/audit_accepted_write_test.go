// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ayode-institute/blesbok/modelrouter"
	"github.com/ayode-institute/blesbok/runstore"
)

type acceptedAuditWriter struct {
	*httptest.ResponseRecorder
	n   int
	err error
}

func (w *acceptedAuditWriter) Write(p []byte) (int, error) {
	_, _ = w.ResponseRecorder.Write(p[:w.n])
	return w.n, w.err
}

func TestAuditOutgoingContainsOnlyAcceptedBytes(t *testing.T) {
	payload := []byte("accepted-prefix-rejected-tail")
	cause := errors.New("synthetic downstream failure")
	for _, tc := range []struct {
		name string
		n    int
		err  error
	}{
		{"full", len(payload), nil}, {"partial", 8, cause}, {"zero", 0, cause}, {"short", 5, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := testAudit(t)
			sink := &acceptedAuditWriter{ResponseRecorder: httptest.NewRecorder(), n: tc.n, err: tc.err}
			w := &auditWriter{ResponseWriter: sink, audit: a, id: "accepted-test"}
			n, err := w.Write(payload)
			if n != tc.n || !errors.Is(err, tc.err) || w.written != tc.n {
				t.Fatalf("result n=%d err=%v written=%d", n, err, w.written)
			}
			if err := a.store.Close(); err != nil {
				t.Fatal(err)
			}
			paths, err := filepath.Glob(filepath.Join(a.store.Dir, "journal", "*.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, path := range paths {
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				for _, line := range bytes.Split(bytes.TrimSpace(raw), []byte("\n")) {
					var event runstore.Event
					if err := json.Unmarshal(line, &event); err != nil {
						t.Fatal(err)
					}
					if event.Collection != "payloads" {
						continue
					}
					var row struct {
						Kind    string           `json:"kind"`
						Payload runstore.Payload `json:"payload"`
					}
					if err := json.Unmarshal(event.Data, &row); err != nil {
						t.Fatal(err)
					}
					if row.Kind != "outgoing" {
						continue
					}
					found = true
					captured, err := runstore.ReadPayload(a.store.Dir, row.Payload)
					if err != nil {
						t.Fatal(err)
					}
					digest := sha256.Sum256(payload[:tc.n])
					if !bytes.Equal(captured, payload[:tc.n]) || row.Payload.Bytes != tc.n || row.Payload.SHA256 != hex.EncodeToString(digest[:]) {
						t.Errorf("outgoing capture is not accepted prefix: bytes=%d payload=%q", row.Payload.Bytes, captured)
					}
				}
			}
			if tc.n > 0 && !found {
				t.Fatal("missing accepted outgoing evidence")
			}
		})
	}
}

type dualFailureAuditWriter struct {
	*httptest.ResponseRecorder
	wrote bool
}

func (w *dualFailureAuditWriter) Write(p []byte) (int, error) {
	w.wrote = true
	n, _ := w.ResponseRecorder.Write(p[:3])
	return n, errors.New("original downstream write failure")
}
func (w *dualFailureAuditWriter) FlushError() error {
	if !w.wrote {
		return nil
	}
	return errors.New("subsequent downstream flush failure")
}

func TestAuditedWriteThenFlushFailureRetainsBothCauses(t *testing.T) {
	a := testAudit(t)
	var attempts atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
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
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"assistant/default","stream":true,"messages":[{"role":"user","content":"test"}]}`))
	req.Header.Set("Authorization", "Bearer "+a.token)
	sink := &dualFailureAuditWriter{ResponseRecorder: httptest.NewRecorder()}
	var aborted any
	func() { defer func() { aborted = recover() }(); a.handler(server.Handler()).ServeHTTP(sink, req) }()
	if aborted != http.ErrAbortHandler {
		t.Fatalf("abort=%v", aborted)
	}
	if attempts.Load() != 1 {
		t.Fatalf("attempts=%d", attempts.Load())
	}
	raw, err := os.ReadFile(filepath.Join(trace.Dir, "calls.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var call modelrouter.CallRecord
	if err = json.Unmarshal(bytes.TrimSpace(raw), &call); err != nil {
		t.Fatal(err)
	}
	raw, err = os.ReadFile(filepath.Join(trace.Dir, "errors.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var failure modelrouter.ErrorRecord
	if err = json.Unmarshal(bytes.TrimSpace(raw), &failure); err != nil {
		t.Fatal(err)
	}
	if call.RequestID == "" || failure.RequestID != call.RequestID || call.BytesWritten != 3 || call.Outcome == "success" {
		t.Fatalf("uncorrelated or successful call: %+v %+v", call, failure)
	}
	if !bytes.Contains(raw, []byte("original downstream write failure")) || !bytes.Contains(raw, []byte(http.ErrAbortHandler.Error())) {
		t.Fatalf("trace lost cause: %s", raw)
	}
	evidence := allEvidence(t, a.store.Dir)
	for _, want := range []string{"client_write", "client_flush", "original downstream write failure", "subsequent downstream flush failure"} {
		if !strings.Contains(evidence, want) {
			t.Errorf("missing %s", want)
		}
	}
}
