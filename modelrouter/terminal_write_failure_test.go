// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

type terminalWriteFailureWriter struct {
	*httptest.ResponseRecorder
	fail     bool
	short    bool
	partial  bool
	failures int
}

func (w *terminalWriteFailureWriter) Write(b []byte) (int, error) {
	if (w.fail || w.short || w.partial) && strings.Contains(string(b), `"error":`) {
		w.failures++
		if w.partial {
			n, _ := w.ResponseRecorder.Write(b[:5])
			return n, errors.New("synthetic partial terminal write failure")
		}
		if w.short {
			return 0, nil
		}
		return 0, errors.New("synthetic terminal write failure")
	}
	return w.ResponseRecorder.Write(b)
}

func TestTerminalWriteFailureIsNotRecordedAsDelivered(t *testing.T) {
	for _, terminalGuard := range []bool{false, true} {
		for _, mode := range []string{"ok", "error", "short", "partial"} {
			fail := mode != "ok"
			t.Run(fmt.Sprintf("guard=%v/mode=%s", terminalGuard, mode), func(t *testing.T) {
				roomy := committedThenStalled(t)
				var fallback atomic.Int32
				tiny := sseServer(t, func(w http.ResponseWriter, _ *http.Request) { fallback.Add(1); flushStreamHeaders(t, w) })
				router := postCommitTerminalRouter(t, postCommitTerminalConfigJSON, roomy, tiny)
				if !terminalGuard {
					role := router.cfg.Agents["orchestrator"]
					role.Choices = role.Choices[:1]
					router.cfg.Agents["orchestrator"] = role
				}
				const token = "test-token-0123456789abcdef"
				server, err := NewServer(router.cfg, router, token)
				if err != nil {
					t.Fatal(err)
				}
				dir := t.TempDir()
				server.SetTrace(&PayloadRecorder{Dir: dir})
				writer := &terminalWriteFailureWriter{ResponseRecorder: httptest.NewRecorder(), fail: mode == "error", short: mode == "short", partial: mode == "partial"}
				req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"orchestrator/deepseek-flash-max","stream":true,"messages":[{"role":"user","content":"test"}]}`))
				req.Header.Set("Authorization", "Bearer "+token)
				server.Handler().ServeHTTP(writer, req)
				if !strings.Contains(writer.Body.String(), ": keep-alive") {
					t.Fatalf("heartbeat path was not reached: status=%d body=%s", writer.Code, writer.Body.String())
				}
				if fallback.Load() != 0 {
					t.Fatalf("unexpected fallback requests: %d", fallback.Load())
				}
				call := waitForCallRecord(t, dir)
				if call.ResponseRef == nil {
					t.Fatal("missing response payload reference")
				}
				payload, err := os.ReadFile(filepath.Join(dir, call.ResponseRef.File))
				if err != nil {
					t.Fatal(err)
				}
				accepted, err := Redact(writer.Body.Bytes())
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(payload, accepted) {
					t.Errorf("captured response %q differs from accepted output %q", payload, writer.Body.Bytes())
				}
				if call.ResponseRef.Bytes != writer.Body.Len() || call.ResponseRef.SHA256 != digestFull(writer.Body.Bytes()) {
					t.Error("response reference does not identify the accepted bytes")
				}
				if call.BytesWritten != writer.Body.Len() {
					t.Errorf("recorded %d written bytes; writer accepted %d", call.BytesWritten, writer.Body.Len())
				}
				failure := waitForOverflowErrorRecord(t, dir)
				if call.RequestID == "" || failure.RequestID != call.RequestID {
					t.Fatalf("uncorrelated failure: call=%q error=%q", call.RequestID, failure.RequestID)
				}
				if !call.HeadersCommitted || call.ContentCommitted {
					t.Fatalf("incorrect commitment: %+v", call)
				}
				if fail {
					if call.Outcome == OutcomeStreamErrorFrame {
						t.Error("undelivered terminal error recorded as delivered")
					}
					if call.Outcome != FailurePartial || writer.failures != 1 || len(terminalErrorFrames(t, writer.Body.String())) != 0 || strings.Contains(writer.Body.String(), "[DONE]") {
						t.Fatalf("incorrect non-delivery: outcome=%s writes=%d body=%q", call.Outcome, writer.failures, writer.Body.String())
					}
				} else if call.Outcome != OutcomeStreamErrorFrame || len(terminalErrorFrames(t, writer.Body.String())) != 1 {
					t.Fatalf("successful delivery changed: outcome=%s", call.Outcome)
				}
			})
		}
	}
}
