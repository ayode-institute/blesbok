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
	"sync/atomic"
	"testing"
	"time"
)

func TestDefaultUncappedCallBoundsStalledBodies(t *testing.T) {
	for _, status := range []int{200, 503} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			timeouts := DefaultTimeouts()
			timeouts.IdleChunk = 40 * time.Millisecond
			if timeouts.TotalCallDeadline != 0 {
				t.Fatal("test must exercise uncapped default")
			}
			router, _, second := deadlineProviders(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
				w.(http.Flusher).Flush()
				<-r.Context().Done()
			}, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"ok":true}`)) }, timeouts)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			result, err := router.Execute(ctx, "orchestrator", map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":"x"}]`)})
			if err != nil || result == nil || atomic.LoadInt32(second) != 1 {
				t.Fatalf("stalled body did not fall back: result=%v err=%v second=%d", result, err, atomic.LoadInt32(second))
			}
			if ctx.Err() != nil {
				t.Fatal("only caller cancellation bounded the body")
			}
		})
	}
}

func TestUncappedBodyContinuesWhileBytesArrive(t *testing.T) {
	timeouts := DefaultTimeouts()
	timeouts.IdleChunk = 80 * time.Millisecond
	router, _, _ := deadlineProviders(t, func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i < 8; i++ {
			w.Write([]byte("x"))
			w.(http.Flusher).Flush()
			time.Sleep(20 * time.Millisecond)
		}
	}, func(w http.ResponseWriter, r *http.Request) { t.Error("progressing body fell back") }, timeouts)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	result, err := router.Execute(ctx, "orchestrator", map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":"x"}]`)})
	if err != nil || result == nil || string(result.Body) != "xxxxxxxx" {
		t.Fatalf("progressing body: %v %v", result, err)
	}
}
