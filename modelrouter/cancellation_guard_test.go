// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// a guard refusal is recorded as a
// fallback but issues NO request and makes NO cooldown decision, so it must not
// publish a cancellation-causation verdict that implies one was made.
//
// MUTATION KILLED: recording the verdict for every fallback row (the previous
// condition) labels this refusal "ambiguous" for a caller that had cancelled,
// although nothing was sent and no provider health decision exists.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestGuardRefusalRecordsNoCancellationCausation(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(server.Close)

	// Two small windows: the first refusal is a FALLBACK row (the row shape the
	// finding names), the second ends the call.
	var records []AttemptRecord
	router := guardPairRouter(t, server, [2]int{100, 100}, WithAttemptRecorder(func(record AttemptRecord) {
		records = append(records, record)
	}))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := router.Execute(ctx, "orchestrator", guardedBody(strings.Repeat("x", 400)))
	if err == nil {
		t.Fatal("an over-budget prompt was accepted")
	}
	if calls.Load() != 0 {
		t.Fatalf("provider calls = %d; the guard must refuse before any request", calls.Load())
	}
	if len(records) != 2 {
		t.Fatalf("attempt records = %d; want one per choice", len(records))
	}
	if records[0].Outcome != "fallback" {
		t.Fatalf("first record outcome = %q; the test needs a fallback row", records[0].Outcome)
	}
	if records[0].CancellationCausation != CancellationCausationNotCanceled {
		t.Fatalf("a pre-provider guard refusal published cancellation_causation=%q; no cooldown decision was made",
			records[0].CancellationCausation)
	}
	if records[1].CancellationCausation != CancellationCausationNotCanceled {
		t.Fatalf("terminal refusal published cancellation_causation=%q", records[1].CancellationCausation)
	}
	// A refusal that sent nothing must also leave provider health untouched.
	if until, cooling := router.CooldownUntil("vercel", ""); cooling {
		t.Fatalf("a guard refusal cooled vercel down until %v", until)
	}
	if until, cooling := router.CooldownUntil("openrouter", ""); cooling {
		t.Fatalf("a guard refusal cooled openrouter down until %v", until)
	}
}

// TestCancelledFallbackThatReachesCooldownStillRecordsCausation is the control
// for the new condition: an attempt that DID reach applyCooldown keeps its
// verdict, so the fix narrows the row instead of deleting the signal.
func TestCancelledFallbackThatReachesCooldownStillRecordsCausation(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(failing.Close)
	success := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(success.Close)

	var records []AttemptRecord
	router := NewRouter(mustParse(t, twoProviderConfig(t, failing.URL, success.URL)),
		WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
	)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := router.Execute(ctx, "orchestrator", promptMeasurementBody())
	if err == nil {
		t.Fatal("a cancelled call was reported as success")
	}
	var causation CancellationCausation
	for _, record := range records {
		if record.Outcome == "fallback" {
			causation = record.CancellationCausation
			break
		}
	}
	if causation == CancellationCausationNotCanceled {
		t.Fatalf("a fallback that reached applyCooldown recorded no causation: %+v", records)
	}
}
