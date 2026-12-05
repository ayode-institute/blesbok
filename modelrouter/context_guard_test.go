// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// the pre-call context guard.
// The guard decides whether to START a call, from the REAL serialized prompt,
// against the profile's declared window. Its acceptance shape is: a small fake window, a body just over the fraction, ZERO
// provider calls, a named category in well under a second, and an attempt
// record carrying the measurements. A body just under the budget must still
// reach the provider.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const tinyWindowConfigJSON = `{
  "providers": {
    "vercel": {
      "api": "chat-completions",
      "base_url": "https://ai-gateway.vercel.sh/v1",
      "api_key_env": "AI_GATEWAY_API_KEY",
      "models": {"tiny": {"id": "deepseek/deepseek-v4.1-flash-1017", "context_window_tokens": 100}}
    }
  },
  "agents": {
    "orchestrator": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "tiny"}]}
  }
}`

func guardedBody(content string) map[string]json.RawMessage {
	encoded, _ := json.Marshal(content)
	return map[string]json.RawMessage{
		"messages": json.RawMessage(`[{"role":"user","content":` + string(encoded) + `}]`),
	}
}

func TestContextGuardRefusesAnOverBudgetPromptWithoutCallingTheProvider(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(server.Close)

	doc := strings.Replace(tinyWindowConfigJSON, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
	var records []AttemptRecord
	router := NewRouter(mustParse(t, doc), WithAttemptRecorder(func(record AttemptRecord) {
		records = append(records, record)
	}))

	started := time.Now()
	_, err := router.Execute(context.Background(), "orchestrator", guardedBody(strings.Repeat("x", 400)))
	elapsed := time.Since(started)
	if err == nil {
		t.Fatal("an over-budget prompt was accepted")
	}
	if calls.Load() != 0 {
		t.Fatalf("provider calls = %d; the guard must refuse BEFORE issuing a request", calls.Load())
	}
	if elapsed >= time.Second {
		t.Fatalf("refusal took %s; the guard must fail well under a second", elapsed)
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("error = %T; want *ExhaustedError", err)
	}
	if !exhausted.PromptOverBudget {
		t.Fatal("exhaustion does not carry the non-retryable prompt-over-budget flag")
	}
	if len(exhausted.Attempted) != 1 || exhausted.Attempted[0].Category != FailurePromptOverContextBudget {
		t.Fatalf("attempted = %+v; want one named %q", exhausted.Attempted, FailurePromptOverContextBudget)
	}
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want exactly one terminal record", len(records))
	}
	record := records[0]
	if record.Outcome != "terminal" {
		t.Fatalf("record outcome = %q; want terminal", record.Outcome)
	}
	if record.PromptBytes <= 0 || record.PromptTokensEstimate <= 80 {
		t.Fatalf("record prompt measurements = %d bytes / %d tokens; want the oversized prompt", record.PromptBytes, record.PromptTokensEstimate)
	}
	if record.ContextWindowTokens != 100 || record.ContextBudgetTokens != 80 {
		t.Fatalf("record window/budget = %d/%d; want 100/80", record.ContextWindowTokens, record.ContextBudgetTokens)
	}

	// The HTTP refusal is a non-retryable 422 naming the category.
	recorder := httptest.NewRecorder()
	status := writeRoutingErrorTo(recorder, err)
	if status != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d; want 422", status)
	}
	if got := recorder.Header().Get("X-Should-Retry"); got != "false" {
		t.Fatalf("X-Should-Retry = %q; want false", got)
	}
	if body := recorder.Body.String(); !strings.Contains(body, FailurePromptOverContextBudget) {
		t.Fatalf("refusal body does not name the category: %s", body)
	}

	// The errors.jsonl row of a REAL guard refusal must carry the prompt
	// measurement, not only the per-attempt record: without prompt_bytes and
	// the declared window a reader cannot tell what could not fit.
	errRecord := BuildErrorRecord(err, "req-7961-guard-row", status, elapsed, StatsFromError(err))
	if errRecord.Category != FailurePromptOverContextBudget {
		t.Fatalf("failure row category = %q; want %q", errRecord.Category, FailurePromptOverContextBudget)
	}
	if errRecord.PromptBytes != record.PromptBytes || errRecord.PromptBytes <= 0 {
		t.Fatalf("failure row prompt_bytes = %d; want the attempt record's measured %d", errRecord.PromptBytes, record.PromptBytes)
	}
	if errRecord.PromptTokensEstimate != record.PromptTokensEstimate {
		t.Fatalf("failure row prompt_tokens_estimate = %d; want %d", errRecord.PromptTokensEstimate, record.PromptTokensEstimate)
	}
	if errRecord.ContextWindowTokens != 100 || errRecord.ContextBudgetTokens != 80 {
		t.Fatalf("failure row window/budget = %d/%d; want the declared 100/80", errRecord.ContextWindowTokens, errRecord.ContextBudgetTokens)
	}
}

func TestContextGuardAdmitsAPromptJustUnderTheBudget(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(server.Close)

	doc := strings.Replace(tinyWindowConfigJSON, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
	router := NewRouter(mustParse(t, doc))
	// A short prompt serializes to well under 80 estimated tokens.
	result, err := router.Execute(context.Background(), "orchestrator", guardedBody("hi"))
	if err != nil {
		t.Fatalf("an under-budget prompt was refused: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("provider calls = %d; want the admitted prompt to reach the provider", calls.Load())
	}
	if result == nil || result.Meta.Provider != "vercel" {
		t.Fatalf("result = %+v", result)
	}
}

func TestContextGuardRefusesWhenTheBudgetRoundsToZero(t *testing.T) {
	// A one-token window with the 0.8 fraction floors the budget to 0. That is
	// still an ACTIVE bound: any non-empty prompt is over it. Treating a zero
	// budget as "no guard" would silently disarm the check for exactly the
	// smallest declared window.
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(server.Close)

	doc := strings.Replace(tinyWindowConfigJSON, `"context_window_tokens": 100`, `"context_window_tokens": 1`, 1)
	doc = strings.Replace(doc, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
	router := NewRouter(mustParse(t, doc))
	_, err := router.Execute(context.Background(), "orchestrator", guardedBody("hi"))
	if err == nil {
		t.Fatal("a prompt was accepted under a zero-token budget")
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || !exhausted.PromptOverBudget {
		t.Fatalf("error = %v; want a prompt-over-budget exhaustion", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("provider calls = %d; a zero-token budget must still refuse before the call", calls.Load())
	}
}

// TestContextBudgetFractionValidation is a VALIDATION guard only: it pins what
// Validate refuses and what the fail-safe accessor resolves to. It says nothing
// about the guard COMPARISON, which is proved behaviourally by
// TestContextGuardComparesAgainstTheFractionDerivedBudget (exact budget
// boundaries) and TestContextGuardEnforcesTheConfiguredFractionEndToEnd (a real
// router, a configured fraction, and the provider-call count).
func TestContextBudgetFractionValidation(t *testing.T) {
	for _, test := range []struct {
		fraction float64
		valid    bool
	}{
		{0, true}, // unset resolves to the default
		{0.5, true},
		{1, true},
		{-0.1, false},
		{1.5, false},
		// NaN satisfies neither `<= 0` nor `> 1`, so a positive-form check
		// accepted it while the effective accessor substituted the default
		{math.NaN(), false},
	} {
		timeouts := DefaultTimeouts()
		timeouts.ContextBudgetFraction = test.fraction
		err := timeouts.Validate()
		if test.valid && err != nil {
			t.Fatalf("fraction %v refused: %v", test.fraction, err)
		}
		if !test.valid && err == nil {
			t.Fatalf("fraction %v accepted", test.fraction)
		}
	}
	// An invalid fraction must fail SAFE to the default rather than widening
	// the guard for a running gateway.
	timeouts := DefaultTimeouts()
	timeouts.ContextBudgetFraction = 2
	if got := timeouts.EffectiveContextBudgetFraction(); got != DefaultContextBudgetFraction {
		t.Fatalf("effective fraction = %v; an invalid value must resolve to %v", got, DefaultContextBudgetFraction)
	}
	nan := DefaultTimeouts()
	nan.ContextBudgetFraction = math.NaN()
	if got := nan.EffectiveContextBudgetFraction(); got != DefaultContextBudgetFraction {
		t.Fatalf("effective fraction for NaN = %v; it must resolve to %v rather than reaching the guard", got, DefaultContextBudgetFraction)
	}
}

// windowPairConfigJSON is a two-choice role whose choices declare DIFFERENT
// context windows. config.go explicitly allows that (one model id can publish
// different windows per provider), so the guard's refusal is a property of the
// profile it measured — never of the prompt alone.
func windowPairConfigJSON(vercelWindow, openrouterWindow int) string {
	return fmt.Sprintf(`{
  "providers": {
    "vercel": {
      "api": "chat-completions",
      "base_url": "https://ai-gateway.vercel.sh/v1",
      "api_key_env": "AI_GATEWAY_API_KEY",
      "models": {"small": {"id": "deepseek/deepseek-v4.1-flash-1017", "context_window_tokens": %d}}
    },
    "openrouter": {
      "api": "chat-completions",
      "base_url": "https://openrouter.ai/api/v1",
      "api_key_env": "OPENROUTER_API_KEY",
      "models": {"large": {"id": "deepseek/deepseek-v4.1-flash-1017", "context_window_tokens": %d}}
    }
  },
  "agents": {
    "orchestrator": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "small"}, {"provider": "openrouter", "model": "large"}]}
  }
}`, vercelWindow, openrouterWindow)
}

// guardPairRouter builds a two-choice router over windowPairConfigJSON with one
// server standing in for both providers.
func guardPairRouter(t *testing.T, server *httptest.Server, windows [2]int, options ...RouterOption) *Router {
	t.Helper()
	doc := windowPairConfigJSON(windows[0], windows[1])
	doc = strings.Replace(doc, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", server.URL, 1)
	return NewRouter(mustParse(t, doc), options...)
}

// TestContextGuardFallsThroughToALargerWindowProfile pins the per-profile rule
// : a refusal in the small-window choice must not end the
// call before the larger-window choice is tried. The mutating regression this
// test exists for is the previous "first refusal is terminal" break, which would
// fail with prompt_over_context_budget although the second choice admits the
// exact same prompt.
func TestContextGuardFallsThroughToALargerWindowProfile(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(server.Close)

	var records []AttemptRecord
	router := guardPairRouter(t, server, [2]int{100, 1048576}, WithAttemptRecorder(func(record AttemptRecord) {
		records = append(records, record)
	}))
	result, err := router.Execute(context.Background(), "orchestrator", guardedBody(strings.Repeat("x", 400)))
	if err != nil {
		t.Fatalf("a prompt the larger-window choice admits was refused: %v", err)
	}
	if result == nil || result.Meta.Provider != "openrouter" || result.Meta.Attempts != 2 {
		t.Fatalf("result = %+v; want the second choice to serve attempt 2", result)
	}
	if calls.Load() != 1 {
		t.Fatalf("provider calls = %d; the refused small-window choice must issue no request", calls.Load())
	}
	if len(records) != 2 {
		t.Fatalf("attempt records = %d; want one per choice", len(records))
	}
	if records[0].Failure != FailurePromptOverContextBudget || records[0].Outcome != "fallback" {
		t.Fatalf("first record = %+v; want the named refusal recorded as a fallback", records[0])
	}
	if got := records[0].ContextWindowTokens; got != 100 {
		t.Fatalf("first record window = %d; want the small window it was measured against", got)
	}
	if records[1].Outcome != "success" || records[1].Provider != "openrouter" {
		t.Fatalf("second record = %+v; want the larger-window success", records[1])
	}
}

// TestContextGuardRefusesOnlyWhenNoProfileAdmitsThePrompt pins the other half:
// the call is named prompt-over-budget only when EVERY attempt refused, and a
// profile that was never asked (skipped) keeps the failure retryable because its
// window might admit the prompt.
func TestContextGuardRefusesOnlyWhenNoProfileAdmitsThePrompt(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(server.Close)

	t.Run("every profile refuses", func(t *testing.T) {
		router := guardPairRouter(t, server, [2]int{100, 100})
		_, err := router.Execute(context.Background(), "orchestrator", guardedBody(strings.Repeat("x", 400)))
		var exhausted *ExhaustedError
		if !errors.As(err, &exhausted) || !exhausted.PromptOverBudget {
			t.Fatalf("error = %v; want the whole-call prompt-over-budget flag", err)
		}
		if len(exhausted.Attempted) != 2 {
			t.Fatalf("attempted = %+v; each choice must be refused and recorded", exhausted.Attempted)
		}
		for _, attempt := range exhausted.Attempted {
			if attempt.Category != FailurePromptOverContextBudget {
				t.Fatalf("attempt = %+v; want the named refusal for every choice", attempt)
			}
		}
		if calls.Load() != 0 {
			t.Fatalf("provider calls = %d; a fully refused prompt must send nothing", calls.Load())
		}
		recorder := httptest.NewRecorder()
		if status := writeRoutingErrorTo(recorder, err); status != http.StatusUnprocessableEntity {
			t.Fatalf("status = %d; want 422", status)
		}
		if got := recorder.Header().Get("X-Should-Retry"); got != "false" {
			t.Fatalf("X-Should-Retry = %q; want false when the refusal explains the whole call", got)
		}
	})

	t.Run("a skipped profile keeps the failure retryable", func(t *testing.T) {
		router := guardPairRouter(t, server, [2]int{100, 100})
		// The second choice is cooling down, so it is never asked. Its window may
		// still admit the prompt, so the refusal cannot be final.
		router.setCooldown("openrouter", "", time.Minute, FailureServer)
		_, err := router.Execute(context.Background(), "orchestrator", guardedBody(strings.Repeat("x", 400)))
		var exhausted *ExhaustedError
		if !errors.As(err, &exhausted) {
			t.Fatalf("error = %v; want an exhaustion", err)
		}
		if exhausted.PromptOverBudget {
			t.Fatal("a call with an unasked profile was reported as a final prompt-over-budget refusal")
		}
		if len(exhausted.Skipped) == 0 {
			t.Fatal("the cooling choice was not reported as skipped")
		}
		recorder := httptest.NewRecorder()
		if status := writeRoutingErrorTo(recorder, err); status != http.StatusBadGateway {
			t.Fatalf("status = %d; want the retryable 502", status)
		}
	})
}

// TestContextGuardRefusalReleasesTheCooldownProbe pins review finding L4: a
// refusal that issued NO request must give the once-per-block probe back, or the
// block stays lifted for maxCooldown and no later call can probe it.
func TestContextGuardRefusalReleasesTheCooldownProbe(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(server.Close)

	doc := strings.Replace(tinyWindowConfigJSON, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
	router := NewRouter(mustParse(t, doc))
	router.setCooldown("vercel", "", time.Minute, FailureServer)
	profile := ResolvedProfile{Provider: "vercel"}

	for attempt := 1; attempt <= 2; attempt++ {
		_, err := router.Execute(context.Background(), "orchestrator", guardedBody(strings.Repeat("x", 400)))
		var exhausted *ExhaustedError
		if !errors.As(err, &exhausted) || !exhausted.PromptOverBudget {
			t.Fatalf("call %d: error = %v; want the named refusal through the probed block", attempt, err)
		}
		if state := router.cooldown(profile); !state.active || state.lifted {
			t.Fatalf("call %d: block active=%v lifted=%v; a refused prompt must not spend the probe", attempt, state.active, state.lifted)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("provider calls = %d; the guard refused both calls", calls.Load())
	}
}

// TestPromptTokenEstimateRoundsUpAtTheConservativeRatio is an ARITHMETIC guard
// only: it pins the ESTIMATE's one rounding direction against exact byte counts,
// so a change of divisor or of rounding direction is caught here. The guard's
// USE of the estimate is proved end to end by
// TestContextGuardComparesAgainstTheFractionDerivedBudget and by
// TestContextGuardRefusesDenseTextTheProseRatioWouldHaveAdmitted, which fails a
// real call when the conservative divisor is reverted (reviews M5
// and R2 M2). The divisor is the CONSERVATIVE 2.0 B/token assumption, not the
// 2.58 prose mean: the table's boundaries are the ones that assumption produces.
func TestPromptTokenEstimateRoundsUpAtTheConservativeRatio(t *testing.T) {
	for _, test := range []struct {
		bytes int64
		want  int
	}{
		{0, 0},
		{1, 1},
		{200, 100}, // exactly 100 tokens at the conservative 2.0 B/token
		{201, 101}, // one byte over an exact boundary rounds UP
		{160, 80},  // 80.0 -> 80
		{161, 81},  // 80.5 -> 81
		{283863, 141932},
	} {
		if got := estimatePromptTokens(test.bytes); got != test.want {
			t.Fatalf("estimatePromptTokens(%d) = %d; want %d", test.bytes, got, test.want)
		}
	}
}

// TestContextGuardComparesAgainstTheFractionDerivedBudget pins the guard's
// boundary arithmetic: the comparison is against the fraction-derived BUDGET
// (not the raw window), it admits an estimate EQUAL to the budget, it refuses
// one token over, and a profile with no declared window fails closed
func TestContextGuardComparesAgainstTheFractionDerivedBudget(t *testing.T) {
	for _, test := range []struct {
		name     string
		bytes    int64
		window   int
		fraction float64
		refused  bool
	}{
		{"estimate equal to the budget is admitted", 160, 100, 0.8, false},
		{"one token over the budget is refused", 161, 100, 0.8, true},
		{"the same prompt fits a looser fraction", 180, 100, 0.95, false},
		{"the same prompt is refused at the default fraction", 180, 100, 0.8, true},
		{"a window with no budget fails closed", 10, 0, 0.8, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			prompt := measurePrompt(int(test.bytes), test.window, test.fraction)
			if got := prompt.overBudget(); got != test.refused {
				t.Fatalf("overBudget(%d bytes, window %d, fraction %.2f) = %v (estimate %d, budget %d); want %v",
					test.bytes, test.window, test.fraction, got, prompt.TokensEstimate, prompt.ContextBudgetTokens, test.refused)
			}
		})
	}
}

// TestContextGuardEnforcesTheConfiguredFractionEndToEnd drives the guard
// through the router and sizes the window FROM the measured estimate, so the
// boundary is exact rather than approximate: the same prompt is admitted when
// the budget equals its estimated size, refused when the budget is one token
// smaller, and admitted again at the SAME window once the fraction is loosened.
// Removing the fraction from the comparison, or changing its rounding, changes
// one of those outcomes.
func TestContextGuardEnforcesTheConfiguredFractionEndToEnd(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(server.Close)

	body := guardedBody(strings.Repeat("x", 400))
	run := func(window int, fraction float64) (int, error) {
		t.Helper()
		doc := strings.Replace(tinyWindowConfigJSON, `"context_window_tokens": 100`, fmt.Sprintf(`"context_window_tokens": %d`, window), 1)
		doc = strings.Replace(doc, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
		timeouts := DefaultTimeouts()
		timeouts.ContextBudgetFraction = fraction
		var records []AttemptRecord
		router := NewRouter(mustParse(t, doc),
			WithTimeouts(timeouts),
			WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
		)
		_, err := router.Execute(context.Background(), "orchestrator", body)
		if len(records) != 1 {
			t.Fatalf("attempt records = %d; want exactly one", len(records))
		}
		return records[0].PromptTokensEstimate, err
	}

	// The control run learns the prompt's own estimate from a roomy window.
	estimate, err := run(1000000, DefaultContextBudgetFraction)
	if err != nil {
		t.Fatalf("the control run was refused: %v", err)
	}
	if estimate <= 0 {
		t.Fatalf("control estimate = %d; want the measured prompt size", estimate)
	}

	// Budget exactly equal to the estimate: admitted (the guard refuses only
	// ABOVE the budget).
	if _, err := run(2*estimate, 0.5); err != nil {
		t.Fatalf("a prompt exactly at the budget was refused: %v", err)
	}
	// Budget one token smaller at the same prompt: refused by name, no request.
	before := calls.Load()
	_, err = run(2*estimate-2, 0.5)
	if err == nil {
		t.Fatal("a prompt one token over the budget was admitted")
	}
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || !exhausted.PromptOverBudget {
		t.Fatalf("error = %v; want a prompt-over-budget exhaustion", err)
	}
	if calls.Load() != before {
		t.Fatalf("provider calls = %d (was %d); the refusal must happen before the request", calls.Load(), before)
	}
	// The SAME window is admitted once the fraction is loosened: the configured
	// fraction, not the raw window, is what the guard compares against.
	if _, err := run(2*estimate-2, 0.95); err != nil {
		t.Fatalf("the same window refused a prompt it admits at a looser fraction: %v", err)
	}
}

// TestContextGuardRefusesDenseTextTheProseRatioWouldHaveAdmitted pins the R2 M2
// fix at the router's front door. MUTATION KILLED: restoring the prose-derived
// 2.58 bytes/token divisor makes the window chosen below admit this payload
// (its prose estimate equals the budget exactly), so that mutation fails the
// zero-provider-call assertion here.
//
// The payload is deliberately DENSE — repeated base64-alphabet runs, the shape
// whose tokens per byte the prose mean understated. The test does not and cannot
// claim a tokenizer's own count: it uses the REAL serialized payload size
// measured by a control run, sizes a window from the SUPERSEDED prose estimate,
// and requires the conservative assumption to refuse what that estimate admitted.
func TestContextGuardRefusesDenseTextTheProseRatioWouldHaveAdmitted(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(server.Close)

	dense := guardedBody(strings.Repeat("QUJDREVGR0hJSktMTU5PUA", 20))
	run := func(window int, fraction float64) (int64, error) {
		t.Helper()
		doc := strings.Replace(tinyWindowConfigJSON, `"context_window_tokens": 100`, fmt.Sprintf(`"context_window_tokens": %d`, window), 1)
		doc = strings.Replace(doc, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
		timeouts := DefaultTimeouts()
		timeouts.ContextBudgetFraction = fraction
		var records []AttemptRecord
		router := NewRouter(mustParse(t, doc),
			WithTimeouts(timeouts),
			WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
		)
		_, err := router.Execute(context.Background(), "orchestrator", dense)
		if len(records) != 1 {
			t.Fatalf("attempt records = %d; want exactly one", len(records))
		}
		return records[0].PromptBytes, err
	}

	// Control: a roomy window admits the payload and measures its REAL
	// serialized size.
	serialized, err := run(1000000, DefaultContextBudgetFraction)
	if err != nil {
		t.Fatalf("the control run was refused: %v", err)
	}
	if serialized <= 0 {
		t.Fatalf("control prompt_bytes = %d; want the serialized payload size", serialized)
	}

	// The token count the SUPERSEDED prose ratio produced for this payload, and
	// therefore the window at which that ratio admitted it exactly.
	proseTokens := int((serialized*100 + 257) / 258)
	if proseTokens <= 0 {
		t.Fatalf("prose-ratio estimate = %d for %d bytes", proseTokens, serialized)
	}
	if want := estimatePromptTokens(serialized); want <= proseTokens {
		t.Fatalf("conservative estimate %d is not above the prose estimate %d for %d bytes", want, proseTokens, serialized)
	}

	before := calls.Load()
	if _, err := run(proseTokens, 1.0); err == nil {
		t.Fatalf("a %d-byte dense prompt was admitted under a %d-token window; dense text was undercounted",
			serialized, proseTokens)
	} else {
		var exhausted *ExhaustedError
		if !errors.As(err, &exhausted) || !exhausted.PromptOverBudget {
			t.Fatalf("error = %v; want a prompt-over-budget exhaustion", err)
		}
	}
	if calls.Load() != before {
		t.Fatalf("provider calls = %d (was %d); the refusal must happen before the request", calls.Load(), before)
	}
}
