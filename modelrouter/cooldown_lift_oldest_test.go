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
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// probeClock returns a controllable clock plus an advance function, so a test
// can order two blocks in time without sleeping.
func probeClock() (func() time.Time, func(time.Duration)) {
	var nanos atomic.Int64
	start := time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC)
	nanos.Store(start.UnixNano())
	return func() time.Time { return time.Unix(0, nanos.Load()) },
		func(d time.Duration) { nanos.Store(nanos.Load() + int64(d)) }
}

func coolingRouter(t *testing.T, now func() time.Time) *Router {
	t.Helper()
	return NewRouter(mustParse(t, testConfigJSON), WithClock(now))
}

func providersOf(profiles []ResolvedProfile) []string {
	out := make([]string, 0, len(profiles))
	for _, profile := range profiles {
		out = append(out, profile.Provider)
	}
	return out
}

// TestOrderProbesOldestTransientBlockOnce pins the whole rule: when every
// choice is cooling, Order names the OLDEST probeable block, does not mutate
// anything, and after that one probe is recorded the role refuses instead of
// retrying on every call.
func TestOrderProbesOldestTransientBlockOnce(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	now, advance := probeClock()
	router := coolingRouter(t, now)
	// vercel blocks FIRST, openrouter LATER: vercel holds the older block.
	router.setCooldown("vercel", "", time.Minute, FailureServer)
	advance(30 * time.Second)
	router.setCooldown("openrouter", "", time.Minute, FailureNetwork)

	attempts, skipped, probe, err := router.orderWithProbe("orchestrator")
	if err != nil {
		t.Fatalf("order: %v", err)
	}
	if probe == nil {
		t.Fatal("no probe named although a transient block was older than the other")
	}
	if probe.profile.Provider != "vercel" {
		t.Fatalf("probe = %q; want the OLDEST block (vercel)", probe.profile.Provider)
	}
	if got := providersOf(attempts); len(got) != 1 || got[0] != "vercel" {
		t.Fatalf("attempts = %v; want exactly the probed choice", got)
	}
	for _, entry := range skipped {
		if entry.Provider == "vercel" {
			t.Fatalf("the probed choice is still reported skipped: %+v", entry)
		}
	}
	// Selection must NOT mutate: the block is still there and still unprobed, so
	// a call that never reaches an attempt consumes nothing.
	if state := router.cooldown(ResolvedProfile{Provider: "vercel"}); !state.active || state.lifted {
		t.Fatalf("selection mutated the block: active=%v lifted=%v", state.active, state.lifted)
	}

	// A second selection before any attempt names the same probe again.
	if _, _, again, _ := router.orderWithProbe("orchestrator"); again == nil {
		t.Fatal("a probe was not offered before any attempt recorded it")
	}

	// Recording the probe consumes it: the block stays armed (we do not pretend
	// the provider is healthy) but the role no longer probes it again.
	router.markProbed("orchestrator", *probe)
	if state := router.cooldown(ResolvedProfile{Provider: "vercel"}); !state.active || !state.lifted {
		t.Fatalf("after markProbed: active=%v lifted=%v; want active and lifted", state.active, state.lifted)
	}
	attempts, _, probe, err = router.orderWithProbe("orchestrator")
	if err != nil {
		t.Fatalf("order after probe: %v", err)
	}
	// The bound is PER BLOCK: vercel's probe is spent, so the OLDEST REMAINING
	// probeable block is openrouter. Verifying that (rather than demanding a
	// refusal) is what proves the bound is per block and not global.
	if probe == nil || probe.profile.Provider != "openrouter" {
		t.Fatalf("second probe = %v attempts=%v; want the other block (openrouter)", probe, providersOf(attempts))
	}
	router.markProbed("orchestrator", *probe)

	attempts, _, probe, err = router.orderWithProbe("orchestrator")
	if err != nil {
		t.Fatalf("order after both probes: %v", err)
	}
	if probe != nil || len(attempts) != 0 {
		t.Fatalf("with every block probed the role offered attempts=%v probe=%v; want a refusal", providersOf(attempts), probe)
	}
}

// TestProbeRefusesProviderDirectedBlocks pins the cause gate: a rate limit is
// the provider telling us when to return and an auth failure is a refusal to
// serve this credential, so neither is ever probed — probing them would turn one
// 429 into a retry storm.
func TestProbeRefusesProviderDirectedBlocks(t *testing.T) {
	for _, cause := range []string{FailureRateLimit, FailureAuth} {
		t.Run(cause, func(t *testing.T) {
			t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
			t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
			now, advance := probeClock()
			router := coolingRouter(t, now)
			router.setCooldown("vercel", "", time.Minute, cause)
			advance(time.Second)
			router.setCooldown("openrouter", "", time.Minute, cause)

			attempts, _, probe, err := router.orderWithProbe("orchestrator")
			if err != nil {
				t.Fatalf("order: %v", err)
			}
			if probe != nil || len(attempts) != 0 {
				t.Fatalf("cause %q was probed (attempts=%v probe=%v); want a refusal", cause, providersOf(attempts), probe)
			}
		})
	}
}

// TestProbeStillRequiresACredential keeps the negative that matters: a profile
// with no key is never a candidate, because there is nothing to try.
func TestProbeStillRequiresACredential(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "")
	t.Setenv("OPENROUTER_API_KEY", "")
	now, _ := probeClock()
	router := coolingRouter(t, now)
	router.setCooldown("vercel", "", time.Minute, FailureServer)
	router.setCooldown("openrouter", "", time.Minute, FailureServer)

	attempts, skipped, probe, err := router.orderWithProbe("orchestrator")
	if err != nil {
		t.Fatalf("order: %v", err)
	}
	if probe != nil || len(attempts) != 0 {
		t.Fatalf("a credential-less profile was offered: attempts=%v probe=%v", providersOf(attempts), probe)
	}
	for _, entry := range skipped {
		if !strings.Contains(entry.Reason, "credential") {
			t.Fatalf("skip reason = %q; want a credential reason", entry.Reason)
		}
	}
}

// TestRearmKeepsBlockAgeAndProbe pins the re-arm semantics: a repeated failure
// says "still failing", not "newly failing", so neither the block's age nor its
// one consumed probe resets.
func TestRearmKeepsBlockAgeAndProbe(t *testing.T) {
	now, advance := probeClock()
	router := coolingRouter(t, now)
	router.setCooldown("vercel", "", time.Minute, FailureServer)
	first := router.cooldown(ResolvedProfile{Provider: "vercel"})
	router.markProbed("orchestrator", blockedChoice{profile: ResolvedProfile{Provider: "vercel"}, state: first})

	advance(20 * time.Second)
	router.setCooldown("vercel", "", time.Minute, FailureServer)
	second := router.cooldown(ResolvedProfile{Provider: "vercel"})
	if !second.since.Equal(first.since) {
		t.Fatalf("re-arm moved since: %v -> %v (age must not reset)", first.since, second.since)
	}
	if !second.lifted {
		t.Fatal("re-arm cleared the consumed probe; the lift would repeat on every call")
	}
}

// TestResolveChoiceDoesNotProbe proves creation-time selection stays a pure
// filter: with no attempt site it refuses instead of probing, so repeated
// selection cannot be mistaken for retries.
func TestResolveChoiceDoesNotProbe(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	now, _ := probeClock()
	router := coolingRouter(t, now)
	router.setCooldown("vercel", "", time.Minute, FailureServer)
	router.setCooldown("openrouter", "", time.Minute, FailureServer)

	if _, _, err := router.ResolveChoice("orchestrator"); err == nil {
		t.Fatal("creation-time selection probed a cooling role; want the existing refusal")
	} else if !strings.Contains(err.Error(), "no available choice") {
		t.Fatalf("error = %v; want the refusal", err)
	}
}

// TestExemptBlockWinsOverModelScopedTransient pins the review's high finding: a
// model-scoped transient block must not shadow a provider-wide rate_limit or
// auth block on the same provider. The provider already said "come back later"
// (or "not you"), and a narrower block about one model must not license talking
// past that.
func TestExemptBlockWinsOverModelScopedTransient(t *testing.T) {
	for _, cause := range []string{FailureRateLimit, FailureAuth} {
		t.Run(cause, func(t *testing.T) {
			t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
			t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
			now, advance := probeClock()
			router := coolingRouter(t, now)
			// A probeable model-scoped block on vercel...
			router.setCooldown("vercel", "deepseek/deepseek-v4.1-flash-1017", time.Minute, FailureUnavailable)
			advance(time.Second)
			//...underneath a provider-wide EXEMPT block for the same provider.
			router.setCooldown("vercel", "", time.Minute, cause)
			// openrouter is cooling too, so a probe would otherwise be offered.
			router.setCooldown("openrouter", "", time.Minute, cause)

			attempts, _, probe, err := router.orderWithProbe("orchestrator")
			if err != nil {
				t.Fatalf("order: %v", err)
			}
			if probe != nil || len(attempts) != 0 {
				t.Fatalf("provider-wide %q was outvoted by a model-scoped transient block: attempts=%v probe=%v",
					cause, providersOf(attempts), probe)
			}
		})
	}
}

// TestProbeClaimIsAtomic pins the once-per-block bound under contention:
// markProbed reports whether THIS caller won the claim, so two concurrent calls
// cannot both probe.
func TestProbeClaimIsAtomicUnderContention(t *testing.T) {
	now, _ := probeClock()
	router := coolingRouter(t, now)
	router.setCooldown("vercel", "", time.Minute, FailureServer)
	state := router.cooldown(ResolvedProfile{Provider: "vercel"})
	candidate := blockedChoice{profile: ResolvedProfile{Provider: "vercel"}, state: state}

	const attempts = 32
	var won atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if router.markProbed("orchestrator", candidate) {
				won.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := won.Load(); got != 1 {
		t.Fatalf("concurrent claims won by %d callers; the once-per-block bound is not atomic", got)
	}
}

func TestProbeClaimIsAtomic(t *testing.T) {
	now, _ := probeClock()
	router := coolingRouter(t, now)
	router.setCooldown("vercel", "", time.Minute, FailureServer)
	state := router.cooldown(ResolvedProfile{Provider: "vercel"})
	candidate := blockedChoice{profile: ResolvedProfile{Provider: "vercel"}, state: state}

	if !router.markProbed("orchestrator", candidate) {
		t.Fatal("the first claim did not win")
	}
	if router.markProbed("orchestrator", candidate) {
		t.Fatal("a second claim also won; the once-per-block bound is not atomic")
	}
}

// TestCancelledCallDoesNotSpendProbe pins review finding 4: a caller that is
// already cancelled spends nothing, because no request will be made and
// cancellation is itself exempt from arming a block.
func TestCancelledCallDoesNotSpendProbe(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	now, _ := probeClock()
	router := coolingRouter(t, now)
	router.setCooldown("vercel", "", time.Minute, FailureServer)
	router.setCooldown("openrouter", "", time.Minute, FailureServer)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _ = router.Execute(ctx, "orchestrator", map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":"x"}]`)})

	for _, provider := range []string{"vercel", "openrouter"} {
		if state := router.cooldown(ResolvedProfile{Provider: provider}); state.lifted {
			t.Fatalf("%s probe was spent by a cancelled call", provider)
		}
	}
}

// TestSuccessfulProbeRestoresAvailability pins review finding 2 through the
// PUBLIC call path: a probe that succeeds retires the block, so the role is
// usable again instead of being refused for the rest of the window.
func TestSuccessfulProbeRestoresAvailability(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	var upstreamHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(upstream.Close)
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", upstream.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", upstream.URL, 1)

	now, _ := probeClock()
	router := NewRouter(mustParse(t, doc), WithClock(now))
	router.setCooldown("vercel", "", time.Minute, FailureServer)
	router.setCooldown("openrouter", "", time.Minute, FailureServer)

	if _, err := router.Execute(context.Background(), "orchestrator", map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":"x"}]`)}); err != nil {
		t.Fatalf("probe execute: %v", err)
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("upstream hits = %d; want exactly one probe", upstreamHits.Load())
	}
	// The successful probe retired that provider's block: the role is usable.
	attempts, _, probe, err := router.orderWithProbe("orchestrator")
	if err != nil {
		t.Fatalf("order after success: %v", err)
	}
	if probe != nil {
		t.Fatalf("a probe was still offered after a successful probe: %v", probe)
	}
	if len(attempts) != 1 {
		t.Fatalf("attempts after a successful probe = %v; want the recovered provider", providersOf(attempts))
	}
}
