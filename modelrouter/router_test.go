// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// upstreamRecorder is one fake provider endpoint.
type upstreamRecorder struct {
	mu       sync.Mutex
	requests []recordedRequest
}

type recordedRequest struct {
	Model string
	Auth  string
	Body  map[string]any
}

func (u *upstreamRecorder) record(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		t.Errorf("upstream body: %v", err)
	}
	model, _ := body["model"].(string)
	u.mu.Lock()
	u.requests = append(u.requests, recordedRequest{Model: model, Auth: r.Header.Get("Authorization"), Body: body})
	u.mu.Unlock()
	return body
}

func (u *upstreamRecorder) count() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.requests)
}

func (u *upstreamRecorder) last() recordedRequest {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.requests[len(u.requests)-1]
}

// routerFixture wires two providers onto fake endpoints.
type routerFixture struct {
	vercel     *upstreamRecorder
	openrouter *upstreamRecorder
	cfg        *Config
	router     *Router
	vercelURL  string
	openURL    string
}

func newRouterFixture(t *testing.T, options ...RouterOption) *routerFixture {
	t.Helper()
	fixture := &routerFixture{vercel: &upstreamRecorder{}, openrouter: &upstreamRecorder{}}
	vercelServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fixture.vercel.record(t, r)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"from-vercel"}}],"usage":{"total_tokens":3}}`))
	}))
	t.Cleanup(vercelServer.Close)
	openServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fixture.openrouter.record(t, r)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"from-openrouter"}}],"usage":{"total_tokens":3}}`))
	}))
	t.Cleanup(openServer.Close)
	fixture.vercelURL, fixture.openURL = vercelServer.URL, openServer.URL
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", vercelServer.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", openServer.URL, 1)
	fixture.cfg = mustParse(t, doc)
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	fixture.router = NewRouter(fixture.cfg, options...)
	return fixture
}

func (f *routerFixture) request() map[string]json.RawMessage {
	return map[string]json.RawMessage{
		"messages": json.RawMessage(`[{"role":"user","content":"review"}]`),
		"stream":   json.RawMessage(`false`),
	}
}

func TestPreferredOrderAndAlwaysOnFallback(t *testing.T) {
	fixture := newRouterFixture(t)
	execution, err := fixture.router.Execute(context.Background(), "orchestrator", fixture.request())
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if !strings.Contains(string(execution.Body), "from-vercel") {
		t.Fatalf("body = %s", execution.Body)
	}
	if execution.Meta.Provider != "vercel" || execution.Meta.Attempts != 1 || execution.Meta.Fallback {
		t.Fatalf("meta = %#v", execution.Meta)
	}
	if fixture.vercel.count() != 1 || fixture.openrouter.count() != 0 {
		t.Fatal("preferred order did not stop at the first success")
	}
	if fixture.vercel.last().Model != "deepseek/deepseek-v4.1-flash-1017" || fixture.vercel.last().Auth != "Bearer vercel-key" {
		t.Fatalf("upstream request = %#v", fixture.vercel.last())
	}

	// Fail the first provider: the second must be attempted automatically.
	var calls atomic.Int32
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failing.Close()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", failing.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", fixture.openURL, 1)
	router := NewRouter(mustParse(t, doc))
	execution, err = router.Execute(context.Background(), "orchestrator", fixture.request())
	if err != nil {
		t.Fatalf("fallback execute: %v", err)
	}
	if execution.Meta.Provider != "openrouter" || !execution.Meta.Fallback || execution.Meta.Attempts != 2 {
		t.Fatalf("fallback meta = %#v", execution.Meta)
	}
	if !strings.Contains(string(execution.Body), "from-openrouter") {
		t.Fatalf("fallback body = %s", execution.Body)
	}
}

func TestTerminalMalformedRequestDoesNotFallBack(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	var second atomic.Int32
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer first.Close()
	secondServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		second.Add(1)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer secondServer.Close()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", first.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", secondServer.URL, 1)
	router := NewRouter(mustParse(t, doc))
	_, err := router.Execute(context.Background(), "orchestrator", map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":"x"}]`)})
	var attempt *AttemptError
	if !errors.As(err, &attempt) || attempt.Category != FailureMalformed {
		t.Fatalf("error = %v; want a terminal malformed attempt", err)
	}
	if second.Load() != 0 {
		t.Fatal("a malformed request was replayed at the second provider")
	}
}

func TestCooldownScopingAndRetryAfter(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	now := time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC)
	var clock atomic.Int64
	clock.Store(now.UnixNano())
	clockFunc := func() time.Time { return time.Unix(0, clock.Load()) }

	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.Header().Set("Retry-After", "2")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", server.URL, 1)
	cfg := mustParse(t, doc)
	router := NewRouter(cfg, WithClock(clockFunc))
	_, err := router.Execute(context.Background(), "orchestrator", map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":"x"}]`)})
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 2 {
		t.Fatalf("error = %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d", attempts.Load())
	}
	// A rate limit is provider-wide: both choices cool down for Retry-After.
	if until, cooling := router.CooldownUntil("vercel", ""); !cooling || until.Sub(clockFunc()) != 2*time.Second {
		t.Fatalf("vercel cooldown = %v %v", until, cooling)
	}
	if _, cooling := router.CooldownUntil("vercel", "deepseek/deepseek-v4.1-flash-1017"); cooling {
		t.Fatal("rate limit was scoped to the model instead of the provider")
	}
	// A second invocation skips every cooled choice without a request. This
	// block's cause is FailureRateLimit (the upstream answered 429 with
	// Retry-After), which the probe REFUSES to touch: the provider told us when
	// to come back, so retrying early would be a retry storm, not recovery.
	before := attempts.Load()
	_, err = router.Execute(context.Background(), "orchestrator", map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":"x"}]`)})
	if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 0 || len(exhausted.Skipped) != 2 {
		t.Fatalf("cooled invocation = %v", err)
	}
	if attempts.Load() != before {
		t.Fatal("a rate-limited provider was probed before its Retry-After")
	}
	// After the cooldown the provider is eligible again. Re-capture `before`
	// HERE: capturing it earlier (above the cooled invocation) would leave the
	// recovery assertion satisfied by the skipped attempt and prove nothing.
	before = attempts.Load()
	clock.Store(now.Add(3 * time.Second).UnixNano())
	if _, err := router.Execute(context.Background(), "orchestrator", map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":"x"}]`)}); err == nil {
		t.Fatal("failing provider unexpectedly succeeded")
	}
	if attempts.Load() == before {
		t.Fatal("provider was not retried after its cooldown expired")
	}
}

func TestModelSpecificUnavailableCooldown(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["model"] == "deepseek/deepseek-v4.1-flash-1017" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[]}`))
	}))
	defer server.Close()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
	router := NewRouter(mustParse(t, doc))
	// Only the vercel provider, so the 404 exhausts just that provider.
	cfg := router.cfg
	agent := cfg.Agents["orchestrator"]
	agent.Choices = agent.Choices[:1]
	cfg.Agents["orchestrator"] = agent
	if _, err := router.Execute(context.Background(), "orchestrator", map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":"x"}]`)}); err == nil {
		t.Fatal("404 model unexpectedly succeeded")
	}
	if _, cooling := router.CooldownUntil("vercel", "deepseek/deepseek-v4.1-flash-1017"); !cooling {
		t.Fatal("model-specific 404 did not cool the model")
	}
	if _, cooling := router.CooldownUntil("vercel", ""); cooling {
		t.Fatal("model-specific 404 cooled the whole provider")
	}
}

func TestMissingCredentialSkipsChoice(t *testing.T) {
	fixture := newRouterFixture(t)
	t.Setenv("AI_GATEWAY_API_KEY", "")
	execution, err := fixture.router.Execute(context.Background(), "orchestrator", fixture.request())
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if execution.Meta.Provider != "openrouter" || fixture.vercel.count() != 0 {
		t.Fatalf("meta = %#v; vercel calls = %d", execution.Meta, fixture.vercel.count())
	}
	_, skipped, err := fixture.router.Order("orchestrator")
	if err != nil {
		t.Fatal(err)
	}
	if len(skipped) != 1 || !strings.Contains(skipped[0].Reason, "AI_GATEWAY_API_KEY") {
		t.Fatalf("skipped = %#v", skipped)
	}
	// No credentials at all: a structured exhaustion, not a panic or a request.
	beforeVercel, beforeOpen := fixture.vercel.count(), fixture.openrouter.count()
	t.Setenv("OPENROUTER_API_KEY", "")
	_, err = fixture.router.Execute(context.Background(), "orchestrator", fixture.request())
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Skipped) != 2 || len(exhausted.Attempted) != 0 {
		t.Fatalf("error = %v", err)
	}
	if fixture.vercel.count() != beforeVercel || fixture.openrouter.count() != beforeOpen {
		t.Fatal("an unavailable provider was called")
	}
}

func TestRandomSelectionIsAUniformPermutation(t *testing.T) {
	fixture := newRouterFixture(t)
	firsts := map[string]int{}
	for seed := int64(0); seed < 80; seed++ {
		router := NewRouter(fixture.cfg, WithRandSource(seed))
		profiles, skipped, err := router.Order("implementer")
		if err != nil || len(skipped) != 0 {
			t.Fatalf("order: %v %#v", err, skipped)
		}
		if len(profiles) != 1 {
			t.Fatalf("implementer has %d choices", len(profiles))
		}
		// The two-choice orchestrator is the permutation subject.
		_ = profiles
	}
	// The orchestrator is `preferred`; a random-mode copy proves the permutation.
	randomDoc := strings.Replace(testConfigJSON, `"selection": "preferred"`, `"selection": "random"`, 1)
	randomCfg := mustParse(t, strings.Replace(strings.Replace(randomDoc, "https://ai-gateway.vercel.sh/v1", fixture.vercelURL, 1), "https://openrouter.ai/api/v1", fixture.openURL, 1))
	for seed := int64(0); seed < 80; seed++ {
		router := NewRouter(randomCfg, WithRandSource(seed))
		profiles, _, err := router.Order("orchestrator")
		if err != nil || len(profiles) != 2 {
			t.Fatalf("order: %v", err)
		}
		// Every seed yields a permutation of the configured pair.
		seen := map[string]bool{profiles[0].Provider: true, profiles[1].Provider: true}
		if !seen["vercel"] || !seen["openrouter"] {
			t.Fatalf("seed %d order = %s,%s", seed, profiles[0].Provider, profiles[1].Provider)
		}
		firsts[profiles[0].Provider]++
	}
	if firsts["vercel"] < 20 || firsts["openrouter"] < 20 {
		t.Fatalf("random selection is not uniform across seeds: %#v", firsts)
	}
}

func TestCancellationAndDeadline(t *testing.T) {
	fixture := newRouterFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := fixture.router.Execute(ctx, "orchestrator", fixture.request())
	if err == nil {
		t.Fatal("cancelled call succeeded")
	}
	if fixture.vercel.count() != 0 {
		t.Fatal("a cancelled call reached the provider")
	}
	// A per-attempt first-byte timeout falls back rather than hanging.
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(200 * time.Millisecond)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer slow.Close()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", slow.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", fixture.openURL, 1)
	timeouts := DefaultTimeouts()
	timeouts.FirstByte = 30 * time.Millisecond
	router := NewRouter(mustParse(t, doc), WithTimeouts(timeouts))
	execution, err := router.Execute(context.Background(), "orchestrator", fixture.request())
	if err != nil {
		t.Fatalf("timeout fallback: %v", err)
	}
	if execution.Meta.Provider != "openrouter" {
		t.Fatalf("meta = %#v; a first-byte timeout must fall back", execution.Meta)
	}
}

func TestRoutingLogIsSecretFree(t *testing.T) {
	fixture := newRouterFixture(t)
	var events []RoutingEvent
	router := NewRouter(fixture.cfg, WithLogger(func(event RoutingEvent) { events = append(events, event) }))
	if _, err := router.Execute(context.Background(), "orchestrator", fixture.request()); err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Outcome != "success" || events[0].Provider != "vercel" {
		t.Fatalf("events = %#v", events)
	}
	rendered := events[0]
	for _, forbidden := range []string{"vercel-key", "review"} {
		if strings.Contains(rendered.Agent+rendered.Provider+rendered.Profile+rendered.Failure+rendered.Outcome, forbidden) {
			t.Fatalf("routing log leaked %q: %#v", forbidden, rendered)
		}
	}
}

// TestRandomSelectionIsStickyWithinOneRouter pins the intra-operation property:
// one gateway process (one coordinator run) resolves the random shuffle ONCE and
// reuses it for every request, so the provider-side prompt cache and the
// reasoning continuation are not lost between turns.
func TestRandomSelectionIsStickyWithinOneRouter(t *testing.T) {
	fixture := newRouterFixture(t)
	randomDoc := strings.Replace(testConfigJSON, `"selection": "preferred"`, `"selection": "random"`, 1)
	randomCfg := mustParse(t, strings.Replace(strings.Replace(randomDoc, "https://ai-gateway.vercel.sh/v1", fixture.vercelURL, 1), "https://openrouter.ai/api/v1", fixture.openURL, 1))
	for seed := int64(0); seed < 12; seed++ {
		router := NewRouter(randomCfg, WithRandSource(seed))
		first := ""
		for call := 0; call < 25; call++ {
			profiles, skipped, err := router.Order("orchestrator")
			if err != nil || len(skipped) != 0 || len(profiles) != 2 {
				t.Fatalf("seed %d call %d: order=%v skipped=%#v err=%v", seed, call, profiles, skipped, err)
			}
			if first == "" {
				first = profiles[0].Provider
			}
			if profiles[0].Provider != first {
				t.Fatalf("seed %d switched provider on call %d: first=%s now=%s (random must be resolved once per router)", seed, call, first, profiles[0].Provider)
			}
		}
	}
}

// TestResolveChoiceHonoursRandomSelection pins creation-time randomness: the
// launcher/coordinator resolves one choice per run, and `random` must actually
// vary that choice across runs while `preferred` stays deterministic.
func TestResolveChoiceHonoursRandomSelection(t *testing.T) {
	fixture := newRouterFixture(t)
	randomDoc := strings.Replace(testConfigJSON, `"selection": "preferred"`, `"selection": "random"`, 1)
	randomCfg := mustParse(t, strings.Replace(strings.Replace(randomDoc, "https://ai-gateway.vercel.sh/v1", fixture.vercelURL, 1), "https://openrouter.ai/api/v1", fixture.openURL, 1))
	seen := map[string]int{}
	for seed := int64(0); seed < 80; seed++ {
		profile, skipped, err := NewRouter(randomCfg, WithRandSource(seed)).ResolveChoice("orchestrator")
		if err != nil || len(skipped) != 0 {
			t.Fatalf("seed %d resolve: %v %#v", seed, err, skipped)
		}
		seen[profile.Provider]++
	}
	if seen["vercel"] == 0 || seen["openrouter"] == 0 {
		t.Fatalf("random ResolveChoice never varied: %#v", seen)
	}
	preferred, _, err := NewRouter(fixture.cfg, WithRandSource(123)).ResolveChoice("orchestrator")
	if err != nil || preferred.Provider != "vercel" {
		t.Fatalf("preferred ResolveChoice = %#v err=%v", preferred, err)
	}
}

// TestResolveChoiceConsultsCallerCooldownLookup pins the caller-supplied
// cooldown seam (AC2 + AC5). TWO fixtures are required, because one cannot
// carry both halves: a `preferred` role proves the skip, the skip report and
// the recovery deterministically, while only a `random` role can show across
// seeds that the caller lookup never perturbs the sticky routing Order.
func TestResolveChoiceConsultsCallerCooldownLookup(t *testing.T) {
	fixture := newRouterFixture(t)
	var cooling bool
	lookup := func(profile ResolvedProfile) (string, bool) {
		return "provider is cooling down", cooling && profile.Provider == "vercel"
	}

	// (a) newRouterFixture: `orchestrator` is `preferred`, so the assertions below
	// are exact rather than seeded.
	cooling = true
	router := NewRouter(fixture.cfg, WithCooldownLookup(lookup), WithRandSource(3))
	choice, skipped, err := router.ResolveChoice("orchestrator")
	if err != nil {
		t.Fatalf("resolve with caller cooldown: %v", err)
	}
	if choice.Provider != "openrouter" || choice.Profile != "deepseek-flash-max" {
		t.Fatalf("choice = %s; the caller's cooling provider must be skipped", choice.Label())
	}
	if len(skipped) != 1 ||
		skipped[0].Provider != "vercel" || skipped[0].Profile != "deepseek-flash-max" ||
		skipped[0].Reason != "provider is cooling down" {
		t.Fatalf("skipped = %#v; want exactly the cooling vercel entry carrying the caller's reason", skipped)
	}
	// The caller's lookup belongs to ResolveChoice alone: the sticky routing
	// order is unchanged (AC5).
	order, orderSkipped, err := router.Order("orchestrator")
	if err != nil || len(orderSkipped) != 0 {
		t.Fatalf("order: %v %#v", err, orderSkipped)
	}
	if len(order) != 2 || order[0].Provider != "vercel" || order[1].Provider != "openrouter" {
		t.Fatalf("order = %#v; a caller cooldown must not reorder routing", order)
	}
	// Lookup off: the configured first choice is preferred again.
	cooling = false
	recovered, recoveredSkipped, err := NewRouter(fixture.cfg, WithCooldownLookup(lookup), WithRandSource(3)).ResolveChoice("orchestrator")
	if err != nil || len(recoveredSkipped) != 0 {
		t.Fatalf("recovery: %v %#v", err, recoveredSkipped)
	}
	if recovered.Provider != "vercel" {
		t.Fatalf("recovered choice = %s; want vercel once it is no longer listed", recovered.Label())
	}

	// (b) `orchestrator` rewritten to `random` (the same rewrite
	// TestRandomSelectionIsStickyWithinOneRouter uses): nothing cools, so the
	// seeded Order must be identical with and without the lookup, and both
	// providers must stay reachable.
	randomDoc := strings.Replace(testConfigJSON, `"selection": "preferred"`, `"selection": "random"`, 1)
	randomCfg := mustParse(t, strings.Replace(strings.Replace(randomDoc, "https://ai-gateway.vercel.sh/v1", fixture.vercelURL, 1), "https://openrouter.ai/api/v1", fixture.openURL, 1))
	if randomCfg.Agents["orchestrator"].Selection != "random" {
		t.Fatalf("orchestrator selection = %q; the random fixture did not take effect", randomCfg.Agents["orchestrator"].Selection)
	}
	seen := map[string]int{}
	for seed := int64(0); seed < 80; seed++ {
		pinned, _, err := NewRouter(randomCfg, WithRandSource(seed), WithCooldownLookup(lookup)).Order("orchestrator")
		if err != nil {
			t.Fatalf("seed %d order with lookup: %v", seed, err)
		}
		reference, _, err := NewRouter(randomCfg, WithRandSource(seed)).Order("orchestrator")
		if err != nil {
			t.Fatalf("seed %d order without lookup: %v", seed, err)
		}
		if len(pinned) != len(reference) {
			t.Fatalf("seed %d: %d positions with lookup, %d without", seed, len(pinned), len(reference))
		}
		for index := range pinned {
			if pinned[index].Provider != reference[index].Provider {
				t.Fatalf("seed %d position %d: %s with lookup, %s without", seed, index, pinned[index].Provider, reference[index].Provider)
			}
		}
		profile, resolveSkipped, err := NewRouter(randomCfg, WithRandSource(seed)).ResolveChoice("orchestrator")
		if err != nil || len(resolveSkipped) != 0 {
			t.Fatalf("seed %d resolve: %v %#v", seed, err, resolveSkipped)
		}
		seen[profile.Provider]++
	}
	if seen["vercel"] == 0 || seen["openrouter"] == 0 {
		t.Fatalf("random ResolveChoice never varied across seeds: %#v", seen)
	}
}

// TestStickyOrderCoolsDownWithoutLosingTheOrder proves fallback and recovery:
// a failed pinned provider is skipped while it cools, survives in the order,
// and is preferred again automatically once the cooldown expires.
func TestStickyOrderCoolsDownWithoutLosingTheOrder(t *testing.T) {
	fixture := newRouterFixture(t)
	var now = time.Unix(1_000_000, 0)
	var failingCalls atomic.Int32
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		failingCalls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(failing.Close)
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", failing.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", fixture.openURL, 1)
	router := NewRouter(mustParse(t, doc), WithClock(func() time.Time { return now }), WithRandSource(1))

	first, err := router.Execute(context.Background(), "orchestrator", fixture.request())
	if err != nil || first.Meta.Provider != "openrouter" || first.Meta.Attempts != 2 || !first.Meta.Fallback {
		t.Fatalf("first call = %#v err=%v", first, err)
	}
	second, err := router.Execute(context.Background(), "orchestrator", fixture.request())
	if err != nil || second.Meta.Provider != "openrouter" || second.Meta.Attempts != 1 || second.Meta.Fallback {
		t.Fatalf("second call should skip the cooling provider: %#v err=%v", second, err)
	}
	now = now.Add(16 * time.Minute)
	third, err := router.Execute(context.Background(), "orchestrator", fixture.request())
	if err != nil || third.Meta.Provider != "openrouter" || third.Meta.Attempts != 2 || !third.Meta.Fallback {
		t.Fatalf("third call should retry the recovered provider: %#v err=%v", third, err)
	}
	if failingCalls.Load() != 2 {
		t.Fatalf("pinned provider attempts = %d, want 2 (before and after cooldown)", failingCalls.Load())
	}
}
