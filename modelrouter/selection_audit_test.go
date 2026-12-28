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

type recordingPriceSource struct {
	mu     sync.Mutex
	prices map[string]Price
	calls  []string
}

func (s *recordingPriceSource) Price(_ context.Context, provider ProviderConfig, modelID string) (Price, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, provider.BaseURL+" "+modelID)
	price, ok := s.prices[provider.BaseURL]
	if !ok {
		return Price{}, errors.New("no catalog for " + provider.BaseURL)
	}
	return price, nil
}

func (s *recordingPriceSource) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func priceSelectionConfig(t *testing.T, fixture *routerFixture) *Config {
	t.Helper()
	doc := strings.Replace(testConfigJSON, `"selection": "preferred"`, `"selection": "price"`, 1)
	doc = strings.Replace(doc, "https://ai-gateway.vercel.sh/v1", fixture.vercelURL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", fixture.openURL, 1)
	cfg := mustParse(t, doc)
	if cfg.Agents["orchestrator"].Selection != "price" {
		t.Fatal("price fixture did not take effect")
	}
	return cfg
}

func collectSelectionAudits(observe func(string, any)) (func(string, any), func() []SelectionAudit) {
	var mu sync.Mutex
	var audits []SelectionAudit
	wrapped := func(collection string, value any) {
		if collection == "selection" {
			audit, ok := value.(SelectionAudit)
			if !ok {
				panic("selection observer received a non-SelectionAudit value")
			}
			mu.Lock()
			audits = append(audits, audit)
			mu.Unlock()
		}
		if observe != nil {
			observe(collection, value)
		}
	}
	return wrapped, func() []SelectionAudit {
		mu.Lock()
		defer mu.Unlock()
		return append([]SelectionAudit(nil), audits...)
	}
}

// A price role's gateway call must use the cheapest eligible provider, not the
// configured first provider, and the selection audit must preserve every
// choice, its rank and the current prices that decided it.
func TestGatewayPriceSelectionChoosesCheapestAndAudits(t *testing.T) {
	fixture := newRouterFixture(t)
	cfg := priceSelectionConfig(t, fixture)
	observedAt := time.Date(2026, 12, 28, 2, 15, 0, 0, time.UTC)
	source := &recordingPriceSource{prices: map[string]Price{
		fixture.vercelURL: {InputPerMillion: 3, OutputPerMillion: 15, ObservedAt: observedAt},
		fixture.openURL:   {InputPerMillion: 0.25, OutputPerMillion: 8, ObservedAt: observedAt},
	}}
	observer, audits := collectSelectionAudits(nil)
	router := NewRouter(cfg, WithPriceSource(source), WithObserver(observer))

	execution, err := router.Execute(context.Background(), "orchestrator", fixture.request())
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if execution.Meta.Provider != "openrouter" || execution.Meta.Attempts != 1 {
		t.Fatalf("meta = %#v; want the cheaper openrouter on attempt 1", execution.Meta)
	}
	if fixture.openrouter.count() != 1 || fixture.vercel.count() != 0 {
		t.Fatalf("upstream calls = openrouter:%d vercel:%d; want only openrouter", fixture.openrouter.count(), fixture.vercel.count())
	}
	if source.callCount() != 2 {
		t.Fatalf("price catalog reads = %d; want one per eligible provider", source.callCount())
	}
	recorded := audits()
	if len(recorded) != 1 {
		t.Fatalf("selection audits = %d; want one", len(recorded))
	}
	audit := recorded[0]
	if audit.Role != "orchestrator" || audit.Selection != "price" || audit.Source != selectionSourceGateway {
		t.Fatalf("audit identity = %#v", audit)
	}
	if audit.Chosen != "openrouter/deepseek-flash-max" || audit.ChosenProvider != "openrouter" ||
		audit.ChosenProfile != "deepseek-flash-max" || audit.ChosenModel != "deepseek/deepseek-v4.1-flash-1017" ||
		audit.ChosenEffort != "max" {
		t.Fatalf("audit chosen = %#v", audit)
	}
	if audit.PriceLookup != SelectionPriceLookupPerformed {
		t.Fatalf("price_lookup = %q", audit.PriceLookup)
	}
	if !strings.Contains(audit.Reason, "lowest current input price") {
		t.Fatalf("reason = %q", audit.Reason)
	}
	if len(audit.RankingCriteria) != 3 || audit.RankingCriteria[0] != "input_per_million" ||
		audit.RankingCriteria[1] != "output_per_million" || audit.RankingCriteria[2] != "configured_order" {
		t.Fatalf("ranking criteria = %#v", audit.RankingCriteria)
	}
	if len(audit.Choices) != 2 {
		t.Fatalf("audit choices = %d; want 2", len(audit.Choices))
	}
	vercelChoice, openChoice := audit.Choices[0], audit.Choices[1]
	if vercelChoice.Provider != "vercel" || vercelChoice.ConfiguredPosition != 1 || !vercelChoice.Eligible ||
		vercelChoice.Rank != 2 || vercelChoice.Selected {
		t.Fatalf("vercel choice = %#v", vercelChoice)
	}
	if vercelChoice.Price == nil || vercelChoice.Price.InputPerMillion != 3 || vercelChoice.Price.OutputPerMillion != 15 ||
		vercelChoice.Price.ObservedAt != observedAt.Format(time.RFC3339Nano) {
		t.Fatalf("vercel price = %#v", vercelChoice.Price)
	}
	if openChoice.Provider != "openrouter" || openChoice.ConfiguredPosition != 2 || !openChoice.Eligible ||
		openChoice.Rank != 1 || !openChoice.Selected {
		t.Fatalf("openrouter choice = %#v", openChoice)
	}
	if openChoice.Price == nil || openChoice.Price.InputPerMillion != 0.25 || openChoice.Price.OutputPerMillion != 8 {
		t.Fatalf("openrouter price = %#v", openChoice.Price)
	}

	// The selection is sticky: a second call reuses the pinned order and does
	// not re-read catalogs or emit another selection audit.
	second, err := router.Execute(context.Background(), "orchestrator", fixture.request())
	if err != nil {
		t.Fatalf("second execute: %v", err)
	}
	if second.Meta.Provider != "openrouter" {
		t.Fatalf("second provider = %q; want sticky openrouter", second.Meta.Provider)
	}
	if source.callCount() != 2 {
		t.Fatalf("catalog reads after sticky call = %d; want 2", source.callCount())
	}
	if len(audits()) != 1 {
		t.Fatalf("selection audits after sticky call = %d; want 1", len(audits()))
	}

	// The audit must be JSON-serialisable because the gateway persists it in
	// its journal.
	if encoded, err := json.Marshal(audit); err != nil {
		t.Fatalf("selection audit is not JSON-serialisable: %v", err)
	} else if !strings.Contains(string(encoded), `"price":{"input_per_million":0.25`) {
		t.Fatalf("encoded audit = %s", encoded)
	}
}

// A price catalog that cannot be read fails closed: no provider is called and
// configured order is never silently substituted for the price decision.
func TestGatewayPriceSelectionFailsClosedOnUnreadableCatalog(t *testing.T) {
	fixture := newRouterFixture(t)
	cfg := priceSelectionConfig(t, fixture)
	source := &recordingPriceSource{prices: map[string]Price{
		fixture.vercelURL: {InputPerMillion: 1, OutputPerMillion: 2},
	}}
	observer, audits := collectSelectionAudits(nil)
	router := NewRouter(cfg, WithPriceSource(source), WithObserver(observer))

	_, err := router.Execute(context.Background(), "orchestrator", fixture.request())
	if err == nil || !strings.Contains(err.Error(), "price selection") {
		t.Fatalf("error = %v; want price selection refusal", err)
	}
	if fixture.vercel.count() != 0 || fixture.openrouter.count() != 0 {
		t.Fatalf("upstream calls = vercel:%d openrouter:%d; want none", fixture.vercel.count(), fixture.openrouter.count())
	}
	if len(audits()) != 0 {
		t.Fatalf("selection audits = %d; a failed selection must not claim a choice", len(audits()))
	}
}

// Fewer than two eligible choices needs no catalog read; the audit records the
// skipped price lookup and the credential skip reason for the ineligible choice.
func TestGatewayPriceSelectionAuditsSingleEligibleWithoutCatalogRead(t *testing.T) {
	fixture := newRouterFixture(t)
	cfg := priceSelectionConfig(t, fixture)
	t.Setenv("OPENROUTER_API_KEY", "")
	source := &recordingPriceSource{} // every read would fail
	observer, audits := collectSelectionAudits(nil)
	router := NewRouter(cfg, WithPriceSource(source), WithObserver(observer))

	execution, err := router.Execute(context.Background(), "orchestrator", fixture.request())
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if execution.Meta.Provider != "vercel" {
		t.Fatalf("provider = %q; want vercel", execution.Meta.Provider)
	}
	if source.callCount() != 0 {
		t.Fatalf("catalog reads = %d; want 0 for one eligible choice", source.callCount())
	}
	recorded := audits()
	if len(recorded) != 1 || recorded[0].PriceLookup != SelectionPriceLookupSkipped {
		t.Fatalf("audits = %#v", recorded)
	}
	var open ChoiceAuditView
	for _, choice := range recorded[0].Choices {
		if choice.Provider == "openrouter" {
			open = ChoiceAuditView{eligible: choice.Eligible, skip: choice.SkipReason, price: choice.Price}
		}
	}
	if open.eligible || !strings.Contains(open.skip, "OPENROUTER_API_KEY is not present") || open.price != nil {
		t.Fatalf("openrouter audit choice = %#v", open)
	}
	if recorded[0].Chosen != "vercel/deepseek-flash-max" {
		t.Fatalf("chosen = %q", recorded[0].Chosen)
	}
}

type ChoiceAuditView struct {
	eligible bool
	skip     string
	price    *SelectionPriceAudit
}

// A cheaper first provider that fails still falls back to the next priced
// choice; the selected order was price-derived, not configured order.
func TestGatewayPriceSelectionFallsBackInPriceOrder(t *testing.T) {
	fixture := newRouterFixture(t)
	var failingOpenCalls atomic.Int32
	failingOpen := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		failingOpenCalls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(failingOpen.Close)
	doc := strings.Replace(testConfigJSON, `"selection": "preferred"`, `"selection": "price"`, 1)
	doc = strings.Replace(doc, "https://ai-gateway.vercel.sh/v1", fixture.vercelURL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", failingOpen.URL, 1)
	cfg := mustParse(t, doc)
	source := &recordingPriceSource{prices: map[string]Price{
		fixture.vercelURL: {InputPerMillion: 3, OutputPerMillion: 15},
		failingOpen.URL:   {InputPerMillion: 0.25, OutputPerMillion: 8},
	}}
	observer, audits := collectSelectionAudits(nil)
	router := NewRouter(cfg, WithPriceSource(source), WithObserver(observer))

	execution, err := router.Execute(context.Background(), "orchestrator", fixture.request())
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if execution.Meta.Provider != "vercel" || execution.Meta.Attempts != 2 || !execution.Meta.Fallback {
		t.Fatalf("meta = %#v; want fallback vercel after openrouter on attempt 2", execution.Meta)
	}
	if failingOpenCalls.Load() != 1 || fixture.vercel.count() != 1 {
		t.Fatalf("upstream calls = failingOpen:%d vercel:%d; want 1/1", failingOpenCalls.Load(), fixture.vercel.count())
	}
	recorded := audits()
	if len(recorded) != 1 || recorded[0].Chosen != "openrouter/deepseek-flash-max" {
		t.Fatalf("audits = %#v; the sticky price-selected order should start openrouter", recorded)
	}
}

// Non-price selections are audited too, with their weighted order and without
// fabricated prices.
func TestPreferredSelectionIsAuditedWithoutPrices(t *testing.T) {
	fixture := newRouterFixture(t)
	observer, audits := collectSelectionAudits(nil)
	router := NewRouter(fixture.cfg, WithObserver(observer))
	execution, err := router.Execute(context.Background(), "orchestrator", fixture.request())
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if execution.Meta.Provider != "vercel" {
		t.Fatalf("provider = %q; want vercel", execution.Meta.Provider)
	}
	recorded := audits()
	if len(recorded) != 1 {
		t.Fatalf("audits = %d; want one", len(recorded))
	}
	audit := recorded[0]
	if audit.Selection != "preferred" || audit.Chosen != "vercel/deepseek-flash-max" ||
		audit.PriceLookup != "" || len(audit.RankingCriteria) != 1 || audit.RankingCriteria[0] != "configured_order" {
		t.Fatalf("audit = %#v", audit)
	}
	for _, choice := range audit.Choices {
		if choice.Price != nil {
			t.Fatalf("preferred choice carries a price: %#v", choice)
		}
	}
}

// The resolver's own selection emits the same audit record shape when an
// observer is attached, and reads the same current prices.
func TestResolveChoiceEmitsPriceSelectionAudit(t *testing.T) {
	fixture := newRouterFixture(t)
	cfg := priceSelectionConfig(t, fixture)
	observedAt := time.Date(2026, 12, 28, 2, 20, 0, 0, time.UTC)
	source := &recordingPriceSource{prices: map[string]Price{
		fixture.vercelURL: {InputPerMillion: 3, OutputPerMillion: 15, ObservedAt: observedAt},
		fixture.openURL:   {InputPerMillion: 0.25, OutputPerMillion: 8, ObservedAt: observedAt},
	}}
	observer, audits := collectSelectionAudits(nil)
	choice, _, err := NewRouter(cfg, WithPriceSource(source), WithObserver(observer)).ResolveChoice("orchestrator")
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if choice.Provider != "openrouter" {
		t.Fatalf("choice = %s", choice.Label())
	}
	recorded := audits()
	if len(recorded) != 1 {
		t.Fatalf("audits = %d; want one", len(recorded))
	}
	audit := recorded[0]
	if audit.Source != selectionSourceResolveChoice || audit.Chosen != "openrouter/deepseek-flash-max" ||
		audit.PriceLookup != SelectionPriceLookupPerformed {
		t.Fatalf("audit = %#v", audit)
	}
	if len(audit.Choices) != 2 || audit.Choices[1].Price == nil ||
		audit.Choices[1].Price.InputPerMillion != 0.25 {
		t.Fatalf("audit choices = %#v", audit.Choices)
	}
}
