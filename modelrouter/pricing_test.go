// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The two catalogs publish the same fact in different spellings and as strings,
// so one reader has to accept both or half the fleet cannot be priced.
func TestPriceReadsBothCatalogShapes(t *testing.T) {
	cases := map[string]struct {
		body string
		want Price
	}{
		"openrouter prompt/completion as strings": {
			body: `{"data":[{"id":"vendor/alpha","pricing":{"prompt":"0.00000025","completion":"0.0000081"}}]}`,
			want: Price{InputPerMillion: 0.25, OutputPerMillion: 8.1},
		},
		"gateway input/output as strings": {
			body: `{"data":[{"id":"vendor/alpha","pricing":{"input":"0.000001","output":"0.000003"}}]}`,
			want: Price{InputPerMillion: 1, OutputPerMillion: 3},
		},
		"numbers rather than strings": {
			body: `{"data":[{"id":"vendor/alpha","pricing":{"input":0.0000001,"output":0.0000002}}]}`,
			want: Price{InputPerMillion: 0.1, OutputPerMillion: 0.2},
		},
	}
	for label, tc := range cases {
		t.Run(label, func(t *testing.T) {
			got, err := priceFromCatalog([]byte(tc.body), "vendor/alpha")
			if err != nil {
				t.Fatalf("price: %v", err)
			}
			// Per-token strings become per-million floats, so compare with a
			// tolerance rather than by bit pattern.
			if nearEqual(got.InputPerMillion, tc.want.InputPerMillion) == false ||
				nearEqual(got.OutputPerMillion, tc.want.OutputPerMillion) == false {
				t.Fatalf("price = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// A model the catalog does not list, or lists without a price, must be an error:
// a zero would read as "free" and win every comparison.
func TestPriceRefusesWhatItCannotRead(t *testing.T) {
	if _, err := priceFromCatalog([]byte(`{"data":[]}`), "vendor/alpha"); err == nil {
		t.Fatal("an unlisted model was priced")
	}
	if _, err := priceFromCatalog([]byte(`{"data":[{"id":"vendor/alpha","pricing":{}}]}`), "vendor/alpha"); err == nil {
		t.Fatal("a model with no price was priced as zero")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusBadGateway)
	}))
	defer server.Close()
	catalog := &HTTPPriceCatalog{Client: server.Client()}
	if _, err := catalog.Price(context.Background(), ProviderConfig{BaseURL: server.URL}, "vendor/alpha"); err == nil {
		t.Fatal("a failing catalog was read as a price")
	}
}

// The reader asks the provider's own host: <base_url>/models.
func TestPriceReadsTheProvidersOwnCatalog(t *testing.T) {
	var path string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		_, _ = w.Write([]byte(`{"data":[{"id":"vendor/alpha","pricing":{"prompt":"0.0000005","completion":"0.000001"}}]}`))
	}))
	defer server.Close()
	catalog := &HTTPPriceCatalog{Client: server.Client()}
	price, err := catalog.Price(context.Background(), ProviderConfig{BaseURL: server.URL + "/v1"}, "vendor/alpha")
	if err != nil {
		t.Fatalf("price: %v", err)
	}
	if path != "/v1/models" {
		t.Fatalf("catalog path = %q, want /v1/models", path)
	}
	if price.InputPerMillion != 0.5 || price.OutputPerMillion != 1 {
		t.Fatalf("price = %+v", price)
	}
	if price.ObservedAt.IsZero() {
		t.Fatal("HTTP catalog read did not stamp its observation time")
	}
}

// stubPrices answers from a table keyed by provider base URL, so the selection
// test never reaches the network.
type stubPrices map[string]Price

func (s stubPrices) Price(_ context.Context, provider ProviderConfig, _ string) (Price, error) {
	price, ok := s[provider.BaseURL]
	if !ok {
		return Price{}, errors.New("no catalog for " + provider.BaseURL)
	}
	return price, nil
}

// `price` picks the cheaper eligible provider, and it is not the `random` mode:
// the same call repeated must give the same answer.
func TestPriceSelectionPicksTheCheapestProvider(t *testing.T) {
	fixture := newRouterFixture(t)
	doc := strings.Replace(testConfigJSON, `"selection": "preferred"`, `"selection": "price"`, 1)
	doc = strings.Replace(doc, "https://ai-gateway.vercel.sh/v1", fixture.vercelURL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", fixture.openURL, 1)
	cfg := mustParse(t, doc)

	cheaperOpen := stubPrices{
		fixture.vercelURL: {InputPerMillion: 3, OutputPerMillion: 15},
		fixture.openURL:   {InputPerMillion: 0.25, OutputPerMillion: 8},
	}
	for seed := int64(0); seed < 5; seed++ {
		choice, skipped, err := NewRouter(cfg, WithPriceSource(cheaperOpen), WithRandSource(seed)).ResolveChoice("orchestrator")
		if err != nil || len(skipped) != 0 {
			t.Fatalf("price resolve: %v %#v", err, skipped)
		}
		if choice.Provider != "openrouter" {
			t.Fatalf("price chose %s, want the cheaper openrouter", choice.Label())
		}
	}

	cheaperVercel := stubPrices{
		fixture.vercelURL: {InputPerMillion: 0.1, OutputPerMillion: 0.5},
		fixture.openURL:   {InputPerMillion: 0.25, OutputPerMillion: 8},
	}
	choice, _, err := NewRouter(cfg, WithPriceSource(cheaperVercel)).ResolveChoice("orchestrator")
	if err != nil {
		t.Fatalf("price resolve: %v", err)
	}
	if choice.Provider != "vercel" {
		t.Fatalf("price chose %s, want the cheaper vercel", choice.Label())
	}

	// A price that cannot be read is an ERROR: falling back would silently buy
	// from a provider whose price is unknown, which is not what the mode says.
	partial := stubPrices{fixture.vercelURL: {InputPerMillion: 1}}
	if _, _, err := NewRouter(cfg, WithPriceSource(partial)).ResolveChoice("orchestrator"); err == nil {
		t.Fatal("an unpriceable provider was skipped instead of refused")
	} else if !strings.Contains(err.Error(), "price selection") {
		t.Fatalf("error does not name the mode: %v", err)
	}
}

// A single eligible choice needs no catalog read at all.
func TestPriceSelectionSkipsTheCatalogWhenOneChoiceIsEligible(t *testing.T) {
	fixture := newRouterFixture(t)
	doc := strings.Replace(testConfigJSON, `"selection": "preferred"`, `"selection": "price"`, 1)
	doc = strings.Replace(doc, "https://ai-gateway.vercel.sh/v1", fixture.vercelURL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", fixture.openURL, 1)
	cfg := mustParse(t, doc)
	failing := stubPrices{} // every read fails
	router := NewRouter(cfg, WithPriceSource(failing), WithCooldownLookup(func(profile ResolvedProfile) (string, bool) {
		return "cooling", profile.Provider == "openrouter"
	}))
	choice, _, err := router.ResolveChoice("orchestrator")
	if err != nil {
		t.Fatalf("one eligible choice should not need a price: %v", err)
	}
	if choice.Provider != "vercel" {
		t.Fatalf("choice = %s", choice.Label())
	}
}

// nearEqual compares two per-million prices within a rounding error.
// (`close` would shadow the builtin and break every channel close in the package.)
func nearEqual(got, want float64) bool { return math.Abs(got-want) < 1e-9 }
