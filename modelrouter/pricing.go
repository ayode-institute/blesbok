// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Price is one model's published price at one provider, in USD per million
// tokens. The foundation reports per-token strings; a per-million figure is what
// an operator compares, so the conversion happens once, here, and the rest of
// the package never multiplies by a million.
type Price struct {
	InputPerMillion  float64
	OutputPerMillion float64
	// ObservedAt is when the provider catalog was read. The HTTP catalog sets
	// it per read; synthetic PriceSources may leave it zero.
	ObservedAt time.Time
}

// PriceSource answers a provider's CURRENT published price for one model id.
//
// It takes the provider rather than a provider name because the catalog lives at
// the same host that serves inference: `<base_url>/models`. A provider whose
// catalog answers in a shape this package does not know is an error, never a
// zero price — a missing price that reads as $0.00 would make the cheapest
// provider the one nobody could price.
type PriceSource interface {
	Price(ctx context.Context, provider ProviderConfig, modelID string) (Price, error)
}

// HTTPPriceCatalog reads the provider's own model catalog on each call.
//
// There is deliberately no cache yet: `price` selection is new, and a stale
// price is indistinguishable from a current one once it is cached. When caching
// arrives it belongs here, behind this interface, so the selection path keeps
// asking "what is the price" and never "when was it measured".
type HTTPPriceCatalog struct {
	// Client is the HTTP client used for catalog reads. A zero value uses a
	// client bounded to CatalogTimeout so a slow catalog cannot hold selection
	// open for the whole launch budget.
	Client *http.Client
}

// CatalogTimeout bounds one catalog read.
const CatalogTimeout = 10 * time.Second

// NewPriceCatalog returns the default catalog reader.
func NewPriceCatalog() *HTTPPriceCatalog { return &HTTPPriceCatalog{} }

func (c *HTTPPriceCatalog) client() *http.Client {
	if c != nil && c.Client != nil {
		return c.Client
	}
	return &http.Client{Timeout: CatalogTimeout}
}

// Price reads `<base_url>/models` and returns the named model's price.
func (c *HTTPPriceCatalog) Price(ctx context.Context, provider ProviderConfig, modelID string) (Price, error) {
	if strings.TrimSpace(provider.BaseURL) == "" {
		return Price{}, refuse("provider %q has no base_url, so its catalog cannot be read", provider.APIKeyEnv)
	}
	if strings.TrimSpace(modelID) == "" {
		return Price{}, refuse("no model id to price")
	}
	endpoint := strings.TrimRight(provider.BaseURL, "/") + "/models"
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return Price{}, refuse("price catalog request for %s: %v", endpoint, err)
	}
	response, err := c.client().Do(request)
	if err != nil {
		return Price{}, refuse("price catalog %s: %v", endpoint, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 16<<20))
	if err != nil {
		return Price{}, refuse("price catalog %s: read: %v", endpoint, err)
	}
	if response.StatusCode != http.StatusOK {
		return Price{}, refuse("price catalog %s: status %d", endpoint, response.StatusCode)
	}
	price, err := priceFromCatalog(body, modelID)
	if err != nil {
		return Price{}, err
	}
	price.ObservedAt = time.Now().UTC()
	return price, nil
}

// catalogDocument is the shape both the OpenRouter and the AI Gateway catalogs
// publish: a list of models, each with a pricing object whose keys differ
// (`prompt`/`completion` versus `input`/`output`) and whose numbers arrive as
// strings. Both spellings are read, so one reader serves both hosts.
type catalogDocument struct {
	Data []struct {
		ID      string `json:"id"`
		Pricing struct {
			Prompt     flexibleNumber `json:"prompt"`
			Completion flexibleNumber `json:"completion"`
			Input      flexibleNumber `json:"input"`
			Output     flexibleNumber `json:"output"`
		} `json:"pricing"`
	} `json:"data"`
}

// flexibleNumber accepts a JSON string or number, because the two catalogs
// disagree about which one a price is.
type flexibleNumber float64

func (n *flexibleNumber) UnmarshalJSON(data []byte) error {
	text := strings.Trim(strings.TrimSpace(string(data)), `"`)
	if text == "" || text == "null" {
		*n = 0
		return nil
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return fmt.Errorf("price %q is not a number", text)
	}
	*n = flexibleNumber(value)
	return nil
}

// priceFromCatalog extracts one model's price from a catalog document.
func priceFromCatalog(body []byte, modelID string) (Price, error) {
	var document catalogDocument
	if err := json.Unmarshal(body, &document); err != nil {
		return Price{}, refuse("price catalog is not readable: %v", err)
	}
	for _, entry := range document.Data {
		if entry.ID != modelID {
			continue
		}
		input, output := entry.Pricing.Prompt, entry.Pricing.Completion
		if input == 0 && output == 0 {
			input, output = entry.Pricing.Input, entry.Pricing.Output
		}
		if input == 0 && output == 0 {
			return Price{}, refuse("catalog lists %s with no price", modelID)
		}
		// The catalogs publish USD per token; the operator compares per million.
		return Price{
			InputPerMillion:  float64(input) * 1e6,
			OutputPerMillion: float64(output) * 1e6,
		}, nil
	}
	return Price{}, refuse("catalog does not list model %s", modelID)
}
