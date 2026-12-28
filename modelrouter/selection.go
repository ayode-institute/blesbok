// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"sort"
	"time"
)

// Selection audit provenance. The gateway's sticky order and the resolver both
// emit the same record shape, and the source says which decision produced it.
const (
	selectionSourceGateway       = "gateway"
	selectionSourceResolveChoice = "resolve-choice"
)

// Price lookup states recorded on a selection audit.
const (
	SelectionPriceLookupPerformed = "performed"
	SelectionPriceLookupSkipped   = "skipped: fewer than two eligible choices"
)

// SelectionAudit is the durable explanation of one role-selection decision.
// It records every configured choice, the eligibility that filtered it, the
// current prices read for a `price` role, the ranking criteria, and which
// candidate the actual call site chose. It is emitted once for a gateway's
// sticky selection and once per ResolveChoice call when an observer is
// installed, so an operator can reconstruct why a provider was chosen after
// the fact without guessing from configuration order.
type SelectionAudit struct {
	Role            string                 `json:"role"`
	Selection       string                 `json:"selection"`
	Source          string                 `json:"source"`
	RequestID       string                 `json:"request_id,omitempty"`
	Chosen          string                 `json:"chosen,omitempty"`
	ChosenProvider  string                 `json:"chosen_provider,omitempty"`
	ChosenProfile   string                 `json:"chosen_profile,omitempty"`
	ChosenModel     string                 `json:"chosen_model,omitempty"`
	ChosenEffort    string                 `json:"chosen_effort,omitempty"`
	Reason          string                 `json:"reason"`
	RankingCriteria []string               `json:"ranking_criteria"`
	PriceLookup     string                 `json:"price_lookup,omitempty"`
	Choices         []SelectionChoiceAudit `json:"choices"`
}

// SelectionChoiceAudit is one configured choice considered by a selection.
// Rank is the 1-based position among eligible choices in the effective order;
// ineligible choices carry skip_reason instead. Price is present for price-mode
// choices whose current provider catalog was read.
type SelectionChoiceAudit struct {
	Provider           string               `json:"provider"`
	Profile            string               `json:"profile"`
	Model              string               `json:"model"`
	Effort             string               `json:"effort,omitempty"`
	ConfiguredPosition int                  `json:"configured_position"`
	Eligible           bool                 `json:"eligible"`
	Rank               int                  `json:"rank,omitempty"`
	Selected           bool                 `json:"selected"`
	SkipReason         string               `json:"skip_reason,omitempty"`
	Price              *SelectionPriceAudit `json:"price,omitempty"`
}

// SelectionPriceAudit is one provider's current published price for a model,
// in USD per million tokens. ObservedAt is the catalog read time when the
// active PriceSource supplies one (the HTTP catalog does).
type SelectionPriceAudit struct {
	InputPerMillion  float64 `json:"input_per_million"`
	OutputPerMillion float64 `json:"output_per_million"`
	ObservedAt       string  `json:"observed_at,omitempty"`
}

// buildSelectionAudit constructs the durable selection record from the
// configured choices, the effective eligible order, the skipped reasons and
// any catalog prices read during selection.
func buildSelectionAudit(
	role, source string,
	agentConfig AgentConfig,
	configured, orderedEligible []ResolvedProfile,
	skipped []SkippedChoice,
	prices map[string]Price,
	priceLookup, requestID string,
) SelectionAudit {
	ranks := make(map[string]int, len(orderedEligible))
	for index, profile := range orderedEligible {
		ranks[profile.Label()] = index + 1
	}
	skipReasons := make(map[string]string, len(skipped))
	for _, entry := range skipped {
		skipReasons[entry.Provider+"/"+entry.Profile] = entry.Reason
	}

	audit := SelectionAudit{
		Role:            role,
		Selection:       agentConfig.Selection,
		Source:          source,
		RequestID:       requestID,
		PriceLookup:     priceLookup,
		RankingCriteria: []string{"configured_order"},
		Reason:          "first eligible choice in configured order",
	}
	switch agentConfig.Selection {
	case "price":
		if priceLookup == SelectionPriceLookupPerformed {
			audit.RankingCriteria = []string{"input_per_million", "output_per_million", "configured_order"}
			audit.Reason = "lowest current input price per million, then output price per million, then configured order"
		} else {
			audit.Reason = "fewer than two eligible choices; provider catalog price lookup skipped and configured order used"
		}
	case "random":
		audit.RankingCriteria = []string{"shuffled_order", "configured_order"}
		audit.Reason = "shuffled order; first eligible choice in the shuffled order"
	}
	if len(orderedEligible) > 0 {
		chosen := orderedEligible[0]
		audit.Chosen = chosen.Label()
		audit.ChosenProvider = chosen.Provider
		audit.ChosenProfile = chosen.Profile
		audit.ChosenModel = chosen.ModelID
		audit.ChosenEffort = chosen.Effort()
	}

	audit.Choices = make([]SelectionChoiceAudit, 0, len(configured))
	for index, profile := range configured {
		label := profile.Label()
		choice := SelectionChoiceAudit{
			Provider:           profile.Provider,
			Profile:            profile.Profile,
			Model:              profile.ModelID,
			Effort:             profile.Effort(),
			ConfiguredPosition: index + 1,
		}
		if rank, ok := ranks[label]; ok {
			choice.Eligible = true
			choice.Rank = rank
		} else if reason := skipReasons[label]; reason != "" {
			choice.SkipReason = reason
		}
		if price, ok := prices[label]; ok {
			recorded := &SelectionPriceAudit{
				InputPerMillion:  price.InputPerMillion,
				OutputPerMillion: price.OutputPerMillion,
			}
			if !price.ObservedAt.IsZero() {
				recorded.ObservedAt = price.ObservedAt.UTC().Format(time.RFC3339Nano)
			}
			choice.Price = recorded
		}
		choice.Selected = label == audit.Chosen
		audit.Choices = append(audit.Choices, choice)
	}
	return audit
}

type pricedProfile struct {
	profile ResolvedProfile
	price   Price
}

// priceEligible reads each eligible provider's CURRENT published price and
// returns the choices ordered cheapest first: input per million, then output
// per million, then the configured order for a tie.
func (r *Router) priceEligible(ctx context.Context, eligible []ResolvedProfile) ([]pricedProfile, map[string]Price, error) {
	rows := make([]pricedProfile, 0, len(eligible))
	prices := make(map[string]Price, len(eligible))
	for _, profile := range eligible {
		provider, ok := r.cfg.Providers[profile.Provider]
		if !ok {
			return nil, nil, refuse("price selection: provider %q is not configured", profile.Provider)
		}
		price, err := r.prices.Price(ctx, provider, profile.ModelID)
		if err != nil {
			return nil, nil, refuse("price selection for role %q: %v", profile.Agent, err)
		}
		rows = append(rows, pricedProfile{profile: profile, price: price})
		prices[profile.Label()] = price
	}
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].price.InputPerMillion != rows[j].price.InputPerMillion {
			return rows[i].price.InputPerMillion < rows[j].price.InputPerMillion
		}
		return rows[i].price.OutputPerMillion < rows[j].price.OutputPerMillion
	})
	return rows, prices, nil
}

func pricedProfiles(rows []pricedProfile) []ResolvedProfile {
	ordered := make([]ResolvedProfile, len(rows))
	for index, row := range rows {
		ordered[index] = row.profile
	}
	return ordered
}
