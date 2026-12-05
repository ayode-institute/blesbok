// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"fmt"
	"net/http"
	"strings"
)

// RoutePin constrains a call to the route an earlier attempt actually used.
//
// A replay that silently lands somewhere else is not a replay. The recorded BODY
// pins none of this: its `model` is the caller-facing profile label, the provider is
// chosen at routing time, and effort is merged into the upstream parameters at send
// time. So the caller names the route explicitly and the router REFUSES rather than
// falling back — which is exactly what went wrong when a body openrouter had accepted
// was replayed onto vercel and rejected 400 three times.
//
// Each field is optional and independent; an empty field is unconstrained.
type RoutePin struct {
	Provider string
	Model    string
	Effort   string
}

// Empty reports whether this pin constrains nothing.
func (p RoutePin) Empty() bool {
	return p.Provider == "" && p.Model == "" && p.Effort == ""
}

// matches reports whether a candidate profile satisfies every constrained field.
func (p RoutePin) matches(profile ResolvedProfile) bool {
	if p.Provider != "" && profile.Provider != p.Provider {
		return false
	}
	if p.Model != "" && profile.ModelID != p.Model {
		return false
	}
	if p.Effort != "" && profile.Effort() != p.Effort {
		return false
	}
	return true
}

type routePinContextKey struct{}

// WithRoutePin attaches a pin to one call. The context carries it so the pin needs no
// new routing parameter and cannot be dropped by an intermediary that re-derives the
// arguments.
func WithRoutePin(ctx context.Context, pin RoutePin) context.Context {
	if pin.Empty() {
		return ctx
	}
	return context.WithValue(ctx, routePinContextKey{}, pin)
}

// RoutePinFromContext reports the pin for this call, if one was set.
func RoutePinFromContext(ctx context.Context) (RoutePin, bool) {
	pin, ok := ctx.Value(routePinContextKey{}).(RoutePin)
	return pin, ok && !pin.Empty()
}

// routePinFromHeaders reads the pin a caller supplied. Headers rather than body
// fields on purpose: the recorded body must stay byte-identical for a replay to be a
// replay.
func routePinFromHeaders(header http.Header) RoutePin {
	return RoutePin{
		Provider: strings.TrimSpace(header.Get("X-Modelrouter-Pin-Provider")),
		Model:    strings.TrimSpace(header.Get("X-Modelrouter-Pin-Model")),
		Effort:   strings.TrimSpace(header.Get("X-Modelrouter-Pin-Effort")),
	}
}

// PinError is a call REFUSED because the requested route could not be honoured. It is
// never a fallback: the caller asked for one route, and the answer says it is not
// available rather than quietly using another.
type PinError struct {
	// Code is "pin_unavailable" when the roster cannot offer the pinned provider at
	// all right now, and "pin_mismatch" when it offers that provider under a
	// different model or effort.
	Code   string
	Detail string
}

// Error renders the pin refusal code and its detail.
func (e *PinError) Error() string { return e.Code + ": " + e.Detail }

// applyRoutePin narrows the ordered candidates to the pinned route, or refuses.
//
// The refusal's CODE is decided by WHY nothing matched: a provider the roster does
// not offer (or is skipping for a reason such as cooldown or a missing credential) is
// UNAVAILABLE, while a provider that is offered with a different model or effort is a
// MISMATCH. Collapsing the two would tell a caller to fix the wrong thing.
func applyRoutePin(pin RoutePin, ordered []ResolvedProfile, skipped []SkippedChoice) ([]ResolvedProfile, error) {
	kept := make([]ResolvedProfile, 0, len(ordered))
	for _, profile := range ordered {
		if pin.matches(profile) {
			kept = append(kept, profile)
		}
	}
	if len(kept) > 1 && !pin.Empty() && pin.Provider == "" {
		// A partial pin that names the model and effort but not the provider used to keep
		// every provider serving that model, and the ordered-candidate walk then fell back
		// between them — which is the one thing a pinned call must never do. An ambiguous
		// pin is REFUSED, not resolved by ordering: silently choosing would be exactly the
		// cross-provider fallback the pin exists to prevent.
		providers := make([]string, 0, len(kept))
		seen := map[string]bool{}
		for _, profile := range kept {
			if !seen[profile.Provider] {
				seen[profile.Provider] = true
				providers = append(providers, profile.Provider)
			}
		}
		if len(providers) > 1 {
			return nil, &PinError{
				Code: "pin_mismatch",
				Detail: fmt.Sprintf("pinned model %q with effort %q is offered by more than one provider (%s); a partial pin cannot choose between them",
					pin.Model, pin.Effort, strings.Join(providers, ", ")),
			}
		}
	}
	if len(kept) > 0 {
		return kept, nil
	}
	if pin.Provider != "" {
		for _, choice := range skipped {
			if choice.Provider == pin.Provider {
				return nil, &PinError{
					Code:   "pin_unavailable",
					Detail: fmt.Sprintf("pinned provider %q is not usable right now (%s)", pin.Provider, choice.Reason),
				}
			}
		}
		for _, profile := range ordered {
			if profile.Provider == pin.Provider {
				return nil, &PinError{
					Code: "pin_mismatch",
					Detail: fmt.Sprintf("pinned provider %q is offered as model %s with effort %q",
						pin.Provider, profile.ModelID, profile.Effort()),
				}
			}
		}
		return nil, &PinError{
			Code:   "pin_unavailable",
			Detail: fmt.Sprintf("pinned provider %q is not configured for this agent", pin.Provider),
		}
	}
	return nil, &PinError{
		Code:   "pin_mismatch",
		Detail: "no candidate matches the pinned model and effort",
	}
}
