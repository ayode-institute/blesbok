// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"errors"
	"net/http"
	"testing"
)

// pinnedProfile builds a candidate with the resolved facts a pin is compared against.
func pinnedProfile(provider, model, effort string) ResolvedProfile {
	return ResolvedProfile{
		Agent:    "change-reviewer",
		Provider: provider,
		Profile:  "claude-haiku-high",
		ModelID:  model,
		Parameters: map[string]any{
			"reasoning": map[string]any{"effort": effort},
		},
	}
}

// A pin must land on the recorded provider even when another provider comes first in
// the routing order — that ordering is exactly what sent a recorded openrouter body to
// vercel and got it rejected.
func TestRoutePinSelectsTheRecordedProvider(t *testing.T) {
	ordered := []ResolvedProfile{
		pinnedProfile("vercel", "anthropic/claude-haiku-5.5", "high"),
		pinnedProfile("openrouter", "anthropic/claude-haiku-5.5", "high"),
	}
	kept, err := applyRoutePin(RoutePin{Provider: "openrouter"}, ordered, nil)
	if err != nil {
		t.Fatalf("refused a configured provider: %v", err)
	}
	if len(kept) != 1 || kept[0].Provider != "openrouter" {
		t.Fatalf("kept = %+v; want only openrouter", kept)
	}
}

// A provider the roster is skipping right now is UNAVAILABLE, not a mismatch: the
// caller must not be told to change the model when the real problem is a cooldown or a
// missing credential.
func TestRoutePinReportsAnUnavailableProvider(t *testing.T) {
	ordered := []ResolvedProfile{pinnedProfile("vercel", "anthropic/claude-haiku-5.5", "high")}
	skipped := []SkippedChoice{{Provider: "openrouter", Reason: "cooling down until 2026-12-02T05:00:00Z"}}
	_, err := applyRoutePin(RoutePin{Provider: "openrouter"}, ordered, skipped)
	var pinned *PinError
	if !errors.As(err, &pinned) || pinned.Code != "pin_unavailable" {
		t.Fatalf("err = %v; want pin_unavailable", err)
	}
}

// A provider the agent does not configure at all is also unavailable, and must not be
// reported as a mismatch.
func TestRoutePinReportsAnUnconfiguredProvider(t *testing.T) {
	ordered := []ResolvedProfile{pinnedProfile("vercel", "anthropic/claude-haiku-5.5", "high")}
	_, err := applyRoutePin(RoutePin{Provider: "openrouter"}, ordered, nil)
	var pinned *PinError
	if !errors.As(err, &pinned) || pinned.Code != "pin_unavailable" {
		t.Fatalf("err = %v; want pin_unavailable", err)
	}
}

// Same provider, different model or effort, is a MISMATCH: the route exists, the
// resolved facts do not agree with what was recorded.
func TestRoutePinReportsAMismatchOnModelOrEffort(t *testing.T) {
	for name, pin := range map[string]RoutePin{
		"model":  {Provider: "vercel", Model: "anthropic/claude-sonnet"},
		"effort": {Provider: "vercel", Effort: "low"},
	} {
		ordered := []ResolvedProfile{pinnedProfile("vercel", "anthropic/claude-haiku-5.5", "high")}
		_, err := applyRoutePin(pin, ordered, nil)
		var pinned *PinError
		if !errors.As(err, &pinned) || pinned.Code != "pin_mismatch" {
			t.Fatalf("%s: err = %v; want pin_mismatch", name, err)
		}
	}
}

// With no provider pinned, a model/effort pin that matches nothing is still a
// mismatch — there is no provider to call unavailable.
func TestRoutePinWithoutAProviderReportsAMismatch(t *testing.T) {
	ordered := []ResolvedProfile{pinnedProfile("vercel", "anthropic/claude-haiku-5.5", "high")}
	_, err := applyRoutePin(RoutePin{Effort: "low"}, ordered, nil)
	var pinned *PinError
	if !errors.As(err, &pinned) || pinned.Code != "pin_mismatch" {
		t.Fatalf("err = %v; want pin_mismatch", err)
	}
}

// An unconstrained pin keeps every candidate: the feature is opt-in.
func TestRoutePinAbsentKeepsEveryCandidate(t *testing.T) {
	ordered := []ResolvedProfile{
		pinnedProfile("vercel", "anthropic/claude-haiku-5.5", "high"),
		pinnedProfile("openrouter", "anthropic/claude-haiku-5.5", "high"),
	}
	kept, err := applyRoutePin(RoutePin{}, ordered, nil)
	if err != nil || len(kept) != len(ordered) {
		t.Fatalf("kept = %d (%v); want all %d", len(kept), err, len(ordered))
	}
}

// The pin travels in headers, so the recorded body stays byte-identical for replay.
func TestRoutePinFromHeaders(t *testing.T) {
	header := http.Header{}
	header.Set("X-Modelrouter-Pin-Provider", " openrouter ")
	header.Set("X-Modelrouter-Pin-Model", "anthropic/claude-haiku-5.5")
	header.Set("X-Modelrouter-Pin-Effort", "high")
	pin := routePinFromHeaders(header)
	if pin.Provider != "openrouter" || pin.Model != "anthropic/claude-haiku-5.5" || pin.Effort != "high" {
		t.Fatalf("pin = %+v", pin)
	}
	if routePinFromHeaders(http.Header{}).Empty() != true {
		t.Fatal("an absent pin is not empty")
	}
}

// A pin that names the model but not the provider must not fall back between the
// providers that serve it: the ordered-candidate walk would otherwise pick whichever
// came first, which is exactly the cross-provider fallback a pinned call forbids.
func TestAmbiguousPartialPinIsRefused(t *testing.T) {
	ordered := []ResolvedProfile{
		pinnedProfile("vercel", "anthropic/claude-haiku-5.5", "high"),
		pinnedProfile("openrouter", "anthropic/claude-haiku-5.5", "high"),
	}
	_, err := applyRoutePin(RoutePin{Model: "anthropic/claude-haiku-5.5", Effort: "high"}, ordered, nil)
	var pinErr *PinError
	if !errors.As(err, &pinErr) || pinErr.Code != "pin_mismatch" {
		t.Fatalf("err = %v; want pin_mismatch for a pin that cannot choose between providers", err)
	}
	// The same pin is still usable where only one provider serves that model.
	kept, err := applyRoutePin(RoutePin{Model: "anthropic/claude-haiku-5.5", Effort: "high"}, ordered[:1], nil)
	if err != nil || len(kept) != 1 || kept[0].Provider != "vercel" {
		t.Fatalf("kept = %+v, err = %v; want the single matching profile", kept, err)
	}
}
