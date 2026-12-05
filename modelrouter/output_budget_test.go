// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import "testing"

func effortProfile() ResolvedProfile {
	return ResolvedProfile{Profile: "p", Parameters: map[string]any{"reasoning": map[string]any{"effort": "xhigh"}}}
}

// A budget below the floor cannot hold a reasoning turn plus an answer, so it is
// raised TO the floor. The client sends 8,192 on every turn; two live turns were
// cut at exactly that many output tokens.
func TestReasoningFloorRaisesEveryBudgetBelowIt(t *testing.T) {
	for _, tc := range []struct {
		sent float64
		want int64
	}{
		{512, int64(reasoningOutputFloor)},
		{40000, int64(reasoningOutputFloor)},
		{float64(runtimeDefaultOutputBudget), int64(MaxOutputBudget)},
		{float64(MaxOutputBudget), int64(MaxOutputBudget)},
	} {
		payload := map[string]any{"max_tokens": tc.sent}
		enforceReasoningOutputFloor(effortProfile(), payload)
		got, _ := numericTokenBudget(payload["max_tokens"])
		if got != tc.want {
			t.Fatalf("sent %v: upstream %v, want %v", tc.sent, got, tc.want)
		}
	}
}

func TestOutputCeilingClampsButNeverRaises(t *testing.T) {
	for _, tc := range []struct{ sent, want float64 }{
		{512, 512},
		{float64(MaxOutputBudget), float64(MaxOutputBudget)},
		{128000, float64(MaxOutputBudget)},
		{256000, float64(MaxOutputBudget)},
	} {
		payload := map[string]any{"max_completion_tokens": tc.sent}
		enforceOutputCeiling(payload)
		if got := payload["max_completion_tokens"]; got != tc.want {
			t.Fatalf("sent %v: upstream %v, want %v", tc.sent, got, tc.want)
		}
	}
	// No field present: nothing invented.
	payload := map[string]any{}
	enforceOutputCeiling(payload)
	if _, present := payload["max_completion_tokens"]; present {
		t.Fatal("the ceiling invented a field the caller did not send")
	}
}

func TestCeilingBoundsAnOversizedRequestEndToEnd(t *testing.T) {
	// The production shape: an effort profile asking for more than the ceiling
	// must reach the provider clamped, not at the requested size.
	payload := map[string]any{"max_tokens": float64(128000)}
	enforceReasoningOutputFloor(effortProfile(), payload)
	enforceOutputCeiling(payload)
	if got := payload["max_tokens"]; got != float64(MaxOutputBudget) {
		t.Fatalf("upstream budget = %v, want %d", got, MaxOutputBudget)
	}
}
