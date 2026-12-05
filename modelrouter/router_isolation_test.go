// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import "testing"

func TestRouterInstancesKeepIndependentRoleProfiles(t *testing.T) {
	t.Setenv("ISOLATION_KEY_A", "fixture-a")
	t.Setenv("ISOLATION_KEY_B", "fixture-b")
	first := mustParse(t, `{
	  "providers": {"a": {"api": "chat-completions", "base_url": "https://a.example/v1", "api_key_env": "ISOLATION_KEY_A",
	    "models": {"m": {"id": "model-a", "context_window_tokens": 4096}}}},
	  "agents": {"reviewer": {"selection": "preferred", "choices": [{"provider": "a", "model": "m"}]}}
	}`)
	second := mustParse(t, `{
	  "providers": {"b": {"api": "chat-completions", "base_url": "https://b.example/v1", "api_key_env": "ISOLATION_KEY_B",
	    "models": {"m": {"id": "model-b", "context_window_tokens": 8192}}}},
	  "agents": {"reviewer": {"selection": "preferred", "choices": [{"provider": "b", "model": "m"}]}}
	}`)
	firstProfiles, _, err := NewRouter(first).Order("reviewer")
	if err != nil || len(firstProfiles) != 1 {
		t.Fatalf("first order: %#v %v", firstProfiles, err)
	}
	secondProfiles, _, err := NewRouter(second).Order("reviewer")
	if err != nil || len(secondProfiles) != 1 {
		t.Fatalf("second order: %#v %v", secondProfiles, err)
	}
	if firstProfiles[0].Provider != "a" || firstProfiles[0].ModelID != "model-a" {
		t.Fatalf("first router profile = %#v", firstProfiles[0])
	}
	if secondProfiles[0].Provider != "b" || secondProfiles[0].ModelID != "model-b" {
		t.Fatalf("second router profile = %#v", secondProfiles[0])
	}
	if firstProfiles[0].ModelID == secondProfiles[0].ModelID || firstProfiles[0].Provider == secondProfiles[0].Provider {
		t.Fatal("router instances shared a role/profile mapping")
	}
}
