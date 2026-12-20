// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// testConfigJSON is a two-provider, two-role policy: enough to exercise every
// structural rule without dragging the full production document into each case.
const testConfigJSON = `{
  "providers": {
    "vercel": {
      "api": "chat-completions",
      "base_url": "https://ai-gateway.vercel.sh/v1",
      "api_key_env": "AI_GATEWAY_API_KEY",
      "models": {
        "deepseek-flash-max": {"id": "deepseek/deepseek-v4.1-flash-1017", "context_window_tokens": 1048576, "parameters": {"reasoning": {"effort": "max"}}},
        "bare-profile": {"id": "google/gemini-4-argon", "context_window_tokens": 1000000}
      }
    },
    "openrouter": {
      "api": "chat-completions",
      "base_url": "https://openrouter.ai/api/v1",
      "api_key_env": "OPENROUTER_API_KEY",
      "models": {
        "deepseek-flash-max": {"id": "deepseek/deepseek-v4.1-flash-1017", "context_window_tokens": 1048576, "parameters": {"reasoning": {"effort": "max"}}}
      }
    }
  },
  "agents": {
    "orchestrator": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}, {"provider": "openrouter", "model": "deepseek-flash-max"}]},
    "implementer": {"selection": "random", "choices": [{"provider": "vercel", "model": "bare-profile"}]}
  }
}`

func mustParse(t *testing.T, doc string) *Config {
	t.Helper()
	cfg, err := Parse([]byte(doc))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	return cfg
}

func TestParseAcceptsTheDocumentedSchema(t *testing.T) {
	cfg := mustParse(t, testConfigJSON)
	if got := cfg.Roles(); len(got) != 2 || got[0] != "implementer" || got[1] != "orchestrator" {
		t.Fatalf("roles = %#v", got)
	}
	if got := cfg.ProviderIDs(); len(got) != 2 || got[0] != "openrouter" || got[1] != "vercel" {
		t.Fatalf("providers = %#v", got)
	}
	profile, err := cfg.Resolve("orchestrator", 1)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if profile.Provider != "openrouter" || profile.Profile != "deepseek-flash-max" || profile.ModelID != "deepseek/deepseek-v4.1-flash-1017" {
		t.Fatalf("resolved profile = %#v", profile)
	}
	if profile.Effort() != "max" || profile.Label() != "openrouter/deepseek-flash-max" {
		t.Fatalf("effort/label = %q %q", profile.Effort(), profile.Label())
	}
	if profile.ContextWindowTokens != 1048576 {
		t.Fatalf("resolved context window = %d; want the declared 1048576", profile.ContextWindowTokens)
	}
	effortless, err := cfg.Resolve("implementer", 0)
	if err != nil {
		t.Fatalf("resolve effortless: %v", err)
	}
	if effortless.Effort() != "" {
		t.Fatalf("effort-less profile reported effort %q", effortless.Effort())
	}
	if len(cfg.Digest()) != 64 {
		t.Fatalf("digest = %q", cfg.Digest())
	}
	// The resolved profile is a copy: mutating it must not touch the config.
	profile.Parameters["reasoning"] = map[string]any{"effort": "low"}
	again, _ := cfg.Resolve("orchestrator", 1)
	if again.Effort() != "max" {
		t.Fatal("resolved profile aliased the configuration")
	}
}

func TestParseRefusalTable(t *testing.T) {
	cases := map[string]struct{ doc, want string }{
		"empty":                     {"   ", "configuration is empty"},
		"malformed":                 {`{"providers":`, "not valid JSON"},
		"duplicate key":             {`{"providers": {}, "providers": {}}`, `duplicate JSON key "providers"`},
		"nested duplicate":          {`{"providers": {"vercel": {"api": "chat-completions", "api": "chat-completions"}}, "agents": {}}`, `duplicate JSON key "api"`},
		"unknown top-level":         {`{"providers": {}, "agents": {}, "providers2": {}}`, `unknown top-level key "providers2"`},
		"providers not object":      {`{"providers": [], "agents": {}}`, `"providers" must be a JSON object`},
		"no providers":              {`{"providers": {}, "agents": {"a": {"selection": "preferred", "choices": [{"provider": "x", "model": "y"}]}}}`, "at least one provider"},
		"unsupported api":           {strings.Replace(testConfigJSON, `"api": "chat-completions"`, `"api": "responses"`, 1), `unsupported api "responses"`},
		"unknown provider key":      {strings.Replace(testConfigJSON, `"api": "chat-completions"`, `"api": "chat-completions", "headers": {}`, 1), `unknown key "headers"`},
		"inline credential":         {strings.Replace(testConfigJSON, `"api_key_env": "AI_GATEWAY_API_KEY"`, `"api_key_env": "sk-live-inline"`, 1), "environment variable NAME"},
		"insecure base url":         {strings.Replace(testConfigJSON, `https://ai-gateway.vercel.sh/v1`, `http://ai-gateway.vercel.sh/v1`, 1), "an external provider endpoint must be https"},
		"wrong scheme":              {strings.Replace(testConfigJSON, `https://ai-gateway.vercel.sh/v1`, `ftp://ai-gateway.vercel.sh/v1`, 1), "must use the https scheme"},
		"credentials in url":        {strings.Replace(testConfigJSON, `https://ai-gateway.vercel.sh/v1`, `https://user:pw@ai-gateway.vercel.sh/v1`, 1), "without credentials"},
		"trailing slash":            {strings.Replace(testConfigJSON, `https://ai-gateway.vercel.sh/v1`, `https://ai-gateway.vercel.sh/v1/`, 1), "must not end with a slash"},
		"reserved parameter":        {strings.Replace(testConfigJSON, `"reasoning": {"effort": "max"}`, `"model": "other"`, 1), `reserved key "model"`},
		"reserved tools":            {strings.Replace(testConfigJSON, `"reasoning": {"effort": "max"}`, `"tools": []`, 1), `reserved key "tools"`},
		"unsupported parameter":     {strings.Replace(testConfigJSON, `"reasoning": {"effort": "max"}`, `"verbosity": "high"`, 1), `unsupported parameter "verbosity"`},
		"reasoning key":             {strings.Replace(testConfigJSON, `"reasoning": {"effort": "max"}`, `"reasoning": {"budget": 1}`, 1), `unsupported key "budget"`},
		"empty model id":            {strings.Replace(testConfigJSON, `"id": "google/gemini-4-argon"`, `"id": ""`, 1), "exact API model id"},
		"model id with effort":      {strings.Replace(testConfigJSON, `"id": "google/gemini-4-argon"`, `"id": "google/gemini-4-argon?effort=max"`, 1), "exact API model id"},
		"unknown profile key":       {strings.Replace(testConfigJSON, `"id": "google/gemini-4-argon"`, `"id": "google/gemini-4-argon", "effort": "max"`, 1), `unknown key "effort"`},
		"missing referenced window": {strings.Replace(testConfigJSON, `"id": "google/gemini-4-argon", "context_window_tokens": 1000000`, `"id": "google/gemini-4-argon"`, 1), "context_window_tokens is required for every profile referenced by a role"},
		"zero window":               {strings.Replace(testConfigJSON, `"context_window_tokens": 1048576`, `"context_window_tokens": 0`, 1), "context_window_tokens must be a positive integer"},
		"negative window":           {strings.Replace(testConfigJSON, `"context_window_tokens": 1048576`, `"context_window_tokens": -1`, 1), "context_window_tokens must be a positive integer"},
		"fractional window":         {strings.Replace(testConfigJSON, `"context_window_tokens": 1048576`, `"context_window_tokens": 1.5`, 1), "context_window_tokens must be a positive integer"},
		"string window":             {strings.Replace(testConfigJSON, `"context_window_tokens": 1048576`, `"context_window_tokens": "1048576"`, 1), "context_window_tokens must be a positive integer"},
		"bad selection":             {strings.Replace(testConfigJSON, `"selection": "preferred"`, `"selection": "cheapest"`, 1), `selection "cheapest" is not supported`},
		"empty choices":             {strings.Replace(testConfigJSON, `"choices": [{"provider": "vercel", "model": "bare-profile"}]`, `"choices": []`, 1), "must not be empty"},
		"missing selection":         {strings.Replace(testConfigJSON, `"selection": "preferred", `, ``, 1), `missing required key "selection"`},
		"unknown provider ref":      {strings.Replace(testConfigJSON, `{"provider": "openrouter", "model": "deepseek-flash-max"}`, `{"provider": "bedrock", "model": "deepseek-flash-max"}`, 1), `provider "bedrock" is not configured`},
		"unknown profile ref":       {strings.Replace(testConfigJSON, `{"provider": "openrouter", "model": "deepseek-flash-max"}`, `{"provider": "openrouter", "model": "nope"}`, 1), `profile "nope" is not defined`},
		"duplicate provider":        {strings.Replace(testConfigJSON, `{"provider": "openrouter", "model": "deepseek-flash-max"}`, `{"provider": "vercel", "model": "bare-profile"}`, 1), "at most once per agent"},
		"unknown agent key":         {strings.Replace(testConfigJSON, `"selection": "random"`, `"selection": "random", "fallback": false`, 1), `unknown key "fallback"`},
		"trailing content":          {testConfigJSON + `{}`, "trailing content"},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(testCase.doc))
			if err == nil {
				t.Fatalf("document accepted")
			}
			if !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("error = %v; want substring %q", err, testCase.want)
			}
		})
	}
}

func TestParseAcceptsAnUnreferencedProfileWithoutAWindow(t *testing.T) {
	// The requirement is scoped to profiles a role REFERENCES: an unreferenced
	// profile contributes no request, so it is not a silent guard hole.
	doc := strings.Replace(testConfigJSON,
		`"bare-profile": {"id": "google/gemini-4-argon", "context_window_tokens": 1000000}`,
		`"bare-profile": {"id": "google/gemini-4-argon", "context_window_tokens": 1000000}, "unused-profile": {"id": "openai/gpt-6-luna"}`,
		1)
	cfg := mustParse(t, doc)
	if _, err := cfg.Resolve("orchestrator", 0); err != nil {
		t.Fatalf("referenced profile became unresolvable: %v", err)
	}
	if got := cfg.Providers["vercel"].Models["unused-profile"].ContextWindowTokens; got != 0 {
		t.Fatalf("unreferenced profile window = %d; want the absent zero value", got)
	}
}

func TestParseExampleDocument(t *testing.T) {
	cfg, err := LoadFile(filepath.Join("..", "examples", "agents.json"))
	if err != nil {
		t.Fatalf("load example agents.json: %v", err)
	}
	profiles, err := cfg.Eligible("assistant")
	if err != nil {
		t.Fatal(err)
	}
	if len(profiles) != 2 || profiles[0].Provider != "vercel" || profiles[1].Provider != "openrouter" {
		t.Fatalf("example must demonstrate ordered provider fallback: %#v", profiles)
	}
	for _, profile := range profiles {
		if profile.Profile != "default" || profile.ContextWindowTokens <= 0 {
			t.Fatalf("invalid example profile: %#v", profile)
		}
	}
}

func TestLoadFileRefusals(t *testing.T) {
	if _, err := LoadFile(filepath.Join(t.TempDir(), "absent.json")); err == nil || !strings.Contains(err.Error(), "cannot read configuration") {
		t.Fatalf("absent file: %v", err)
	}
	path := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(path, []byte(`{"providers": {}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFile(path); err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("bad file: %v", err)
	}
}

// TestDigestTracksExactBytes proves the digest is over the bytes parsed, so a
// whitespace-only edit changes it and a validation report cannot be reused.
func TestDigestTracksExactBytes(t *testing.T) {
	first := mustParse(t, testConfigJSON).Digest()
	second := mustParse(t, strings.Replace(testConfigJSON, `"selection": "preferred"`, `"selection":  "preferred"`, 1)).Digest()
	if first == second {
		t.Fatal("digest did not change with the document bytes")
	}
	third := mustParse(t, testConfigJSON).Digest()
	if first != third {
		t.Fatal("digest is not deterministic")
	}
	// A SEMANTIC policy edit must move the digest just as a whitespace edit
	// does: the report a launcher binds to has to describe the window the guard
	// will actually use.
	fourth := mustParse(t, strings.Replace(testConfigJSON, `"context_window_tokens": 1048576`, `"context_window_tokens": 1000000`, 1)).Digest()
	if first == fourth {
		t.Fatal("digest did not change with the declared context window")
	}
}
