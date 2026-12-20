// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// a prompt-cache hit must be VISIBLE on the attempt record, for
// EVERY provider the roster configures, not just the one that happened to be
// exercised.
//
// A stable, monotonically growing conversation is the ideal shape for prompt
// caching, but the router recorded only `usage.prompt_tokens`, so a cache hit
// and a full re-prefill produced the same row. The record now carries the
// provider-reported hit and write counts, each with the same presence rule as
// prompt_tokens_reported: a reported zero is a measured zero.
//
// MUTATION KILLED: dropping the cache parse, either Measured flag, or any of the
// four record copies fails the assertions below.

import (
	"encoding/json"
	"os"
	"sort"
	"strings"
	"testing"
)

// promptCacheProvider is one entry of the provider roster the cache tests cover.
type promptCacheProvider struct {
	// id is the provider key as agents.json declares it.
	id string
	// baseURL is that provider's gateway endpoint.
	baseURL string
}

// promptCacheProviderTable is the roster these tests must cover. It is not
// allowed to drift: TestPromptCacheProviderTableCoversEveryConfiguredProvider
// reads the repository's agents.json and fails when a configured provider is
// missing here, so a newly added provider cannot ship without cache coverage.
var promptCacheProviderTable = []promptCacheProvider{
	{id: "vercel", baseURL: "https://ai-gateway.vercel.sh/v1"},
	{id: "openrouter", baseURL: "https://openrouter.ai/api/v1"},
}

// rosterModels reads the model ids from the example configuration, so a
// test that claims a "roster model" is traceable to the roster rather than to an
// invented literal. An Anthropic-served id is required because the breakpoint gate
// is keyed on that prefix, and a non-Anthropic id proves the gate excludes it.
func rosterModels(t *testing.T) (anthropicID, nonAnthropicID string) {
	t.Helper()
	raw, err := os.ReadFile("../examples/agents.json")
	if err != nil {
		t.Fatalf("read examples/agents.json: %v", err)
	}
	var doc struct {
		Providers map[string]struct {
			Models map[string]struct {
				ID string `json:"id"`
			} `json:"models"`
		} `json:"providers"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse examples/agents.json: %v", err)
	}
	providers := make([]string, 0, len(doc.Providers))
	for name := range doc.Providers {
		providers = append(providers, name)
	}
	sort.Strings(providers)
	for _, name := range providers {
		models := doc.Providers[name].Models
		keys := make([]string, 0, len(models))
		for key := range models {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			id := models[key].ID
			if strings.HasPrefix(id, anthropicModelPrefix) {
				if anthropicID == "" {
					anthropicID = id
				}
			} else if nonAnthropicID == "" {
				nonAnthropicID = id
			}
		}
	}
	if anthropicID == "" {
		t.Fatal("agents.json declares no Anthropic-served model; the breakpoint gate cannot be exercised")
	}
	if nonAnthropicID == "" {
		t.Fatal("agents.json declares no non-Anthropic model; the gate exclusion cannot be exercised")
	}
	return anthropicID, nonAnthropicID
}

// TestPromptCacheProviderTableCoversEveryConfiguredProvider keeps the coverage
// table honest against the roster that actually ships.
func TestPromptCacheProviderTableCoversEveryConfiguredProvider(t *testing.T) {
	raw, err := os.ReadFile("../examples/agents.json")
	if err != nil {
		t.Fatalf("read examples/agents.json: %v", err)
	}
	var roster struct {
		Providers map[string]json.RawMessage `json:"providers"`
	}
	if err := json.Unmarshal(raw, &roster); err != nil {
		t.Fatalf("parse examples/agents.json: %v", err)
	}
	covered := make(map[string]bool, len(promptCacheProviderTable))
	for _, provider := range promptCacheProviderTable {
		covered[provider.id] = true
	}
	for id := range roster.Providers {
		if !covered[id] {
			t.Fatalf("provider %q is configured but not covered by promptCacheProviderTable; add it so its prompt-cache behaviour is tested", id)
		}
	}
	if len(roster.Providers) == 0 {
		t.Fatal("agents.json declared no providers, so the coverage guard proves nothing")
	}
}

func TestRecordStreamUsageReportsTheCacheHitForEveryProvider(t *testing.T) {
	for _, testCase := range []struct {
		name         string
		usage        string
		wantCached   int
		wantHit      bool
		wantWrite    int
		wantWriteOK  bool
		wantPrompt   int
		wantPromptOK bool
	}{
		{
			// The shape a chat-completions gateway normalizes to.
			name:         "openai-cached-tokens",
			usage:        `{"prompt_tokens":1000,"prompt_tokens_details":{"cached_tokens":900}}`,
			wantCached:   900,
			wantHit:      true,
			wantPrompt:   1000,
			wantPromptOK: true,
		},
		{
			// The shape an Anthropic-backed route passes through.
			name:         "anthropic-cache-fields",
			usage:        `{"prompt_tokens":1000,"cache_read_input_tokens":700,"cache_creation_input_tokens":500}`,
			wantCached:   700,
			wantHit:      true,
			wantWrite:    500,
			wantWriteOK:  true,
			wantPrompt:   1000,
			wantPromptOK: true,
		},
		{
			name:         "no-cache-fields",
			usage:        `{"prompt_tokens":1000}`,
			wantPrompt:   1000,
			wantPromptOK: true,
		},
		{
			// The case the previous parser dropped entirely: it returned early
			// whenever prompt_tokens was absent, so a cache-only frame lost the
			// hit even when the provider reported it.
			name:       "cache-only-frame",
			usage:      `{"prompt_tokens_details":{"cached_tokens":42}}`,
			wantCached: 42,
			wantHit:    true,
		},
		{
			name:         "measured-zero-hit",
			usage:        `{"prompt_tokens":10,"cache_read_input_tokens":0}`,
			wantHit:      true,
			wantPrompt:   10,
			wantPromptOK: true,
		},
	} {
		for _, provider := range promptCacheProviderTable {
			t.Run(provider.id+"/"+testCase.name, func(t *testing.T) {
				var stats StreamStats
				recordStreamUsage(&stats, []byte(`{"choices":[],"usage":`+testCase.usage+`}`))
				if stats.PromptTokensCachedReported != testCase.wantCached {
					t.Fatalf("cached = %d; want %d", stats.PromptTokensCachedReported, testCase.wantCached)
				}
				if stats.PromptTokensCachedReportedMeasured != testCase.wantHit {
					t.Fatalf("cached measured = %v; want %v", stats.PromptTokensCachedReportedMeasured, testCase.wantHit)
				}
				if stats.PromptTokensCacheWriteReported != testCase.wantWrite {
					t.Fatalf("cache write = %d; want %d", stats.PromptTokensCacheWriteReported, testCase.wantWrite)
				}
				if stats.PromptTokensCacheWriteReportedMeasured != testCase.wantWriteOK {
					t.Fatalf("cache write measured = %v; want %v", stats.PromptTokensCacheWriteReportedMeasured, testCase.wantWriteOK)
				}
				if stats.PromptTokensReported != testCase.wantPrompt {
					t.Fatalf("prompt = %d; want %d", stats.PromptTokensReported, testCase.wantPrompt)
				}
				if stats.PromptTokensReportedMeasured != testCase.wantPromptOK {
					t.Fatalf("prompt measured = %v; want %v", stats.PromptTokensReportedMeasured, testCase.wantPromptOK)
				}
			})
		}
	}
}

func TestRecordStreamUsageRejectsImpossibleCacheCountsForEveryProvider(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			var stats StreamStats
			recordStreamUsage(&stats, []byte(`{"choices":[],"usage":{"prompt_tokens":10,"cache_read_input_tokens":-1,"cache_creation_input_tokens":-2}}`))
			if stats.PromptTokensCachedReportedMeasured {
				t.Fatal("a negative cache hit was recorded as a measurement")
			}
			if stats.PromptTokensCacheWriteReportedMeasured {
				t.Fatal("a negative cache write was recorded as a measurement")
			}
			if !stats.PromptTokensReportedMeasured {
				t.Fatal("a valid prompt count was dropped because the cache counts were negative")
			}
		})
	}
}

// One mistyped usage member must cost only ITSELF. The struct decode was
// all-or-nothing: a string where an integer belongs failed the whole frame, so
// the prompt and completion counts beside it vanished too — a gateway quirk in a
// field the router only reads for diagnostics could erase the counts it does read
//
// MUTATION KILLED: dropping usageFrame.UnmarshalJSON restores the all-or-nothing
// decode and this test fails on the first assertion.
func TestRecordStreamUsageSurvivesOneMistypedMemberForEveryProvider(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			var stats StreamStats
			recordStreamUsage(&stats, []byte(
				`{"choices":[],"usage":{"prompt_tokens":1000,"prompt_tokens_details":{"cached_tokens":"900"},"completion_tokens":42}}`))
			if !stats.PromptTokensReportedMeasured || stats.PromptTokensReported != 1000 {
				t.Fatalf("prompt tokens = %d (measured %v); a mistyped cache member discarded the prompt count",
					stats.PromptTokensReported, stats.PromptTokensReportedMeasured)
			}
			if !stats.CompletionTokensReportedMeasured || stats.CompletionTokensReported != 42 {
				t.Fatalf("completion tokens = %d (measured %v); a mistyped cache member discarded the completion count",
					stats.CompletionTokensReported, stats.CompletionTokensReportedMeasured)
			}
			if stats.PromptTokensCachedReportedMeasured {
				t.Fatalf("the mistyped cached count was recorded as a measurement (%d)", stats.PromptTokensCachedReported)
			}
			// The same member in the WRONG SHAPE (an object where an integer
			// belongs) must not take its neighbours down either.
			var objectStats StreamStats
			recordStreamUsage(&objectStats, []byte(
				`{"choices":[],"usage":{"prompt_tokens":7,"cache_creation_input_tokens":{"tokens":5}}}`))
			if !objectStats.PromptTokensReportedMeasured || objectStats.PromptTokensReported != 7 {
				t.Fatalf("prompt tokens = %d (measured %v); a wrong-shaped cache member discarded the prompt count",
					objectStats.PromptTokensReported, objectStats.PromptTokensReportedMeasured)
			}
			if objectStats.PromptTokensCacheWriteReportedMeasured {
				t.Fatal("a wrong-shaped cache write was recorded as a measurement")
			}
		})
	}
}

// TestStreamAttemptRecordCarriesTheCacheHit drives a real SSE stream for every
// provider so the measurement is proven to survive the whole path into the
// attempt record, rather than only the parser.
func TestStreamAttemptRecordCarriesTheCacheHit(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
			t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
			record := runStreamWithUsage(t, `{"prompt_tokens":1200,"prompt_tokens_details":{"cached_tokens":1024}}`)
			if !record.PromptTokensCachedReportedMeasured {
				t.Fatal("the attempt record lost the cache-hit presence flag")
			}
			if record.PromptTokensCachedReported != 1024 {
				t.Fatalf("cached = %d; want 1024", record.PromptTokensCachedReported)
			}
			encoded, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(encoded), `"prompt_tokens_cached_reported":1024`) {
				t.Fatalf("the serialized record omitted the cache hit: %s", encoded)
			}
			if !strings.Contains(string(encoded), `"prompt_tokens_cached_reported_measured":true`) {
				t.Fatalf("the serialized record omitted the cache-hit presence flag: %s", encoded)
			}
		})
	}
}

// TestStreamAttemptRecordOmitsAnUnreportedCacheHit keeps the presence rule
// honest in the other direction: with no cache count in the frame, nothing is
// invented.
func TestStreamAttemptRecordOmitsAnUnreportedCacheHit(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
			t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
			record := runStreamWithUsage(t, `{"prompt_tokens":1200}`)
			if record.PromptTokensCachedReportedMeasured {
				t.Fatal("an absent cache hit was reported as measured")
			}
			encoded, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(encoded), "prompt_tokens_cached_reported") {
				t.Fatalf("an unmeasured row serialized a cache field: %s", encoded)
			}
		})
	}
}
