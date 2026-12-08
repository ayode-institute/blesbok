// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// the gateway line must explain an attempt's DURATION.
//
// A review turn was taking twenty minutes with nothing on the gateway line
// saying why: prompt bytes, heartbeat counts and buffering were recorded, but no
// token counts at all. Reasoning is generated without being streamed as content,
// so "thought for nineteen minutes" and "stalled for nineteen minutes" produced
// identical lines.
//
// The provider's completion and reasoning counts are now parsed and rendered,
// alongside the prompt count and the cache columns, so the line answers the
// question the duration raises.
//
// MUTATION KILLED: dropping either parse, either presence flag, or the
// usageDetail block from LogLine fails the assertions below.

import (
	"strings"
	"testing"
	"time"
)

func TestRecordStreamUsageReportsGeneratedAndReasoningTokens(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		for _, testCase := range []struct {
			name            string
			usage           string
			wantCompletion  int
			wantCompletionM bool
			wantReasoning   int
			wantReasoningM  bool
		}{
			{
				name:            "openai-shape",
				usage:           `{"prompt_tokens":100,"completion_tokens":50,"completion_tokens_details":{"reasoning_tokens":30}}`,
				wantCompletion:  50,
				wantCompletionM: true,
				wantReasoning:   30,
				wantReasoningM:  true,
			},
			{
				name:            "anthropic-shape",
				usage:           `{"prompt_tokens":100,"output_tokens":50,"output_tokens_details":{"thinking_tokens":30}}`,
				wantCompletion:  50,
				wantCompletionM: true,
				wantReasoning:   30,
				wantReasoningM:  true,
			},
			{
				name:            "completion-only",
				usage:           `{"prompt_tokens":100,"completion_tokens":12}`,
				wantCompletion:  12,
				wantCompletionM: true,
			},
			{
				name:  "no-usage-counts",
				usage: `{"prompt_tokens":100}`,
			},
			{
				name:            "measured-zero-reasoning",
				usage:           `{"prompt_tokens":100,"completion_tokens":5,"completion_tokens_details":{"reasoning_tokens":0}}`,
				wantCompletion:  5,
				wantCompletionM: true,
				wantReasoningM:  true,
			},
		} {
			t.Run(provider.id+"/"+testCase.name, func(t *testing.T) {
				var stats StreamStats
				recordStreamUsage(&stats, []byte(`{"choices":[],"usage":`+testCase.usage+`}`))
				if stats.CompletionTokensReported != testCase.wantCompletion {
					t.Fatalf("completion = %d; want %d", stats.CompletionTokensReported, testCase.wantCompletion)
				}
				if stats.CompletionTokensReportedMeasured != testCase.wantCompletionM {
					t.Fatalf("completion measured = %v; want %v", stats.CompletionTokensReportedMeasured, testCase.wantCompletionM)
				}
				if stats.ReasoningTokensReported != testCase.wantReasoning {
					t.Fatalf("reasoning = %d; want %d", stats.ReasoningTokensReported, testCase.wantReasoning)
				}
				if stats.ReasoningTokensReportedMeasured != testCase.wantReasoningM {
					t.Fatalf("reasoning measured = %v; want %v", stats.ReasoningTokensReportedMeasured, testCase.wantReasoningM)
				}
			})
		}
	}
}

func TestRecordStreamUsageRejectsNegativeTokenCounts(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			var stats StreamStats
			recordStreamUsage(&stats, []byte(`{"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":-5,"completion_tokens_details":{"reasoning_tokens":-1}}}`))
			if stats.CompletionTokensReportedMeasured {
				t.Fatal("a negative completion count was recorded as a measurement")
			}
			if stats.ReasoningTokensReportedMeasured {
				t.Fatal("a negative reasoning count was recorded as a measurement")
			}
		})
	}
}

func logLineFor(t *testing.T, event RoutingEvent) string {
	t.Helper()
	if event.Time.IsZero() {
		event.Time = time.Now()
	}
	return event.LogLine()
}

func TestLogLineRendersProviderTokenCounts(t *testing.T) {
	line := logLineFor(t, RoutingEvent{
		RequestID:                          "req-8148",
		Agent:                              "change-reviewer",
		Provider:                           "openrouter",
		Profile:                            "claude-haiku-xhigh",
		Route:                              "openrouter/claude-haiku-xhigh",
		Attempt:                            1,
		Duration:                           17 * time.Minute,
		Outcome:                            "success",
		PromptTokensReported:               105862,
		PromptTokensReportedMeasured:       true,
		PromptTokensCachedReported:         93762,
		PromptTokensCachedReportedMeasured: true,
		CompletionTokensReported:           32636,
		CompletionTokensReportedMeasured:   true,
		ReasoningTokensReported:            24616,
		ReasoningTokensReportedMeasured:    true,
	})
	for _, want := range []string{
		"prompt_tokens=105862",
		"prompt_tokens_cached=93762",
		"completion_tokens=32636",
		"reasoning_tokens=24616",
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("log line is missing %q:\n%s", want, line)
		}
	}
}

// TestLogLineOmitsUnmeasuredTokenCounts keeps the presence rule honest: a zero
// that no provider reported must not be rendered as a measurement.
func TestLogLineOmitsUnmeasuredTokenCounts(t *testing.T) {
	line := logLineFor(t, RoutingEvent{
		RequestID: "req-8148b",
		Agent:     "change-reviewer",
		Provider:  "vercel",
		Profile:   "deepseek-flash-max",
		Route:     "vercel/deepseek-flash-max",
		Attempt:   1,
		Duration:  time.Second,
		Outcome:   "success",
	})
	for _, unwanted := range []string{
		"prompt_tokens=", "prompt_tokens_cached=", "completion_tokens=", "reasoning_tokens=",
	} {
		if strings.Contains(line, unwanted) {
			t.Fatalf("log line rendered an unmeasured %q:\n%s", unwanted, line)
		}
	}
}

// The provider's own charge is part of the usage frame; it must survive into
// the attempt's stats, with presence distinguished from a measured zero.
func TestRecordStreamUsageRecordsProviderCost(t *testing.T) {
	for _, testCase := range []struct {
		name         string
		usage        string
		wantCost     float64
		wantMeasured bool
	}{
		{"numeric", `{"prompt_tokens":100,"completion_tokens":50,"cost":0.00128732}`, 0.00128732, true},
		{"string", `{"prompt_tokens":100,"completion_tokens":50,"cost":"0.0012"}`, 0.0012, true},
		{"measured-zero", `{"prompt_tokens":100,"completion_tokens":50,"cost":0}`, 0, true},
		{"absent", `{"prompt_tokens":100,"completion_tokens":50}`, 0, false},
		{"negative", `{"prompt_tokens":100,"completion_tokens":50,"cost":-1}`, 0, false},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			var stats StreamStats
			recordStreamUsage(&stats, []byte(`{"choices":[],"usage":`+testCase.usage+`}`))
			if stats.CostUSDMeasured != testCase.wantMeasured || stats.CostUSD != testCase.wantCost {
				t.Fatalf("cost = %v measured=%v, want %v/%v", stats.CostUSD, stats.CostUSDMeasured, testCase.wantCost, testCase.wantMeasured)
			}
		})
	}
}
