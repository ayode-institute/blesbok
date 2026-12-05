// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// emit an Anthropic prompt-cache breakpoint so a growing
// conversation is not re-prefilled in full on every turn, for EVERY provider the
// roster configures.
//
// Anthropic caching is opt-in: without a `cache_control` breakpoint nothing is
// cached at all. The breakpoint is emitted ONLY for an Anthropic-served model,
// because the field means nothing to a provider that caches automatically and
// may be rejected by one that does not understand it.
//
// MUTATION KILLED: dropping the model gate puts cache_control into a non-Anthropic
// request; dropping the existing-breakpoint guard overwrites the caller's own
// marker; marking the FIRST message instead of the last stops the breakpoint
// covering the prefix the next turn repeats. Each test runs once per configured
// provider, so a provider that silently stopped emitting breakpoints fails.

import (
	"encoding/json"
	"strings"
	"testing"
)

// profileFor builds the resolved profile for one covered provider, using the
// provider's own gateway endpoint and the roster's Anthropic-served model.
func profileFor(t *testing.T, provider promptCacheProvider) ResolvedProfile {
	t.Helper()
	anthropicID, _ := rosterModels(t)
	return ResolvedProfile{
		Agent:     "orchestrator",
		Provider:  provider.id,
		Profile:   "claude-haiku-xhigh",
		ModelID:   anthropicID,
		BaseURL:   provider.baseURL,
		APIKeyEnv: "TEST_GATEWAY_KEY",
	}
}

func buildMessages(t *testing.T, profile ResolvedProfile, messages string) []any {
	t.Helper()
	request, err := buildChatRequest(profile, map[string]json.RawMessage{
		"messages": json.RawMessage(messages),
	}, "test-key")
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	payload := decodePayload(t, request.Payload)
	decoded, ok := payload["messages"].([]any)
	if !ok {
		t.Fatalf("messages is %T; want an array", payload["messages"])
	}
	return decoded
}

// builtPayload returns the encoded request payload for one message list.
func builtPayload(t *testing.T, profile ResolvedProfile, messages string) map[string]any {
	t.Helper()
	request, err := buildChatRequest(profile, map[string]json.RawMessage{
		"messages": json.RawMessage(messages),
	}, "test-key")
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	return decodePayload(t, request.Payload)
}

func cacheControlOf(message any) (any, bool) {
	object, ok := message.(map[string]any)
	if !ok {
		return nil, false
	}
	switch content := object["content"].(type) {
	case []any:
		if len(content) == 0 {
			return nil, false
		}
		block, ok := content[len(content)-1].(map[string]any)
		if !ok {
			return nil, false
		}
		marker, exists := block["cache_control"]
		return marker, exists
	default:
		return nil, false
	}
}

func TestPromptCacheBreakpointMarksTheLastMessageOfAStringContentTurn(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			messages := buildMessages(t, profileFor(t, provider),
				`[{"role":"system","content":"static rules"},{"role":"user","content":"review this"}]`)
			if len(messages) != 2 {
				t.Fatalf("messages = %d; want 2", len(messages))
			}
			marker, exists := cacheControlOf(messages[1])
			if !exists {
				t.Fatal("the last message carries no cache breakpoint")
			}
			object, _ := marker.(map[string]any)
			if object["type"] != "ephemeral" {
				t.Fatalf("breakpoint = %v; want an ephemeral marker", marker)
			}
			// The system turn is not the prefix the next request repeats, so it must
			// be left alone rather than converted.
			first, _ := messages[0].(map[string]any)
			if _, isString := first["content"].(string); !isString {
				t.Fatalf("the earlier message was rewritten: %v", first["content"])
			}
			// The text must survive the rewrite verbatim.
			last, _ := messages[1].(map[string]any)
			blocks, _ := last["content"].([]any)
			block, _ := blocks[0].(map[string]any)
			if block["text"] != "review this" {
				t.Fatalf("content = %v; the text was lost in the rewrite", block["text"])
			}
		})
	}
}

func TestPromptCacheBreakpointMarksTheLastBlockOfABlockContentTurn(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			messages := buildMessages(t, profileFor(t, provider),
				`[{"role":"user","content":[{"type":"text","text":"first"},{"type":"text","text":"second"}]}]`)
			last, _ := messages[0].(map[string]any)
			blocks, _ := last["content"].([]any)
			if len(blocks) != 2 {
				t.Fatalf("blocks = %d; want 2", len(blocks))
			}
			first, _ := blocks[0].(map[string]any)
			if _, exists := first["cache_control"]; exists {
				t.Fatal("an earlier block was marked instead of the last one")
			}
			second, _ := blocks[1].(map[string]any)
			if _, exists := second["cache_control"]; !exists {
				t.Fatal("the last block carries no cache breakpoint")
			}
		})
	}
}

func TestPromptCacheBreakpointKeepsACallersOwnMarker(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			messages := buildMessages(t, profileFor(t, provider),
				`[{"role":"user","content":[{"type":"text","text":"x","cache_control":{"type":"ephemeral","ttl":"1h"}}]}]`)
			last, _ := messages[0].(map[string]any)
			blocks, _ := last["content"].([]any)
			block, _ := blocks[0].(map[string]any)
			marker, _ := block["cache_control"].(map[string]any)
			if marker["ttl"] != "1h" {
				t.Fatalf("the caller's breakpoint was overwritten: %v", marker)
			}
		})
	}
}

// TestPromptCacheBreakpointReachesTheEncodedRequest proves the marker survives
// serialization to the bytes that actually leave the process, for each provider.
func TestPromptCacheBreakpointReachesTheEncodedRequest(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			profile := profileFor(t, provider)
			request, err := buildChatRequest(profile, map[string]json.RawMessage{
				"messages": json.RawMessage(`[{"role":"user","content":"review this"}]`),
			}, "test-key")
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			if !strings.Contains(string(request.Payload), `"cache_control":{"type":"ephemeral"}`) {
				t.Fatalf("the encoded request carries no breakpoint: %s", request.Payload)
			}
			// The breakpoint is a request-shape change, so the endpoint must still be
			// this provider's own Chat Completions path.
			want := provider.baseURL + "/chat/completions"
			if request.Endpoint != want {
				t.Fatalf("endpoint = %q; want %q", request.Endpoint, want)
			}
		})
	}
}

// TestPromptCacheBreakpointIsAbsentForANonAnthropicModel is the counterpart that
// keeps the gate honest on EVERY provider: the same provider that receives a
// breakpoint for an Anthropic model must receive none for a non-Anthropic one.
func TestPromptCacheBreakpointIsAbsentForANonAnthropicModel(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			profile := profileFor(t, provider)
			_, nonAnthropicID := rosterModels(t)
			profile.Profile = "deepseek-flash-max"
			profile.ModelID = nonAnthropicID
			payload := builtPayload(t, profile, `[{"role":"user","content":"review this"}]`)
			encoded, _ := json.Marshal(payload["messages"])
			if strings.Contains(string(encoded), "cache_control") {
				t.Fatalf("a non-Anthropic request carried a cache breakpoint: %s", encoded)
			}
			messages, _ := payload["messages"].([]any)
			object, _ := messages[0].(map[string]any)
			if _, isString := object["content"].(string); !isString {
				t.Fatalf("a non-Anthropic message was rewritten: %v", object["content"])
			}
		})
	}
}

func TestPromptCacheBreakpointHonoursTheKillSwitch(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			t.Setenv(promptCacheKillSwitchEnv, "off")
			payload := builtPayload(t, profileFor(t, provider), `[{"role":"user","content":"review this"}]`)
			encoded, _ := json.Marshal(payload["messages"])
			if strings.Contains(string(encoded), "cache_control") {
				t.Fatalf("the kill switch did not suppress the breakpoint: %s", encoded)
			}
		})
	}
}

func TestPromptCacheBreakpointSkipsAnEmptyTurn(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			messages := buildMessages(t, profileFor(t, provider), `[{"role":"assistant","content":"   "}]`)
			object, _ := messages[0].(map[string]any)
			if _, isString := object["content"].(string); !isString {
				t.Fatalf("an empty turn was rewritten: %v", object["content"])
			}
		})
	}
}

// TestPromptCacheBreakpointNeverRewritesAToolResult is the shape-safety test.
//
// A tool message's string content is part of the tool protocol. In a tool loop
// the newest message is usually a tool result, so a naive "mark the last message"
// rewrite would reshape tool results on most turns — changing what the provider
// is asked to do rather than where its cache ends. The breakpoint must move back
// to the most recent message that can carry it without changing its meaning.
func TestPromptCacheBreakpointNeverRewritesAToolResult(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			messages := buildMessages(t, profileFor(t, provider), `[
				{"role":"user","content":"read the file"},
				{"role":"assistant","content":null,"tool_calls":[{"id":"t1","function":{"name":"read","arguments":"{}"}}]},
				{"role":"tool","tool_call_id":"t1","content":"file body"}
			]`)
			// The tool result must be byte-for-byte the string the caller sent.
			toolMessage, _ := messages[2].(map[string]any)
			body, isString := toolMessage["content"].(string)
			if !isString || body != "file body" {
				t.Fatalf("the tool result was rewritten: %v", toolMessage["content"])
			}
			if _, exists := toolMessage["cache_control"]; exists {
				t.Fatal("a cache breakpoint was attached to a tool message")
			}
			// The breakpoint must still be emitted, on the newest message that can
			// carry it without changing meaning. The assistant turn above holds only
			// tool_calls (content null), so the user turn is the markable one.
			if _, exists := cacheControlOf(messages[0]); !exists {
				t.Fatalf("no breakpoint was emitted on the markable user turn: %v", messages[0])
			}
		})
	}
}

// TestPromptCacheBreakpointEmitsNothingWhenOnlyToolResultsAreMarkable keeps the
// rule honest when there is no safe message to mark: emit nothing rather than
// reshape a tool result.
func TestPromptCacheBreakpointEmitsNothingWhenOnlyToolResultsAreMarkable(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			payload := builtPayload(t, profileFor(t, provider),
				`[{"role":"tool","tool_call_id":"t1","content":"file body"}]`)
			encoded, _ := json.Marshal(payload["messages"])
			if strings.Contains(string(encoded), "cache_control") {
				t.Fatalf("a breakpoint was emitted with no markable message: %s", encoded)
			}
			if !strings.Contains(string(encoded), `"content":"file body"`) {
				t.Fatalf("the tool result was rewritten: %s", encoded)
			}
		})
	}
}

// TestPromptCacheBreakpointNeverRewritesABlockArrayToolResult pins the finding
// that the tool rule was enforced only for string content: a block-array tool
// result was being marked, which the README says never happens.
func TestPromptCacheBreakpointNeverRewritesABlockArrayToolResult(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			messages := buildMessages(t, profileFor(t, provider), `[
				{"role":"user","content":"read the file"},
				{"role":"assistant","content":null,"tool_calls":[{"id":"t1","function":{"name":"read","arguments":"{}"}}]},
				{"role":"tool","tool_call_id":"t1","content":[{"type":"text","text":"file body"}]}
			]`)
			toolMessage, _ := messages[2].(map[string]any)
			blocks, ok := toolMessage["content"].([]any)
			if !ok || len(blocks) != 1 {
				t.Fatalf("the tool result was reshaped: %v", toolMessage["content"])
			}
			block, _ := blocks[0].(map[string]any)
			if _, exists := block["cache_control"]; exists {
				t.Fatalf("a breakpoint was attached to a block-array tool message: %v", block)
			}
			// The breakpoint must still be emitted, on the markable user turn.
			if _, exists := cacheControlOf(messages[0]); !exists {
				t.Fatal("no breakpoint was emitted on the markable user turn")
			}
		})
	}
}

// An empty trailing text block is what the harness appends at the end of a turn.
// Marking IT caches nothing while looking like caching is on, so the breakpoint
// walks back to the last block that carries text.
func TestPromptCacheBreakpointSkipsAnEmptyTrailingBlock(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			messages := buildMessages(t, profileFor(t, provider),
				`[{"role":"system","content":"static rules"},{"role":"user","content":[{"type":"text","text":"review this"},{"type":"text","text":""}]}]`)
			last, _ := messages[1].(map[string]any)
			blocks, _ := last["content"].([]any)
			if len(blocks) != 2 {
				t.Fatalf("blocks = %d; want 2", len(blocks))
			}
			empty, _ := blocks[1].(map[string]any)
			if _, exists := empty["cache_control"]; exists {
				t.Fatal("the empty trailing block was marked; a breakpoint there caches nothing")
			}
			content, _ := blocks[0].(map[string]any)
			if _, exists := content["cache_control"]; !exists {
				t.Fatal("the last block carrying text carries no cache breakpoint")
			}
		})
	}
}

// When every block of the newest message is empty the breakpoint walks back to an
// earlier MESSAGE rather than marking a block with nothing in it.
func TestPromptCacheBreakpointSkipsAMessageWithNoText(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id, func(t *testing.T) {
			messages := buildMessages(t, profileFor(t, provider),
				`[{"role":"system","content":"static rules"},{"role":"user","content":[{"type":"text","text":"review this"}]},{"role":"assistant","content":[{"type":"text","text":"   "}]}]`)
			marked := 0
			for _, message := range messages {
				if _, exists := cacheControlOf(message); exists {
					marked++
				}
			}
			if marked != 1 {
				t.Fatalf("marked messages = %d; want exactly 1", marked)
			}
			user, _ := messages[1].(map[string]any)
			blocks, _ := user["content"].([]any)
			block, _ := blocks[0].(map[string]any)
			if _, exists := block["cache_control"]; !exists {
				t.Fatal("the breakpoint did not walk back to the last text-carrying message")
			}
		})
	}
}

// A breakpoint is only valid on a block type the provider accepts one on. Walking
// back past empty text could land on a thinking block, where cache_control risks a
// 400 on a request that would otherwise succeed.
func TestPromptCacheBreakpointSkipsANonCacheableTrailingBlock(t *testing.T) {
	for _, provider := range promptCacheProviderTable {
		t.Run(provider.id+"/thinking-then-empty-text", func(t *testing.T) {
			messages := buildMessages(t, profileFor(t, provider),
				`[{"role":"system","content":"static rules"},{"role":"user","content":[{"type":"text","text":"review this"},{"type":"thinking","thinking":"deliberate"},{"type":"text","text":""}]}]`)
			blocks, _ := messages[1].(map[string]any)["content"].([]any)
			thinking, _ := blocks[1].(map[string]any)
			if _, exists := thinking["cache_control"]; exists {
				t.Fatal("a thinking block was marked; the provider may reject it")
			}
			text, _ := blocks[0].(map[string]any)
			if _, exists := text["cache_control"]; !exists {
				t.Fatal("the last text block carries no cache breakpoint")
			}
		})
		t.Run(provider.id+"/only-thinking", func(t *testing.T) {
			messages := buildMessages(t, profileFor(t, provider),
				`[{"role":"system","content":"static rules"},{"role":"user","content":"review this"},{"role":"assistant","content":[{"type":"thinking","thinking":"deliberate"}]}]`)
			assistant, _ := messages[2].(map[string]any)["content"].([]any)
			block, _ := assistant[0].(map[string]any)
			if _, exists := block["cache_control"]; exists {
				t.Fatal("a thinking block was marked; the provider may reject it")
			}
			user, _ := messages[1].(map[string]any)["content"].([]any)
			marked, _ := user[0].(map[string]any)
			if _, exists := marked["cache_control"]; !exists {
				t.Fatal("the breakpoint did not walk back to the last cacheable block")
			}
		})
	}
}
