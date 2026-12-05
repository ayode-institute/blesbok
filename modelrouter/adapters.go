// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
)

// ChatRequestFields is the complete set of caller-supplied Chat Completions
// fields this adapter forwards. It is an allowlist: a field not named here is
// refused by name rather than silently dropped, because a dropped field would
// change request semantics without telling the caller.
var ChatRequestFields = []string{
	"messages", "tools", "tool_choice", "parallel_tool_calls", "stream",
	"stream_options", "temperature", "top_p", "max_tokens", "max_completion_tokens",
	"response_format", "stop", "user", "metadata", "store", "n",
	"presence_penalty", "frequency_penalty", "logit_bias", "seed", "service_tier",
	"prompt_cache_key", "safety_identifier",
}

// RequiredRequestFields must be present in every caller body.
var RequiredRequestFields = []string{"messages"}

// ChatRequest is one built upstream request.
type ChatRequest struct {
	Endpoint string
	Payload  []byte
	Headers  http.Header
	Stream   bool
}

// BuildChatRequest stamps the profile's exact API model id into "model",
// merges the profile's validated parameters, supplies authentication, and
// refuses any caller attempt to override a reserved field. The caller body is
// passed through unchanged for every allowlisted field, including tools,
// tool_choice and stream_options.
func BuildChatRequest(profile ResolvedProfile, body map[string]json.RawMessage) (*ChatRequest, error) {
	return buildChatRequest(profile, body, os.Getenv(profile.APIKeyEnv))
}

// buildChatRequest is the key-explicit form used by the router, which resolves
// the credential through the environment AND (when enabled) the local OpenCode
// service broker. BuildChatRequest keeps its environment-only contract for
// direct callers and unit tests.
func buildChatRequest(profile ResolvedProfile, body map[string]json.RawMessage, apiKey string) (*ChatRequest, error) {
	if profile.APIKeyEnv == "" {
		return nil, refuse("profile %s has no api_key_env configured", profile.Label())
	}
	if err := rejectReservedCallerFields(profile, body); err != nil {
		return nil, err
	}
	payload := make(map[string]any, len(body)+1)
	for key, raw := range body {
		if !containsString(ChatRequestFields, key) {
			return nil, refuse("request field %q is not supported by this adapter", key)
		}
		decoded, err := decodeJSONValue(raw)
		if err != nil {
			return nil, refuse("request field %q %v", key, err)
		}
		payload[key] = decoded
	}
	for _, key := range RequiredRequestFields {
		if _, present := payload[key]; !present {
			return nil, refuse("request field %q is required", key)
		}
	}
	// The transmitted model is the profile's exact API id. Effort is never
	// appended to it; it travels inside the merged parameters.
	payload["model"] = profile.ModelID
	for key, value := range profile.Parameters {
		payload[key] = copyValue(value)
	}
	enforceReasoningOutputFloor(profile, payload)
	enforceOutputCeiling(payload)
	applyPromptCacheBreakpoints(profile, payload)
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, refuse("cannot encode request for %s: %v", profile.Label(), err)
	}
	headers := http.Header{}
	headers.Set("Content-Type", "application/json")
	headers.Set("Accept", "application/json")
	if stream, present := payload["stream"].(bool); present && stream {
		headers.Set("Accept", "text/event-stream")
	}
	if apiKey != "" {
		headers.Set("Authorization", "Bearer "+apiKey)
	}
	return &ChatRequest{
		Endpoint: strings.TrimSuffix(profile.BaseURL, "/") + "/chat/completions",
		Payload:  encoded,
		Headers:  headers,
		Stream:   headers.Get("Accept") == "text/event-stream",
	}, nil
}

// Prompt-cache breakpoints.
//
// Anthropic prompt caching is OPT-IN: it needs an explicit `cache_control`
// breakpoint, and without one a stable, monotonically growing conversation is
// re-prefilled in full on every turn. That is the difference between ~1x and
// ~15x prompt cost on a long review.
//
// Breakpoints are emitted ONLY for an Anthropic-served model, because the field
// means nothing to a provider that does its own automatic prefix caching and may
// be rejected by one that does not understand it. A provider id is not enough to
// decide this: the same gateway can front Anthropic and non-Anthropic models, so
// the resolved API model id is what is checked.
const (
	anthropicModelPrefix = "anthropic/"
	// promptCacheKillSwitchEnv turns breakpoint emission off without a rebuild.
	// It exists because this is a REQUEST-SHAPE change against a third-party
	// route: if a gateway ever rejects a block-shaped content part, the operator
	// needs a switch that is not a code edit.
	promptCacheKillSwitchEnv = "BLESBOK_PROMPT_CACHE"
)

// promptCacheBreakpointsEnabled reports whether this profile's route accepts an
// Anthropic cache breakpoint.
func promptCacheBreakpointsEnabled(profile ResolvedProfile) bool {
	if !strings.HasPrefix(profile.ModelID, anthropicModelPrefix) {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(os.Getenv(promptCacheKillSwitchEnv))) {
	case "0", "false", "off", "no":
		return false
	}
	return true
}

// applyPromptCacheBreakpoints marks the end of the conversation prefix, so the
// NEXT turn — which appends to this prefix — can be served from the provider's
// cache. Marking from the newest message backwards is what makes the breakpoint
// reusable: the prefix it covers is exactly what the next request repeats.
//
// A `tool` message is NEVER rewritten. Its string content is part of the tool
// protocol (`{"role":"tool","tool_call_id":"t1","content":"file body"}`), and
// reshaping it into a text block would change what the provider is asked to do
// rather than where its cache ends. Because a tool result is the usual newest
// message in a tool loop, the search walks back to the most recent message whose
// shape can carry a breakpoint without changing its meaning.
//
// It emits at most ONE breakpoint. Anthropic accepts four, but a second one
// would widen the change (and the cache-write cost) for no benefit on a
// single-conversation route, so it is deliberately not invented here. A message
// that already carries a breakpoint is left exactly as the caller wrote it.
func applyPromptCacheBreakpoints(profile ResolvedProfile, payload map[string]any) {
	if !promptCacheBreakpointsEnabled(profile) {
		return
	}
	messages, ok := payload["messages"].([]any)
	if !ok || len(messages) == 0 {
		return
	}
	for index := len(messages) - 1; index >= 0; index-- {
		message, ok := messages[index].(map[string]any)
		if !ok {
			continue
		}
		role, _ := message["role"].(string)
		content, present := message["content"]
		if !present {
			continue
		}
		// A tool message is never rewritten, whatever shape its content takes. The
		// rule lives here rather than inside one branch: checking it only for string
		// content let a block-array tool result be marked, which is the opposite of
		// what the README promises.
		if role == "tool" {
			continue
		}
		switch value := content.(type) {
		case []any:
			if len(value) == 0 {
				continue
			}
			// Walk back to the last block that actually carries content. The
			// harness routinely appends an empty trailing text block, and the
			// string branch below already refuses to mark whitespace-only content;
			// marking the block form anyway put the breakpoint on an EMPTY block,
			// which caches nothing while looking like the cache was enabled
			var block map[string]any
			for cursor := len(value) - 1; cursor >= 0; cursor-- {
				candidate, isBlock := value[cursor].(map[string]any)
				if !isBlock {
					continue
				}
				// Only a block type the provider accepts a breakpoint on may
				// receive one. A thinking/reasoning block is not such a type, and
				// marking it risks a 400 on a request that would otherwise succeed
				if kind, _ := candidate["type"].(string); !promptCacheableBlock(kind) {
					continue
				}
				if text, isText := candidate["text"].(string); isText && strings.TrimSpace(text) == "" {
					continue
				}
				block = candidate
				break
			}
			if block == nil {
				continue
			}
			// A caller's own breakpoint is authoritative, in either direction:
			// restating it could widen it, and adding a second one changes what the
			// caller asked for.
			if _, exists := block["cache_control"]; exists {
				return
			}
			block["cache_control"] = promptCacheEphemeral()
			return
		case string:
			if strings.TrimSpace(value) == "" {
				continue
			}
			// A plain string carries no place to hang the marker, so it is rewritten
			// as the single text block it already means.
			message["content"] = []any{map[string]any{
				"type":          "text",
				"text":          value,
				"cache_control": promptCacheEphemeral(),
			}}
			return
		}
	}
}

// promptCacheEphemeral returns the breakpoint marker. It is a fresh map per call
// so no two encoded requests can ever share mutable state.
func promptCacheEphemeral() map[string]any {
	return map[string]any{"type": "ephemeral"}
}

// promptCacheableBlock reports whether a content block type accepts a
// cache_control breakpoint. A block that omits its type is treated as text, which
// is what the block form meant before typed blocks existed.
func promptCacheableBlock(kind string) bool {
	switch kind {
	case "", "text", "image", "tool_use", "document":
		return true
	}
	return false
}

// Completion-budget floor for effort-bearing profiles.
//
// On Chat Completions, `max_completion_tokens` is shared between reasoning and
// the visible answer. opencode v2.0.26 defaults a model with no declared limit
// to output 32000, and its clamp (`min(output, 256000)` after subtracting the
// measured prompt from the context) can shrink the budget further on a long
// turn. With `xhigh`/`max` reasoning that budget can be consumed entirely by
// thinking: a live 7-turn review spent 25,943 tokens on reasoning, produced
// ZERO output tokens, and ended with finish_reason "length", which the
// coordinator correctly refuses as an incomplete review.
//
// The projection now declares the real limits, so a compliant client asks for
// 128k. This floor is the independent defence for any client that still sends
// the runtime default (32000) or a small explicit budget: with reasoning
// enabled it is raised, never lowered.
const (
	// opencode v2.0.26's default `output` limit (Config default `jD.default`).
	runtimeDefaultOutputBudget = 32000
	// The floor below which an effort-bearing turn risks starving its answer.
	reasoningOutputFloor = 64000
	// The budget used when the caller sent the runtime default.
	// Now equal to MaxOutputBudget: the ceiling below caps anything larger,
	// so a separate floor value would be silently dead weight.
	reasoningOutputBudget = MaxOutputBudget
)

// enforceReasoningOutputFloor raises a reasoning profile's completion budget.
// It never touches a profile WITHOUT an effort (no behaviour change for
// non-reasoning models), never invents a field the caller did not send, and
// never lowers an explicit budget — a caller that asked for more keeps it.
func enforceReasoningOutputFloor(profile ResolvedProfile, payload map[string]any) {
	if profile.Effort() == "" {
		return
	}
	for _, field := range []string{"max_completion_tokens", "max_tokens"} {
		raw, present := payload[field]
		if !present {
			continue
		}
		value, ok := numericTokenBudget(raw)
		if !ok || value <= 0 {
			continue
		}
		// Anything BELOW the floor is raised TO the floor. The earlier policy
		// raised only the runtime default and kept every other explicit budget,
		// to protect a bounded diagnostic from becoming a megabyte stream (512
		// raised to 128000). That left the sizes a runtime actually sends: measured
		// across 493 retained requests in two models and two effort levels, the
		// client sends max_completion_tokens=8192 on EVERY turn. Two live turns
		// were then cut at exactly 8,192 output tokens — one produced ZERO content
		// (finish_reason "length", the answer impossible), the other was truncated
		// mid-artifact. A budget below the floor cannot hold a reasoning turn plus
		// an answer, so it is not a meaningful answer budget.
		//
		// The raise target is the FLOOR, not the backstop: 64k instead of 128k,
		// which halves the earlier regression while still bounding the stream, and
		// MaxOutputBudget continues to cap anything above. A budget at or above
		// the floor remains the caller's decision and is never touched.
		switch {
		case value == runtimeDefaultOutputBudget:
			payload[field] = reasoningOutputBudget
		case value < reasoningOutputFloor:
			payload[field] = reasoningOutputFloor
		}
		return
	}
}

// numericTokenBudget accepts the JSON number shapes a decoded body can carry.
func numericTokenBudget(raw any) (int64, bool) {
	switch value := raw.(type) {
	case json.Number:
		parsed, err := value.Int64()
		return parsed, err == nil
	case float64:
		return int64(value), value == float64(int64(value))
	case int:
		return int64(value), true
	case int64:
		return value, true
	default:
		return 0, false
	}
}

// rejectReservedCallerFields refuses a caller-supplied value for any field the
// adapter owns: the model id, authentication, and every parameter the profile
// itself contributes. A caller may not even restate the profile's own effort;
// restating it identically would still make the request's effort ambiguous to
// a later reader.
// CallerReservedKeys are the request fields a caller may never supply: the
// adapter owns the model id and authentication. Note that `messages`,
// `tools`, `stream` and the other structural fields are NOT here — they are
// exactly what a caller sends.
var CallerReservedKeys = []string{
	"model", "api_key", "apiKey", "authorization", "Authorization", "headers", "auth",
}

func rejectReservedCallerFields(profile ResolvedProfile, body map[string]json.RawMessage) error {
	for _, reserved := range CallerReservedKeys {
		if _, present := body[reserved]; present {
			return refuse("request field %q is reserved and may never be supplied by a caller", reserved)
		}
	}
	for _, key := range sortedKeys(profile.Parameters) {
		if _, present := body[key]; present {
			return refuse("request field %q is set by profile %s and may not be overridden by a caller", key, profile.Label())
		}
	}
	return nil
}

// opaqueReasoningKeys are provider-specific reasoning/signature carriers. A
// signature minted by one provider is meaningless (and usually invalid) at the
// other, so a cross-provider fallback strips them instead of forwarding them.
var opaqueReasoningKeys = map[string]bool{
	"reasoning": true, "reasoning_details": true, "thinking": true,
	"signature": true, "provider_metadata": true, "encrypted_content": true,
	"reasoning_content": true,
}

func isOpaqueReasoningKey(key string) bool {
	if opaqueReasoningKeys[key] {
		return true
	}
	if strings.HasPrefix(key, "signature") || strings.HasSuffix(key, "_signature") || strings.HasSuffix(key, "_signature_v2") {
		return true
	}
	return strings.HasPrefix(key, "provider_") && key != "provider_metadata"
}

// StripProviderSignatures removes provider-specific opaque reasoning carriers
// from a caller body so it can be replayed at a different provider. It never
// touches message content, roles, tool calls or tool results: executed tool
// side effects are not replayed or rewritten here.
func StripProviderSignatures(body map[string]json.RawMessage) map[string]json.RawMessage {
	rawMessages, present := body["messages"]
	if !present {
		return body
	}
	var messages []map[string]json.RawMessage
	if err := json.Unmarshal(rawMessages, &messages); err != nil {
		return body
	}
	changed := false
	for _, message := range messages {
		for key := range message {
			if isOpaqueReasoningKey(key) {
				delete(message, key)
				changed = true
			}
		}
	}
	if !changed {
		return body
	}
	encoded, err := json.Marshal(messages)
	if err != nil {
		return body
	}
	out := make(map[string]json.RawMessage, len(body))
	for key, value := range body {
		out[key] = value
	}
	out["messages"] = encoded
	return out
}

// DecodeChatRequest parses a caller body into the field map this adapter
// consumes, refusing a non-object, an empty body, or trailing content.
func DecodeChatRequest(data []byte) (map[string]json.RawMessage, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, refuse("request body is empty")
	}
	var fields map[string]json.RawMessage
	decoder := json.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(&fields); err != nil || fields == nil {
		return nil, refuse("request body must be a JSON object of Chat Completions fields")
	}
	if decoder.More() {
		return nil, refuse("request body has trailing content")
	}
	return fields, nil
}

func sortedKeys(values map[string]any) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// readRequestBody reads a bounded caller body. A gateway request is a chat
// completion, never a file upload; 16 MiB is the same bound the router applies
// to an upstream response.
func readRequestBody(r *http.Request) []byte {
	data, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		return nil
	}
	return data
}

// MaxOutputBudget is the hard ceiling on a single completion. The reviewer was
// asking for 128000, which an `xhigh` reasoning profile can spend on a
// multi-minute, multi-megabyte stream; a stream that long has minutes in which
// to break, and when it breaks after content is committed the caller receives a
// truncated answer rather than a usable one. Bounding the budget bounds the
// stream. This is a ceiling, never a floor: a smaller explicit ask is untouched.
// MaxOutputBudget is a BACKSTOP, deliberately set where it does not bind in
// normal operation: it must agree with the projection the coordinator declares
// (128000), so the gateway never silently second-guesses an explicit caller
// budget. At 64000 it halved that declaration, which is the same defect as the
// old reasoning floor — quietly overruling the caller — and it made a long
// xhigh review more likely to spend its whole allowance on reasoning and emit
// nothing (execution_error, findings 0).
const MaxOutputBudget = 128000

// enforceOutputCeiling clamps a completion budget that exceeds MaxOutputBudget.
// It never raises a value, never invents a field, and logs through the same
// routing record as everything else via the caller's attempt.
func enforceOutputCeiling(payload map[string]any) {
	for _, field := range []string{"max_completion_tokens", "max_tokens"} {
		raw, present := payload[field]
		if !present {
			continue
		}
		value, ok := numericTokenBudget(raw)
		if !ok || value <= MaxOutputBudget {
			continue
		}
		payload[field] = float64(MaxOutputBudget)
		return
	}
}
