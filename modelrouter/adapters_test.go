// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"encoding/json"
	"strings"
	"testing"
)

func decodePayload(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		t.Fatalf("payload is not JSON: %v", err)
	}
	return payload
}

func TestBuildChatRequestStampsModelMergesParametersAndAuthenticates(t *testing.T) {
	t.Setenv("OPENROUTER_API_KEY", "openrouter-secret")
	cfg := mustParse(t, testConfigJSON)
	profile, err := cfg.Resolve("orchestrator", 1)
	if err != nil {
		t.Fatal(err)
	}
	body := map[string]json.RawMessage{
		"messages":            json.RawMessage(`[{"role":"user","content":"review this"}]`),
		"tools":               json.RawMessage(`[{"type":"function","function":{"name":"read"}}]`),
		"tool_choice":         json.RawMessage(`"auto"`),
		"parallel_tool_calls": json.RawMessage(`true`),
		"stream":              json.RawMessage(`false`),
		"stream_options":      json.RawMessage(`{"include_usage":true}`),
		"temperature":         json.RawMessage(`0.2`),
		"response_format":     json.RawMessage(`{"type":"json_object"}`),
		"seed":                json.RawMessage(`42`),
		"store":               json.RawMessage(`false`),
	}
	request, err := BuildChatRequest(profile, body)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if request.Endpoint != "https://openrouter.ai/api/v1/chat/completions" {
		t.Fatalf("endpoint = %q", request.Endpoint)
	}
	if request.Headers.Get("Authorization") != "Bearer openrouter-secret" {
		t.Fatalf("authorization = %q", request.Headers.Get("Authorization"))
	}
	if request.Headers.Get("Content-Type") != "application/json" || request.Headers.Get("Accept") != "application/json" {
		t.Fatalf("headers = %#v", request.Headers)
	}
	payload := decodePayload(t, request.Payload)
	if payload["model"] != "deepseek/deepseek-v4.1-flash-1017" {
		t.Fatalf("model = %#v; the transmitted model must be the exact API id", payload["model"])
	}
	reasoning, ok := payload["reasoning"].(map[string]any)
	if !ok || reasoning["effort"] != "max" {
		t.Fatalf("reasoning = %#v", payload["reasoning"])
	}
	// Effort never rides in the model id.
	if strings.Contains(payload["model"].(string), "effort") || strings.Contains(payload["model"].(string), "#") {
		t.Fatalf("model id carries effort: %v", payload["model"])
	}
	// Every allowlisted passthrough field survives unchanged.
	if payload["tool_choice"] != "auto" || payload["parallel_tool_calls"] != true || payload["seed"].(float64) != 42 {
		t.Fatalf("passthrough fields = %#v", payload)
	}
	if _, ok := payload["stream_options"].(map[string]any); !ok {
		t.Fatalf("stream_options = %#v", payload["stream_options"])
	}
	// The caller body was not mutated.
	if _, present := body["model"]; present {
		t.Fatal("BuildChatRequest mutated the caller body")
	}
}

func TestBuildChatRequestStreamingAcceptHeader(t *testing.T) {
	t.Setenv("OPENROUTER_API_KEY", "openrouter-secret")
	cfg := mustParse(t, testConfigJSON)
	profile, _ := cfg.Resolve("orchestrator", 1)
	request, err := BuildChatRequest(profile, map[string]json.RawMessage{
		"messages": json.RawMessage(`[{"role":"user","content":"hi"}]`),
		"stream":   json.RawMessage(`true`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !request.Stream || request.Headers.Get("Accept") != "text/event-stream" {
		t.Fatalf("stream request = %#v", request)
	}
}

func TestBuildChatRequestRefusesCallerOverridesAndUnknownFields(t *testing.T) {
	t.Setenv("OPENROUTER_API_KEY", "openrouter-secret")
	cfg := mustParse(t, testConfigJSON)
	profile, _ := cfg.Resolve("orchestrator", 1)
	messages := json.RawMessage(`[{"role":"user","content":"hi"}]`)
	cases := map[string]struct {
		body map[string]json.RawMessage
		want string
	}{
		"model":       {map[string]json.RawMessage{"messages": messages, "model": json.RawMessage(`"other/model"`)}, `request field "model" is reserved`},
		"reasoning":   {map[string]json.RawMessage{"messages": messages, "reasoning": json.RawMessage(`{"effort":"low"}`)}, `request field "reasoning" is set by profile`},
		"auth":        {map[string]json.RawMessage{"messages": messages, "api_key": json.RawMessage(`"x"`)}, `request field "api_key" is reserved`},
		"unknown":     {map[string]json.RawMessage{"messages": messages, "logprobs": json.RawMessage(`true`)}, `request field "logprobs" is not supported`},
		"no messages": {map[string]json.RawMessage{"user": json.RawMessage(`"u"`)}, `request field "messages" is required`},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := BuildChatRequest(profile, testCase.body); err == nil || !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("error = %v; want %q", err, testCase.want)
			}
		})
	}
	// A profile with a parameter the caller also sends is refused even when the
	// value would be identical.
	withTemperature := strings.Replace(testConfigJSON, `"reasoning": {"effort": "max"}`, `"reasoning": {"effort": "max"}, "temperature": 0.5`, 1)
	tempCfg := mustParse(t, withTemperature)
	tempProfile, _ := tempCfg.Resolve("orchestrator", 0)
	if _, err := BuildChatRequest(tempProfile, map[string]json.RawMessage{"messages": messages, "temperature": json.RawMessage(`0.5`)}); err == nil {
		t.Fatal("caller override of a profile parameter accepted")
	}
}

func TestBuildChatRequestRequiresMessagesAndKeyEnv(t *testing.T) {
	t.Setenv("OPENROUTER_API_KEY", "openrouter-secret")
	cfg := mustParse(t, testConfigJSON)
	profile, _ := cfg.Resolve("orchestrator", 1)
	if _, err := BuildChatRequest(profile, map[string]json.RawMessage{}); err == nil || !strings.Contains(err.Error(), `"messages" is required`) {
		t.Fatalf("missing messages: %v", err)
	}
	profile.APIKeyEnv = ""
	if _, err := BuildChatRequest(profile, map[string]json.RawMessage{"messages": json.RawMessage(`[]`)}); err == nil {
		t.Fatal("profile without api_key_env accepted")
	}
	// A missing credential drops the header rather than sending an empty one;
	// the router treats the profile as unavailable before it gets this far.
	t.Setenv("OPENROUTER_API_KEY", "")
	profile.APIKeyEnv = "OPENROUTER_API_KEY"
	request, err := BuildChatRequest(profile, map[string]json.RawMessage{"messages": json.RawMessage(`[]`)})
	if err != nil {
		t.Fatal(err)
	}
	if request.Headers.Get("Authorization") != "" {
		t.Fatalf("empty credential produced authorization %q", request.Headers.Get("Authorization"))
	}
}

func TestStripProviderSignaturesKeepsContentAndToolResults(t *testing.T) {
	body := map[string]json.RawMessage{
		"messages": json.RawMessage(`[
          {"role":"assistant","content":"text","reasoning":"hidden","reasoning_details":[{"signature":"abc"}],"thinking":{"type":"x"},"provider_metadata":{"a":1},"signature_v2":"s"},
          {"role":"assistant","content":null,"tool_calls":[{"id":"t1","function":{"name":"read","arguments":"{}"}}],"encrypted_content":"opaque"},
          {"role":"tool","tool_call_id":"t1","content":"file body"}
        ]`),
		"temperature": json.RawMessage(`0.1`),
	}
	stripped := StripProviderSignatures(body)
	var messages []map[string]json.RawMessage
	if err := json.Unmarshal(stripped["messages"], &messages); err != nil {
		t.Fatal(err)
	}
	if len(messages) != 3 {
		t.Fatalf("messages = %d", len(messages))
	}
	for _, key := range []string{"reasoning", "reasoning_details", "thinking", "provider_metadata", "signature_v2", "encrypted_content"} {
		if _, present := messages[0][key]; present {
			t.Fatalf("message 0 kept %q", key)
		}
		if _, present := messages[1][key]; present {
			t.Fatalf("message 1 kept %q", key)
		}
	}
	if string(messages[0]["content"]) != `"text"` || string(messages[1]["tool_calls"]) == "" || string(messages[2]["content"]) != `"file body"` {
		t.Fatalf("content or tool results were altered: %#v", messages)
	}
	if string(stripped["temperature"]) != "0.1" {
		t.Fatal("unrelated request fields were altered")
	}
	// Nothing to strip: the original map is returned untouched.
	untouched := map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":"hi"}]`)}
	if got := StripProviderSignatures(untouched); string(got["messages"]) != string(untouched["messages"]) {
		t.Fatal("signature stripping rewrote a clean body")
	}
}

func TestDecodeChatRequestRefusals(t *testing.T) {
	if _, err := DecodeChatRequest(nil); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("empty body: %v", err)
	}
	if _, err := DecodeChatRequest([]byte(`[]`)); err == nil {
		t.Fatal("array body accepted")
	}
	fields, err := DecodeChatRequest([]byte(`{"model":"a/b","messages":[]}`))
	if err != nil || string(fields["model"]) != `"a/b"` {
		t.Fatalf("decode: %#v %v", fields, err)
	}
}

// TestReasoningOutputFloor covers the second live defect: on Chat
// Completions `max_completion_tokens` is shared between reasoning and the
// answer, so opencode v2.0.26's default 32000 budget let an `xhigh` turn spend
// every token on thinking (finish_reason "length", zero visible output).
// Effort-bearing profiles get a floor; everything else is untouched.
func TestReasoningOutputFloor(t *testing.T) {
	t.Setenv("OPENROUTER_API_KEY", "openrouter-secret")
	cfg := mustParse(t, testConfigJSON)

	// effort-bearing profile (orchestrator/openrouter deepseek-flash-max, effort max)
	reasoningProfile, err := cfg.Resolve("orchestrator", 1)
	if err != nil {
		t.Fatal(err)
	}
	if reasoningProfile.Effort() == "" {
		t.Fatal("fixture profile has no effort")
	}
	cases := []struct {
		name  string
		field string
		value json.RawMessage
		want  any
	}{
		{"runtime default budget floored to the backstop", "max_completion_tokens", json.RawMessage(`32000`), float64(128000)},
		// A budget below the floor cannot hold a reasoning turn plus an answer.
		// Measured: the client sends 8192 on every turn, and two live turns were
		// cut at exactly 8,192 output tokens — one with zero content.
		{"explicit budget below the floor is raised to the floor", "max_completion_tokens", json.RawMessage(`4096`), float64(64000)},
		{"explicit budget below the floor is raised to the floor (60000)", "max_completion_tokens", json.RawMessage(`60000`), float64(64000)},
		{"explicit budget below the 128000 backstop is KEPT", "max_completion_tokens", json.RawMessage(`90000`), float64(90000)},
		{"legacy max_tokens floored too", "max_tokens", json.RawMessage(`32000`), float64(128000)},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			body := map[string]json.RawMessage{
				"messages":     json.RawMessage(`[{"role":"user","content":"x"}]`),
				testCase.field: testCase.value,
			}
			request, err := BuildChatRequest(reasoningProfile, body)
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			payload := decodePayload(t, request.Payload)
			if payload[testCase.field] != testCase.want {
				t.Fatalf("%s = %#v; want %#v", testCase.field, payload[testCase.field], testCase.want)
			}
		})
	}

	// No budget field at all: the adapter never invents one.
	request, err := BuildChatRequest(reasoningProfile, map[string]json.RawMessage{
		"messages": json.RawMessage(`[{"role":"user","content":"x"}]`),
	})
	if err != nil {
		t.Fatal(err)
	}
	payload := decodePayload(t, request.Payload)
	for _, field := range []string{"max_completion_tokens", "max_tokens"} {
		if _, present := payload[field]; present {
			t.Fatalf("%s was invented: %#v", field, payload)
		}
	}

	// A profile WITHOUT an effort keeps the caller's budget verbatim: the
	// effort-less representation must not change for non-reasoning models.
	effortless, err := cfg.Resolve("implementer", 0)
	if err != nil {
		t.Fatal(err)
	}
	if effortless.Effort() != "" {
		t.Fatal("fixture profile unexpectedly has an effort")
	}
	request, err = BuildChatRequest(effortless, map[string]json.RawMessage{
		"messages":              json.RawMessage(`[{"role":"user","content":"x"}]`),
		"max_completion_tokens": json.RawMessage(`32000`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := decodePayload(t, request.Payload)["max_completion_tokens"]; got != float64(32000) {
		t.Fatalf("effort-less profile budget changed to %#v", got)
	}
}
