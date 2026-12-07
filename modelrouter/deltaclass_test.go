// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"testing"
)

// Each class is read from the field the providers actually use, and only from it.
// The fixture set is the discriminator the liveness rule rests on: reasoning-only and
// tool-args-only streams must both be visibly working.
func TestClassifyDeltaCountsEachClass(t *testing.T) {
	cases := map[string]struct {
		payload string
		want    DeltaCounts
	}{
		"reasoning": {
			payload: `{"choices":[{"delta":{"reasoning":"thinking hard"}}]}`,
			want:    DeltaCounts{Reasoning: 13, Required: true},
		},
		"reasoning_content": {
			payload: `{"choices":[{"delta":{"reasoning_content":"hmm"}}]}`,
			want:    DeltaCounts{Reasoning: 3, Required: true},
		},
		"thinking": {
			payload: `{"choices":[{"delta":{"thinking":"why"}}]}`,
			want:    DeltaCounts{Reasoning: 3, Required: true},
		},
		"reasoning_details": {
			payload: `{"choices":[{"delta":{"reasoning_details":[{"text":"one"},{"text":"two"}]}}]}`,
			want:    DeltaCounts{Reasoning: 6, Required: true},
		},
		"content": {
			payload: `{"choices":[{"delta":{"content":"hello"}}]}`,
			want:    DeltaCounts{Content: 5, Required: true},
		},
		"tool_args": {
			payload: `{"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"{\"a\":1}"}}]}}]}`,
			want:    DeltaCounts{ToolArgs: 7, Required: true},
		},
		"finish reason": {
			payload: `{"choices":[{"delta":{},"finish_reason":"stop"}]}`,
			want:    DeltaCounts{Required: true, FinishReason: "stop"},
		},
		"empty delta is a frame without output": {
			payload: `{"choices":[{"delta":{}}]}`,
			want:    DeltaCounts{Required: true},
		},
		"usage-only body is not output": {
			payload: `{"usage":{"total_tokens":9}}`,
			want:    DeltaCounts{},
		},
		"done marker is not output": {
			payload: `[DONE]`,
			want:    DeltaCounts{},
		},
		"blank payload is not output": {
			payload: `   `,
			want:    DeltaCounts{},
		},
	}
	for label, tc := range cases {
		t.Run(label, func(t *testing.T) {
			got, err := ClassifyDelta([]byte(tc.payload))
			if err != nil {
				t.Fatalf("classify: %v", err)
			}
			if got != tc.want {
				t.Fatalf("counts = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// Characters, not bytes: a multi-byte delta must not be counted as three-or-four
// "characters" per glyph, or the progress counter would tick faster for non-ASCII prose.
func TestClassifyDeltaCountsRunes(t *testing.T) {
	counts, err := ClassifyDelta([]byte(`{"choices":[{"delta":{"content":"héllo→"}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if counts.Content != 6 {
		t.Fatalf("content = %d runes, want 6 (bytes would be %d)", counts.Content,
			len("héllo→"))
	}
}

// A multi-line SSE event is ONE frame: the caller concatenates its data lines before
// classifying, so a JSON body split across two lines still counts once, and a string
// split mid-rune is not counted twice.
func TestClassifyDeltaReadsAConcatenatedEvent(t *testing.T) {
	// Two `data:` lines of one event, joined the way the SSE reader joins them:
	// with a newline BETWEEN tokens. The result is still one JSON document.
	payload := `{"choices":[{"delta":` + "\n" + `{"content":"one two"}}]}`
	counts, err := ClassifyDelta([]byte(payload))
	if err != nil {
		t.Fatalf("classify: %v", err)
	}
	if counts.Content != 7 {
		t.Fatalf("content = %d, want 7", counts.Content)
	}
}

// A malformed frame is an error, never a zero: "no output" and "unreadable" are different
// facts, and a recorder that conflated them could not report its own failure.
func TestClassifyDeltaRefusesAMalformedFrame(t *testing.T) {
	if _, err := ClassifyDelta([]byte(`{"choices":[{"delta":`)); err == nil {
		t.Fatal("a truncated frame was read as no output")
	}
}

// Identity is the gate. The same frame three times is one unit of work; two frames with
// byte-identical payloads are two, because the model did the work twice.
func TestIdentitySetAdmitsByFrameNotByPayload(t *testing.T) {
	gate := NewIdentitySet(0)
	first := FrameIdentity{RequestID: "req-1", Ordinal: 7}
	if !gate.Admit(first) {
		t.Fatal("the first occurrence was refused")
	}
	if gate.Admit(first) {
		t.Fatal("a replayed frame was admitted as new work")
	}
	if gate.Admit(first) {
		t.Fatal("a thrice-delivered frame was admitted as new work")
	}
	// A different frame, even for an identical payload, is new.
	if !gate.Admit(FrameIdentity{RequestID: "req-1", Ordinal: 8}) {
		t.Fatal("a distinct frame was refused")
	}
	// A different request restarts the ordinals.
	if !gate.Admit(FrameIdentity{RequestID: "req-2", Ordinal: 7}) {
		t.Fatal("a frame from a new request was refused")
	}
	if gate.Len() != 3 {
		t.Fatalf("gate holds %d identities, want 3", gate.Len())
	}
}

// The gate is bounded: a long run must not grow it without limit, and the bound must drop
// the OLDEST identity rather than refuse new work.
func TestIdentitySetIsBounded(t *testing.T) {
	gate := NewIdentitySet(2)
	gate.Admit(FrameIdentity{RequestID: "r", Ordinal: 1})
	gate.Admit(FrameIdentity{RequestID: "r", Ordinal: 2})
	gate.Admit(FrameIdentity{RequestID: "r", Ordinal: 3})
	if gate.Len() != 2 {
		t.Fatalf("gate holds %d identities, want 2", gate.Len())
	}
	if gate.Admit(FrameIdentity{RequestID: "r", Ordinal: 4}) != true {
		t.Fatal("the gate refused new work at its bound")
	}
	if gate.Admit(FrameIdentity{RequestID: "r", Ordinal: 3}) {
		t.Fatal("the newest identity was evicted instead of the oldest")
	}
}

// A stream that carries only keep-alives must produce zero class characters while still
// being counted as frames — the fact the liveness rule depends on in the other direction.
func TestKeepAliveFramesCarryNoOutput(t *testing.T) {
	// An SSE comment line never reaches the classifier: it is a frame the caller
	// counts, and it carries no JSON body. These are the frames that DO reach it.
	payloads := []string{
		``, `[DONE]`, `{"choices":[{"delta":{}}]}`, `{"usage":{"total_tokens":3}}`,
	}
	var output int64
	for _, payload := range payloads {
		counts, err := ClassifyDelta([]byte(payload))
		if err != nil {
			t.Fatalf("%q: %v", payload, err)
		}
		output += counts.Output()
	}
	if output != 0 {
		t.Fatalf("keep-alives contributed %d characters of output", output)
	}
}
