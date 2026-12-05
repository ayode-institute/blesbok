// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"strings"
	"testing"
)

func TestStreamBodyLimitAfterContent(t *testing.T) {
	const frame = "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\n"
	limits := DefaultTimeouts()
	limits.StreamBody = int64(len(frame) * 2)
	input := strings.NewReader(strings.Repeat(frame, 20) + "data: [DONE]\n\n")
	var output strings.Builder
	stats := &StreamStats{}
	written, err := copyUpstreamStreamTraced(input, &output, nil, limits, nil, ResolvedProfile{}, stats)
	diagnostic := StreamDiagnostic(err)
	if diagnostic == nil || diagnostic.Kind != "response_body_limit" {
		t.Fatalf("stream escaped byte bound: written=%d read=%d err=%v", written, stats.BytesReceived, err)
	}
	if written == 0 || int64(written) > limits.StreamBody || int64(stats.BytesReceived) != limits.StreamBody+1 || strings.Contains(output.String(), "[DONE]") {
		t.Fatalf("incorrect partial response: written=%d stats=%+v output=%q", written, stats, output.String())
	}
}

func TestStreamBodyLimitControls(t *testing.T) {
	const frame = "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\n"
	for _, tc := range []struct {
		name, input string
		limit       int64
		wantLimit   bool
	}{
		{"within-bound", frame + "data: [DONE]\n\n", 1024, false},
		{"exact-wire-bound", frame + "data: [DONE]\n\n", int64(len(frame + "data: [DONE]\n\n")), false},
		{"unterminated-large-line", frame + strings.Repeat("x", 4096), 256, true},
		{"before-content", strings.Repeat("data: {}\n\n", 256), 128, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := DefaultTimeouts()
			limits.StreamBody = tc.limit
			var output strings.Builder
			stats := &StreamStats{}
			_, err := copyUpstreamStreamTraced(strings.NewReader(tc.input), &output, nil, limits, nil, ResolvedProfile{}, stats)
			diagnostic := StreamDiagnostic(err)
			if tc.wantLimit {
				if diagnostic == nil || diagnostic.Kind != StreamFailureResponseLimit || int64(stats.BytesReceived) != tc.limit+1 || stats.Terminal != "response_limit" {
					t.Fatalf("wrong bound outcome: %+v %v", stats, err)
				}
			} else if err != nil || stats.Terminal != "done" {
				t.Fatalf("valid stream refused: %+v %v", stats, err)
			}
		})
	}
}

func TestStreamBodyLimitConfiguration(t *testing.T) {
	for _, n := range []int64{-1, 1<<63 - 1} {
		limits := DefaultTimeouts()
		limits.StreamBody = n
		if limits.Validate() == nil || limits.EffectiveStreamBodyLimit() != DefaultStreamBodyBytes {
			t.Fatalf("unsafe configuration accepted: %d", n)
		}
	}
	for _, n := range []int64{0, 1024} {
		limits := DefaultTimeouts()
		limits.StreamBody = n
		if err := limits.Validate(); err != nil {
			t.Fatal(err)
		}
		expected := n
		if expected == 0 {
			expected = DefaultStreamBodyBytes
		}
		if limits.EffectiveStreamBodyLimit() != expected || GatewayDeadlinesFromTimeouts(limits).StreamBodyBytes != expected {
			t.Fatal("effective limit not recorded")
		}
	}
}

func TestStreamBodyLimitBeforeContentPreservesFallback(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "synthetic-vercel")
	t.Setenv("OPENROUTER_API_KEY", "synthetic-openrouter")
	limits := DefaultTimeouts()
	limits.StreamBody = 1024
	recorder, dir := attemptTrace(t)
	router := overflowRouter(t, overflowFrameOfSize(t, 2048), sseStream, &limits, WithAttemptRecorder(recorder.AppendAttemptRecord))
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err != nil {
		t.Fatalf("local stream bound disabled fallback: %v", err)
	}
	records := readAttemptRecords(t, dir)
	if len(records) != 2 || records[0].Failure != FailureResponseBufferOverflow || records[0].Outcome != "fallback" || records[0].Error == nil || records[0].Error.Kind != StreamFailureResponseLimit {
		t.Fatalf("wrong boundary attribution: %+v", records)
	}
	if result.Meta.Provider != "openrouter" || !result.Meta.Fallback {
		t.Fatalf("wrong fallback: %+v", result.Meta)
	}
	if until, cooling := router.CooldownUntil("vercel", ""); cooling {
		t.Fatalf("local byte bound penalized provider until %s", until)
	}
}
