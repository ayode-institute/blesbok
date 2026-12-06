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

// The measured incident: a provider ended a 25-minute turn with
// `finish_reason:"error"`, we forwarded those bytes verbatim, the client reacted by
// closing, and the record concluded "our side walked away" on all three fields —
// `failure: partial_stream`, `terminal: none`, `error.kind: parent_canceled`.
func TestAProviderErrorFrameIsTheTerminalAndTheCause(t *testing.T) {
	stats := &StreamStats{}
	recordStreamFinish(stats, []byte(`{"choices":[{"delta":{"content":"","role":"assistant"},"finish_reason":"error"}],"id":"gen-1796501261-tuiHrzTCnnYAWFhSka3d","provider":"Cohere","model":"deepseek/deepseek-v4.1-flash-1017"}`))
	if stats.TerminalFrame == nil {
		t.Fatal("the provider's error frame was not recorded as terminal")
	}
	frame := stats.TerminalFrame
	if frame.Kind != "error" || frame.Source != "upstream" {
		t.Fatalf("frame = %+v", frame)
	}
	if frame.FrameID != "gen-1796501261-tuiHrzTCnnYAWFhSka3d" || frame.Provider != "Cohere" || frame.Model != "deepseek/deepseek-v4.1-flash-1017" {
		t.Fatalf("the frame lost the provider's own identifiers: %+v", frame)
	}

	// The caller was canceled — but only after the frame reached it. The frame is
	// the cause, and the classification must say so.
	facts := attemptFacts{
		Outcome: "partial", Failure: "partial_stream",
		ParentState: ContextState{State: "canceled"},
		Stats:       stats,
	}
	if kind := attemptFailureKind(facts); kind != "provider_error" {
		t.Fatalf("failure kind = %q; a provider error frame must not be recorded as the caller's cancellation", kind)
	}
}

// Without an upstream terminal frame the old ordering still holds: a caller that
// leaves first is the cause.
func TestACallerCancellationWithoutAFrameStaysParentCanceled(t *testing.T) {
	facts := attemptFacts{
		Outcome: "partial", Failure: "partial_stream",
		ParentState: ContextState{State: "canceled"},
		Stats:       &StreamStats{Terminal: "none"},
	}
	if kind := attemptFailureKind(facts); kind != "parent_canceled" {
		t.Fatalf("failure kind = %q; want parent_canceled", kind)
	}
}

// A normal ending is not an error: stop and length keep their own classification.
func TestANormalTerminalFrameDoesNotBecomeAProviderError(t *testing.T) {
	stats := &StreamStats{}
	recordStreamFinish(stats, []byte(`{"choices":[{"finish_reason":"length"}],"id":"gen-1"}`))
	if stats.TerminalFrame == nil || stats.TerminalFrame.Kind != "length" {
		t.Fatalf("a length frame was not recorded: %+v", stats.TerminalFrame)
	}
	facts := attemptFacts{ParentState: ContextState{State: "canceled"}, Stats: stats}
	if kind := attemptFailureKind(facts); kind != "parent_canceled" {
		t.Fatalf("failure kind = %q; a length frame is not a provider error", kind)
	}
}

// The frame is written on the record, so an investigator reads the provider's own
// ending rather than re-deriving it from payloads.
func TestTheAttemptRecordCarriesTheTerminalFrame(t *testing.T) {
	record := ErrorRecord{Terminal: "none",
		TerminalFrame: &TerminalFrame{Kind: "error", Source: "upstream", FrameID: "gen-1", Provider: "Cohere"}}
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"terminal_frame"`, `"kind":"error"`, `"source":"upstream"`, `"frameId":"gen-1"`} {
		if !strings.Contains(string(encoded), want) {
			t.Fatalf("record does not carry %s: %s", want, encoded)
		}
	}
}
