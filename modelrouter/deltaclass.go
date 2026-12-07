// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"encoding/json"
	"strings"
	"unicode/utf8"
)

// DeltaCounts is what one provider frame contributed, by class.
//
// The three classes are exhaustive on purpose: there is no "other" bucket, because a
// bucket that can absorb a keep-alive is a bucket that can hide a stalled stream. A frame
// that carries no model output is not classed at all — it is a frame, and `Required`
// records whether it should have produced something.
type DeltaCounts struct {
	// Reasoning, Content and ToolArgs are RUNE counts of model output, never
	// transport bytes. A 14-byte keep-alive is 0 runes of output; a 430-byte
	// delta carrying content is 430.
	Reasoning int64
	Content   int64
	ToolArgs  int64
	// Required is true when the frame presented a choice's delta at all, which is
	// what distinguishes "the provider sent us a heartbeat" from "the provider
	// sent us a delta and it was empty".
	Required bool
	// FinishReason is the provider's own declared reason, when this frame carried
	// one. It is the only terminal signal an agent-log finish row may cite.
	FinishReason string
}

// Output reports the frame's total model output in runes.
func (d DeltaCounts) Output() int64 { return d.Reasoning + d.Content + d.ToolArgs }

// FrameIdentity names one provider frame: the request it belongs to and its ordinal
// WITHIN that request. Identity — not payload — is what decides whether a frame counts.
//
// Two byte-identical payloads on two distinct frames are two pieces of output: a model
// repeating itself still did the work. The same frame delivered three times is one piece:
// the record sinks of a gateway see the same frame more than once, and deduplicating on
// content instead conflates those two cases in the direction that loses work.
type FrameIdentity struct {
	RequestID string
	Ordinal   int
}

// DeltaPayload is the minimal OpenAI-compatible shape the classifier reads. A provider is
// free to send more; nothing else is interpreted, and no payload text is retained.
type DeltaPayload struct {
	Choices []struct {
		Delta struct {
			Content          string `json:"content"`
			Reasoning        string `json:"reasoning"`
			ReasoningContent string `json:"reasoning_content"`
			Thinking         string `json:"thinking"`
			ReasoningDetails []struct {
				Text string `json:"text"`
			} `json:"reasoning_details"`
			ToolCalls []struct {
				Function struct {
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
}

// ClassifyDelta counts one completed SSE event's payload by class.
//
// The caller passes the CONCATENATED `data:` payload of one blank-line-terminated event,
// not one line of it: a multi-line event is one frame, and counting per line would inflate
// both the frame count and any class whose text happened to span the split.
//
// A payload that is not JSON, or that carries no `choices` array, is an error: silence is
// not the same fact as "no output", and a caller that swallowed it could not tell a
// provider sending keep-alives from a recorder that had stopped working.
func ClassifyDelta(payload []byte) (DeltaCounts, error) {
	var counts DeltaCounts
	trimmed := strings.TrimSpace(string(payload))
	if trimmed == "" {
		return counts, nil
	}
	if trimmed == "[DONE]" {
		return counts, nil
	}
	var document DeltaPayload
	if err := json.Unmarshal([]byte(trimmed), &document); err != nil {
		return counts, refuse("provider frame is not readable JSON: %v", err)
	}
	if document.Choices == nil {
		// A usage-only or role-only body has no choices array; it is a frame with
		// no output, not a malformed frame.
		return counts, nil
	}
	for _, choice := range document.Choices {
		counts.Required = true
		delta := choice.Delta
		counts.Content += int64(utf8.RuneCountInString(delta.Content))
		counts.Reasoning += int64(utf8.RuneCountInString(delta.Reasoning))
		counts.Reasoning += int64(utf8.RuneCountInString(delta.ReasoningContent))
		counts.Reasoning += int64(utf8.RuneCountInString(delta.Thinking))
		for _, detail := range delta.ReasoningDetails {
			counts.Reasoning += int64(utf8.RuneCountInString(detail.Text))
		}
		for _, call := range delta.ToolCalls {
			counts.ToolArgs += int64(utf8.RuneCountInString(call.Function.Arguments))
		}
		if choice.FinishReason != nil && *choice.FinishReason != "" {
			counts.FinishReason = *choice.FinishReason
		}
	}
	return counts, nil
}

// IdentitySet is the gate that decides whether a frame is new, bounded so a long run
// cannot grow it without limit. It is not safe for concurrent use; the registry entry that
// owns it is.
type IdentitySet struct {
	seen  map[FrameIdentity]struct{}
	order []FrameIdentity
	limit int
}

// DefaultIdentityLimit bounds one scope's identity set. It matches the content-dedupe
// bound the registry already keeps, so one scope cannot be cheaper to exhaust than the
// other.
const DefaultIdentityLimit = 100_000

// NewIdentitySet returns an empty gate with the given bound (0 means the default).
func NewIdentitySet(limit int) *IdentitySet {
	if limit <= 0 {
		limit = DefaultIdentityLimit
	}
	return &IdentitySet{seen: map[FrameIdentity]struct{}{}, limit: limit}
}

// Admit records a frame and reports whether it is new. The first occurrence is admitted;
// every later occurrence of the SAME identity is not, however identical or different its
// payload is.
func (s *IdentitySet) Admit(identity FrameIdentity) bool {
	if _, known := s.seen[identity]; known {
		return false
	}
	s.seen[identity] = struct{}{}
	s.order = append(s.order, identity)
	if len(s.order) > s.limit {
		drop := s.order[0]
		s.order = s.order[1:]
		delete(s.seen, drop)
	}
	return true
}

// Len reports how many identities the gate currently holds.
func (s *IdentitySet) Len() int { return len(s.seen) }
