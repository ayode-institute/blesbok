// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"sort"
	"strings"
	"time"
)

func optionalAttemptContext(parent context.Context, maximum time.Duration) (context.Context, context.CancelFunc) {
	if maximum > 0 {
		return context.WithTimeout(parent, maximum)
	}
	return context.WithCancel(parent)
}

func (g *contentCommitGate) recordProgress() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.committed && !g.expired.Load() {
		g.lastProgress = time.Now()
	}
}

// Serialize progress and expiry with commitment; publish expiry before closing.
func (g *contentCommitGate) expireInactive(idle time.Duration, closeBody func()) time.Duration {
	g.mu.Lock()
	if g.committed || g.expired.Load() {
		g.mu.Unlock()
		return 0
	}
	remaining := idle - time.Since(g.lastProgress)
	if remaining > 0 {
		g.mu.Unlock()
		return remaining
	}
	g.expired.Store(true)
	g.mu.Unlock()
	closeBody()
	return 0
}

type reasoningProgress struct {
	seen             map[[32]byte]struct{}
	last             [32]byte
	includeGenerated bool
}

func newReasoningProgress() *reasoningProgress {
	return &reasoningProgress{seen: map[[32]byte]struct{}{}}
}

// newModelProgress also observes generated answers and tool arguments after
// stream commitment, so callers do not mistake active generation for a stall.
func newModelProgress() *reasoningProgress {
	p := newReasoningProgress()
	p.includeGenerated = true
	return p
}

// Only distinct nonempty semantic text counts. Metadata, signatures, role,
// usage, comments and repeated frames never renew the inactivity window.
func (p *reasoningProgress) observe(payload []byte) bool {
	var envelope struct {
		Choices []struct {
			Delta map[string]json.RawMessage `json:"delta"`
		} `json:"choices"`
	}
	if json.Unmarshal(payload, &envelope) != nil {
		return false
	}
	texts := map[string]bool{}
	add := func(raw json.RawMessage, kind string) {
		var text string
		if json.Unmarshal(raw, &text) == nil && strings.TrimSpace(text) != "" {
			texts[kind+"\x00"+text] = true
		}
	}
	for _, choice := range envelope.Choices {
		if p.includeGenerated {
			add(choice.Delta["content"], "content")
			var calls []struct {
				Function struct {
					Arguments json.RawMessage `json:"arguments"`
				} `json:"function"`
			}
			if json.Unmarshal(choice.Delta["tool_calls"], &calls) == nil {
				for _, call := range calls {
					add(call.Function.Arguments, "tool_arguments")
				}
			}
		}
		for _, key := range []string{"reasoning", "reasoning_content", "thinking"} {
			add(choice.Delta[key], "reasoning")
		}
		var details []struct {
			Text string `json:"text"`
		}
		if json.Unmarshal(choice.Delta["reasoning_details"], &details) == nil {
			for _, detail := range details {
				if strings.TrimSpace(detail.Text) != "" {
					texts["reasoning\x00"+detail.Text] = true
				}
			}
		}
	}
	if len(texts) == 0 || len(p.seen) >= 100000 {
		return false
	}
	ordered := make([]string, 0, len(texts))
	for text := range texts {
		ordered = append(ordered, text)
	}
	sort.Strings(ordered)
	data, _ := json.Marshal(ordered)
	fingerprint := sha256.Sum256(data)
	if _, exists := p.seen[fingerprint]; exists {
		return false
	}
	p.seen[fingerprint] = struct{}{}
	p.last = fingerprint
	return true
}
