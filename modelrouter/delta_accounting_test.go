// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"
)

// oneHourTimeouts keeps the watchdogs out of these fixtures: they are about
// ACCOUNTING, and a timer firing mid-test would confuse a count with a failure.
func oneHourTimeouts() Timeouts {
	return Timeouts{
		IdleChunk:         time.Hour,
		HeartbeatCeiling:  time.Hour,
		TotalCallDeadline: time.Hour,
		NoContentProgress: time.Hour,
	}
}

type observedFrame struct {
	identity FrameIdentity
	counts   DeltaCounts
}

// F4b: a frame is one blank-line-terminated SSE event. The multi-line event is
// ONE frame classified once from its concatenated payload, the comment-only event
// is a frame with no output, an identical payload on a distinct frame is counted
// again, and the ordinals are the ones the audit's streams row counts.
func TestDeltaObserverSeesOneFramePerEvent(t *testing.T) {
	stream := strings.Join([]string{
		"data: {\"choices\":[{\"delta\":{\"content\":\"he\"}}]}\n",
		"\n",
		// One event whose JSON is split across two `data:` lines.
		"data: {\"choices\":[{\"delta\":\n",
		"data: {\"content\":\"llo\"}}]}\n",
		"\n",
		// A keep-alive event: a comment and its terminator, no payload at all.
		": keep-alive\n",
		"\n",
		// The SAME payload as the first event, on a DISTINCT frame.
		"data: {\"choices\":[{\"delta\":{\"content\":\"he\"}}]}\n",
		"\n",
		"data: [DONE]\n",
		"\n",
	}, "")
	var observed []observedFrame
	stats := &StreamStats{Delta: func(identity FrameIdentity, counts DeltaCounts) {
		observed = append(observed, observedFrame{identity: identity, counts: counts})
	}}
	ctx := WithRequestID(context.Background(), "req-4b")
	written, err := copyUpstreamStreamWithEgress(ctx, strings.NewReader(stream), io.Discard, nil,
		oneHourTimeouts(), nil, ResolvedProfile{ModelID: "m"}, stats, nil)
	if err != nil {
		t.Fatalf("stream: %v (wrote %d bytes)", err, written)
	}
	if len(observed) != 5 {
		t.Fatalf("observed %d frames, want 5: %+v", len(observed), observed)
	}
	for index, frame := range observed {
		if frame.identity.RequestID != "req-4b" {
			t.Fatalf("frame %d carries request id %q", index, frame.identity.RequestID)
		}
		if frame.identity.Ordinal != index+1 {
			t.Fatalf("frame %d carries ordinal %d", index, frame.identity.Ordinal)
		}
	}
	if got := observed[0].counts.Content; got != 2 {
		t.Fatalf("first event content = %d, want 2", got)
	}
	// The split event is ONE frame carrying the WHOLE payload: three runes, not
	// one frame of six bytes split into two counts.
	if got := observed[1].counts.Content; got != 3 {
		t.Fatalf("multi-line event content = %d, want 3", got)
	}
	if got := observed[2].counts.Output(); got != 0 {
		t.Fatalf("keep-alive event contributed %d characters", got)
	}
	if got := observed[3].counts.Content; got != 2 {
		t.Fatalf("identical payload on a distinct frame = %d, want 2", got)
	}
	if got := observed[4].counts.Output(); got != 0 {
		t.Fatalf("[DONE] contributed %d characters", got)
	}
}

// F4: identity decides whether a frame counts. The same frame three times is one
// unit of work; two frames with identical payloads are two.
func TestProgressIdentityGateCountsFramesNotPayloads(t *testing.T) {
	var registry progressRegistry
	if _, _, err := registry.begin("scope-aaaaaaaaaaaa", "role"); err != nil {
		t.Fatal(err)
	}
	first := FrameIdentity{RequestID: "req", Ordinal: 1}
	snapshot, admitted := registry.admit("scope-aaaaaaaaaaaa", first, DeltaCounts{Content: 5})
	if !admitted || snapshot.Frames != 1 || snapshot.ContentChars != 5 {
		t.Fatalf("first frame: %+v admitted=%v", snapshot, admitted)
	}
	if _, admitted = registry.admit("scope-aaaaaaaaaaaa", first, DeltaCounts{Content: 5}); admitted {
		t.Fatal("a replayed frame was counted twice")
	}
	if _, admitted = registry.admit("scope-aaaaaaaaaaaa", FrameIdentity{RequestID: "req", Ordinal: 2}, DeltaCounts{Content: 5}); !admitted {
		t.Fatal("an identical payload on a distinct frame was dropped")
	}
	snapshot = registry.snapshot("scope-aaaaaaaaaaaa")
	if snapshot.Frames != 2 || snapshot.ContentChars != 10 {
		t.Fatalf("after two frames: %+v", snapshot)
	}
	// The identity gate never advances the content sequence: that is the content
	// fingerprint's job alone.
	if snapshot.Sequence != 0 {
		t.Fatalf("identity gate advanced Sequence to %d", snapshot.Sequence)
	}
}

// D2: the wire stays additive — an existing caller keeps every field it reads, and
// the class counters it never asked for appear beside them.
func TestProgressSnapshotCarriesClassCountersAdditively(t *testing.T) {
	var registry progressRegistry
	observe, finish, err := registry.begin("scope-bbbbbbbbbbbb", "role")
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	registry.admit("scope-bbbbbbbbbbbb", FrameIdentity{RequestID: "r", Ordinal: 1},
		DeltaCounts{Reasoning: 3, Content: 5, ToolArgs: 7})
	if _, changed := observe([]byte("semantic text")); !changed {
		t.Fatal("content gate did not advance")
	}
	wire, err := json.Marshal(registry.snapshot("scope-bbbbbbbbbbbb"))
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(wire, &fields); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"version", "key", "sequence", "active"} {
		if _, ok := fields[name]; !ok {
			t.Fatalf("existing field %q disappeared from the snapshot", name)
		}
	}
	for name, want := range map[string]string{
		"reasoningChars": "3", "contentChars": "5", "toolArgChars": "7", "frames": "1",
	} {
		if got := string(fields[name]); got != want {
			t.Fatalf("%s = %s, want %s", name, got, want)
		}
	}
}

// F4b/VO7: the audit's own frame rule (`one frame per blank-line-terminated
// block`, `auditedBody.Read`) and the observer's per-event ordinals count the SAME
// unit over the SAME bytes.
func TestFrameCountMatchesTheAuditBlockRule(t *testing.T) {
	stream := strings.Join([]string{
		"data: {\"choices\":[{\"delta\":{\"reasoning\":\"think\"}}]}\n",
		"\n",
		"data: {\"choices\":[{\"delta\":\n",
		"data: {\"content\":\"hello\"}}]}\n",
		"\n",
		"data: {\"choices\":[{\"delta\":{\"content\":\" world\"},\"finish_reason\":\"stop\"}]}\n",
		"\n",
		"data: [DONE]\n",
		"\n",
	}, "")
	// The audit's count over the same bytes.
	blocks := 0
	reader := bufio.NewReader(strings.NewReader(stream))
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 && (err != nil || bytes.Equal(line, []byte("\n"))) {
			blocks++
		}
		if err != nil {
			break
		}
	}
	// The agent-log count, from the observer's ordinals.
	ordinal := 0
	stats := &StreamStats{Delta: func(identity FrameIdentity, counts DeltaCounts) {
		if identity.Ordinal > ordinal {
			ordinal = identity.Ordinal
		}
	}}
	if _, err := copyUpstreamStreamWithEgress(context.Background(), strings.NewReader(stream), io.Discard, nil,
		oneHourTimeouts(), nil, ResolvedProfile{ModelID: "m"}, stats, nil); err != nil {
		t.Fatal(err)
	}
	if ordinal != blocks {
		t.Fatalf("agent log counted %d frames, the audit block rule counts %d", ordinal, blocks)
	}
	if blocks != 4 {
		t.Fatalf("block count = %d, want 4 (three events and the terminator)", blocks)
	}
}
