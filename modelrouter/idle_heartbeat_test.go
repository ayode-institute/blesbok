// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"io"
	"testing"
	"time"
)

// heartbeatStream drives copyUpstreamStream with a controllable arrival pattern.
// Timeouts are scaled so the watchdog behaviour is tested in milliseconds.
func heartbeatStream(t *testing.T, heartbeats int, gap, idle, ceiling time.Duration, thenContent bool) (int, string, error) {
	t.Helper()
	pr, pw := io.Pipe()
	go func() {
		for i := 0; i < heartbeats; i++ {
			if _, err := io.WriteString(pw, ": keep-alive\n\n"); err != nil {
				return
			}
			time.Sleep(gap)
		}
		if thenContent {
			_, _ = io.WriteString(pw, `data: {"choices":[{"index":0,"delta":{"content":"hi"}}]}`+"\n\n")
			_, _ = io.WriteString(pw, "data: [DONE]\n\n")
		}
		_ = pw.Close()
	}()
	to := DefaultTimeouts()
	to.IdleChunk = idle
	to.HeartbeatCeiling = ceiling
	sink := &syncBuffer{}
	written, err := copyUpstreamStream(pr, sink, nil, to, nil, ResolvedProfile{})
	return written, sink.String(), err
}

// A — a stream kept alive by heartbeats while the model reasons, then answering,
// must COMPLETE. Before the fix this failed with "upstream stream idle timeout"
// at the first idle window.
func TestHeartbeatOnlyStreamThenContentCompletes(t *testing.T) {
	written, delivered, err := heartbeatStream(t, 10, 50*time.Millisecond, 200*time.Millisecond, 3*time.Second, true)
	if err != nil {
		t.Fatalf("a heartbeat-maintained stream was killed: %v", err)
	}
	if written == 0 || delivered == "" {
		t.Fatalf("content was not delivered (written=%d)", written)
	}
}

// B — heartbeats alone, never any data, must still FAIL at the ceiling. This is
// the protection and the reason a naive "reset on comments" is wrong.
func TestHeartbeatOnlyStreamWithoutContentStillFails(t *testing.T) {
	_, _, err := heartbeatStream(t, 40, 50*time.Millisecond, 200*time.Millisecond, 500*time.Millisecond, false)
	if err == nil {
		t.Fatal("a stream that only ever sent heartbeats was accepted")
	}
}

// C — total silence must still fail at the idle window, unchanged.
func TestSilentStreamStillFails(t *testing.T) {
	_, _, err := heartbeatStream(t, 0, 0, 200*time.Millisecond, 3*time.Second, false)
	if err == nil {
		t.Fatal("a silent stream was accepted")
	}
}
