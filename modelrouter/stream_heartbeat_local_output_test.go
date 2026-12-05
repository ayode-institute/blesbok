// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute
package modelrouter

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

type heartbeatBudgetBody struct {
	mu     sync.Mutex
	frames [][]byte
	closed bool
}

func (b *heartbeatBudgetBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, errors.New("test body closed")
	}
	if len(b.frames) == 0 {
		return 0, io.EOF
	}
	n := copy(p, b.frames[0])
	b.frames[0] = b.frames[0][n:]
	if len(b.frames[0]) == 0 {
		b.frames = b.frames[1:]
	}
	return n, nil
}
func (b *heartbeatBudgetBody) Close() error { b.mu.Lock(); b.closed = true; b.mu.Unlock(); return nil }

type heartbeatBudgetWriter struct{ bytes.Buffer }

func (w *heartbeatBudgetWriter) Write(p []byte) (int, error) {
	if bytes.HasPrefix(p, []byte(":")) {
		time.Sleep(20 * time.Millisecond)
	}
	return w.Buffer.Write(p)
}
func TestStreamIdleHeartbeatCeilingWithSlowLocalOutput(t *testing.T) {
	for _, tc := range []struct {
		name       string
		ceiling    time.Duration
		wantExpiry bool
	}{
		{"long-ceiling-control", 2 * time.Second, false},
		{"short-ceiling", 50 * time.Millisecond, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &heartbeatBudgetBody{frames: [][]byte{[]byte("data: {\"choices\":[{\"delta\":{\"content\":\"start\"}}]}\n\n")}}
			for i := 0; i < 12; i++ {
				body.frames = append(body.frames, []byte(": heartbeat\n\n"))
			}
			body.frames = append(body.frames, []byte("data: [DONE]\n\n"))
			limits := DefaultTimeouts()
			limits.IdleChunk = 100 * time.Millisecond
			limits.HeartbeatCeiling = tc.ceiling
			limits.NoContentProgress = time.Second
			writer := &heartbeatBudgetWriter{}
			_, err := copyUpstreamStream(body, writer, nil, limits, nil, ResolvedProfile{})
			if !tc.wantExpiry {
				if err != nil {
					t.Fatalf("control failed: %v", err)
				}
				return
			}
			var streamErr *StreamReadError
			if !errors.As(err, &streamErr) || streamErr.Kind != StreamFailureIdleWatchdog {
				t.Fatalf("heartbeat ceiling must remain effective after content commitment; got %v", err)
			}
			if !errors.Is(streamErr.Cause, context.DeadlineExceeded) {
				t.Fatalf("watchdog cause = %v; want its deadline instead of a synthetic pipe error", streamErr.Cause)
			}
			if bytes.Contains(writer.Bytes(), []byte("data: [DONE]")) {
				t.Fatalf("watchdog failure emitted a success terminator: %q", writer.String())
			}
		})
	}
}
