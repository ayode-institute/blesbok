// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute
package modelrouter

import (
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

type localAuditIdleReadyBody struct {
	mu     sync.Mutex
	frames [][]byte
	closed bool
}

func (b *localAuditIdleReadyBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, errors.New("closed while upstream bytes were ready")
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
func (b *localAuditIdleReadyBody) Close() error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	return nil
}

type localAuditIdleSlowWriter struct{ once sync.Once }

func (w *localAuditIdleSlowWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { time.Sleep(150 * time.Millisecond) })
	return len(p), nil
}
func TestLocalAuditIdleReadyUpstreamWithSlowLocalWrite(t *testing.T) {
	b := &localAuditIdleReadyBody{frames: [][]byte{[]byte("data: {\"choices\":[{\"delta\":{\"content\":\"ready\"}}]}\n\n"), []byte("data: [DONE]\n\n")}}
	limits := DefaultTimeouts()
	limits.IdleChunk = 25 * time.Millisecond
	limits.HeartbeatCeiling = time.Second
	limits.NoContentProgress = time.Second
	_, err := copyUpstreamStream(b, &localAuditIdleSlowWriter{}, nil, limits, nil, ResolvedProfile{})
	if err != nil {
		t.Fatalf("local output processing must not be classified as upstream silence: %v", err)
	}
}

type blockingIdleCloseBody struct{ release chan struct{} }

func (b *blockingIdleCloseBody) Read([]byte) (int, error) { return 0, io.EOF }
func (b *blockingIdleCloseBody) Close() error {
	<-b.release
	return nil
}

func TestStreamReadIdleCloseDoesNotJoinBlockingBodyClose(t *testing.T) {
	body := &blockingIdleCloseBody{release: make(chan struct{})}
	idle := newStreamReadIdle(body, time.Hour)
	idle.setHeartbeatDeadline(time.Now().Add(10 * time.Millisecond))

	deadline := time.After(time.Second)
	for !idle.expired.Load() {
		select {
		case <-deadline:
			close(body.release)
			t.Fatal("watchdog did not expire")
		default:
			time.Sleep(time.Millisecond)
		}
	}

	closed := make(chan struct{})
	go func() {
		idle.close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(100 * time.Millisecond):
		close(body.release)
		t.Fatal("watchdog shutdown waited for a blocking response-body Close")
	}
	close(body.release)
}
