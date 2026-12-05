// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// the [DONE] suppression needs a control that
// actually distinguishes it.
//
// The heartbeat-ceiling test drives a body whose reads FAIL once the watchdog
// closes it, so the loop never reaches the `io.EOF && written > 0` branch and
// the `!idleExpired.Load()` guard is never consulted. Its "no [DONE]" assertion
// therefore passes with or without the guard.
//
// The shape below is the one the guard exists for: the watchdog expires while a
// read is blocked, the post-close read returns a CLEAN io.EOF (no buffered line,
// no read error), and content has already been committed. Without the guard that
// path writes a success terminator for a stream our own watchdog killed.
//
// MUTATION KILLED: removing `&& !idleExpired.Load()` from the synthetic
// truncation branch makes this test fail with `data: [DONE]` in the output.

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

// eofAfterIdleBody commits one content frame, then blocks until the watchdog
// closes it and reports a clean end of stream.
type eofAfterIdleBody struct {
	mu     sync.Mutex
	sent   bool
	closed chan struct{}
	once   sync.Once
}

func (b *eofAfterIdleBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	if !b.sent {
		b.sent = true
		n := copy(p, []byte("data: {\"choices\":[{\"delta\":{\"content\":\"start\"}}]}\n\n"))
		b.mu.Unlock()
		return n, nil
	}
	b.mu.Unlock()
	<-b.closed
	return 0, io.EOF
}

func (b *eofAfterIdleBody) Close() error {
	b.once.Do(func() { close(b.closed) })
	return nil
}

type synchronizedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (w *synchronizedBuffer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *synchronizedBuffer) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func TestWatchdogExpiredCleanEOFAtTailSuppressesDone(t *testing.T) {
	body := &eofAfterIdleBody{closed: make(chan struct{})}
	writer := &synchronizedBuffer{}
	limits := DefaultTimeouts()
	limits.IdleChunk = 100 * time.Millisecond
	limits.HeartbeatCeiling = time.Second
	limits.NoContentProgress = time.Second

	_, err := copyUpstreamStream(body, writer, nil, limits, nil, ResolvedProfile{})

	var streamErr *StreamReadError
	if err == nil {
		t.Fatalf("a watchdog-killed stream was reported as success; output=%q", writer.String())
	}
	if !errors.As(err, &streamErr) || streamErr.Kind != StreamFailureIdleWatchdog {
		t.Fatalf("want an idle-watchdog failure; got %v", err)
	}
	out := writer.String()
	if !strings.Contains(out, `"content":"start"`) {
		t.Fatalf("the committed content frame was lost: %q", out)
	}
	// The parser's success terminator must not follow a watchdog failure: it
	// would present a truncated answer as a complete stream.
	if strings.Contains(out, "data: [DONE]") {
		t.Fatalf("watchdog failure emitted a success terminator: %q", out)
	}
}
