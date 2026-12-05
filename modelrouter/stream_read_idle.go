// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// streamReadIdle counts time spent waiting for upstream bytes. Local parsing,
// audit persistence and downstream writes do not consume the transport budget.
// The parser still decides which frames reset that budget.
type streamReadIdle struct {
	mu                sync.Mutex
	remaining         time.Duration
	heartbeatDeadline time.Time
	started           time.Time
	waiting           bool
	stopped           bool
	timer             *time.Timer
	stop              chan struct{}
	done              chan struct{}
	expired           atomic.Bool
	body              io.Reader
}

func newStreamReadIdle(body io.Reader, budget time.Duration) *streamReadIdle {
	w := &streamReadIdle{remaining: budget, body: body, timer: time.NewTimer(time.Hour), stop: make(chan struct{}), done: make(chan struct{})}
	w.timer.Stop()
	go func() {
		defer close(w.done)
		for {
			select {
			case <-w.stop:
				return
			case <-w.timer.C:
				w.mu.Lock()
				if w.stopped {
					w.mu.Unlock()
					continue
				}
				transportExpired := w.waiting && time.Since(w.started) >= w.remaining
				heartbeatExpired := !w.heartbeatDeadline.IsZero() && !time.Now().Before(w.heartbeatDeadline)
				if !transportExpired && !heartbeatExpired {
					w.scheduleLocked()
					w.mu.Unlock()
					continue
				}
				w.expired.Store(true)
				w.mu.Unlock()
				if closer, ok := w.body.(io.Closer); ok {
					// Closing an HTTP response body normally unblocks its pending Read,
					// but decorators are not allowed to make watchdog shutdown wait on
					// their own in-flight work. The read path still observes the close;
					// the watchdog lifecycle itself remains joinable even if Close blocks.
					go func() { _ = closer.Close() }()
				}
				return
			}
		}
	}()
	return w
}

func (w *streamReadIdle) observe(waiting bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped || w.expired.Load() {
		return
	}
	if waiting {
		w.started = time.Now()
		w.waiting = true
	} else if w.waiting {
		w.remaining -= time.Since(w.started)
		w.waiting = false
	}
	w.scheduleLocked()
}

func (w *streamReadIdle) reset(budget time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped || w.expired.Load() {
		return
	}
	w.remaining = budget
	if w.waiting {
		w.started = time.Now()
	}
	w.scheduleLocked()
}

// scheduleLocked keeps the heartbeat wall-clock bound active even while local
// work pauses the transport budget. The caller holds mu.
func (w *streamReadIdle) scheduleLocked() {
	w.timer.Stop()
	var remaining time.Duration
	armed := false
	if w.waiting {
		remaining = w.remaining - time.Since(w.started)
		armed = true
	}
	if !w.heartbeatDeadline.IsZero() {
		heartbeatRemaining := time.Until(w.heartbeatDeadline)
		if !armed || heartbeatRemaining < remaining {
			remaining = heartbeatRemaining
		}
		armed = true
	}
	if armed {
		w.timer.Reset(remaining)
	}
}

func (w *streamReadIdle) setHeartbeatDeadline(deadline time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped || w.expired.Load() {
		return
	}
	w.heartbeatDeadline = deadline
	w.scheduleLocked()
}

func (w *streamReadIdle) close() {
	w.mu.Lock()
	w.stopped = true
	w.timer.Stop()
	w.mu.Unlock()
	close(w.stop)
	<-w.done
}

type streamReadWaitReader struct {
	io.Reader
	observe func(bool)
}

func (r streamReadWaitReader) Read(p []byte) (int, error) {
	r.observe(true)
	defer r.observe(false)
	return r.Reader.Read(p)
}
