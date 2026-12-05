// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"errors"
	"io"
	"sync"
	"time"
)

var errBodyIdle = errors.New("upstream response body idle timeout")

// readBodyWithIdle bounds silence independently of the optional total deadline.
// Bytes extend the window; an empty read does not. Closing an HTTP response body
// interrupts its pending read. The watchdog is joined before returning.
func readBodyWithIdle(body io.ReadCloser, limit int64, idle time.Duration) ([]byte, error) {
	if idle <= 0 {
		idle = DefaultTimeouts().IdleChunk
	}
	// A buffering transport must apply this bound before its first read;
	// an outer LimitReader cannot bound a decorator's internal ReadAll.
	if bounded, ok := body.(interface{ SetReadLimit(int64) }); ok {
		bounded.SetReadLimit(limit)
	}
	reader := &bodyProgressReader{body: body, last: time.Now()}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		timer := time.NewTimer(idle)
		defer timer.Stop()
		for {
			select {
			case <-stop:
				return
			case <-timer.C:
				reader.mu.Lock()
				last := reader.last
				// A transport decorator may buffer a complete response for audit.
				// Its concurrency-safe timestamp reports underlying byte arrival,
				// without exposing unaudited partial data to the router.
				if observed, ok := body.(interface{ LastReadProgress() time.Time }); ok {
					if received := observed.LastReadProgress(); received.After(last) {
						last = received
					}
				}
				remaining := idle - time.Since(last)
				if remaining <= 0 {
					reader.expired = true
				}
				reader.mu.Unlock()
				if remaining <= 0 {
					body.Close()
					return
				}
				timer.Reset(remaining)
			}
		}
	}()
	data, err := readBounded(reader, limit)
	close(stop)
	<-done
	if reader.expired {
		return data, errBodyIdle
	}
	return data, err
}

type bodyProgressReader struct {
	body    io.Reader
	mu      sync.Mutex
	last    time.Time
	expired bool
}

func (r *bodyProgressReader) Read(p []byte) (int, error) {
	n, err := r.body.Read(p)
	if n > 0 {
		r.mu.Lock()
		r.last = time.Now()
		r.mu.Unlock()
	}
	return n, err
}
