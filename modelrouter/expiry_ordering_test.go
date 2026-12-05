// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// the expiration fact must be
// published BEFORE the body is closed.
//
// The reader can only learn that the contentless bound fired through the read
// error the close produces. If the flag is stored after the close, a reader that
// wakes inside the close can see the error while the flag is still false,
// classify a contentless timeout as StreamFailureRead, and make the router cool a
// healthy provider down for 30 seconds as FailureNetwork. These tests fail if
// that ordering is reversed.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// closeOrderedStallBody blocks every Read until Close is called, then reports a
// NON-EOF read error — the shape a closed HTTP body produces — and delays the
// return of Close itself. The delay is the race window: a reader woken inside it
// runs while the closing goroutine has not yet returned, so a
// close-then-publish ordering is caught deterministically instead of by luck.
type closeOrderedStallBody struct {
	closed     chan struct{}
	closeOnce  sync.Once
	closeDelay time.Duration
}

func (b *closeOrderedStallBody) Read([]byte) (int, error) {
	<-b.closed
	return 0, io.ErrUnexpectedEOF
}

func (b *closeOrderedStallBody) Close() error {
	b.closeOnce.Do(func() { close(b.closed) })
	time.Sleep(b.closeDelay)
	return nil
}

// TestContentlessExpiryIsPublishedBeforeTheBodyCloses proves the ordering at the
// reader boundary. MUTATION KILLED: storing the expiration AFTER closeBody (the
// pre-fix order) makes every run report read_failure, because the woken reader
// observes the close's error while the flag is still false.
func TestContentlessExpiryIsPublishedBeforeTheBodyCloses(t *testing.T) {
	const runs = 25
	for run := 0; run < runs; run++ {
		body := &closeOrderedStallBody{closed: make(chan struct{}), closeDelay: 2 * time.Millisecond}
		timeouts := Timeouts{
			IdleChunk:         time.Hour,
			HeartbeatCeiling:  time.Hour,
			TotalCallDeadline: time.Minute,
			NoContentProgress: 2 * time.Millisecond,
		}
		written, err := copyUpstreamStream(body, io.Discard, nil, timeouts, nil, ResolvedProfile{})
		if written != 0 {
			t.Fatalf("run %d: written = %d; a contentless stream delivers nothing", run, written)
		}
		var streamErr *StreamReadError
		if !errors.As(err, &streamErr) {
			t.Fatalf("run %d: error = %T (%v); want *StreamReadError", run, err, err)
		}
		if streamErr.Kind != StreamFailureNoContentFromProvider {
			t.Fatalf("run %d: kind = %q (cause %v); a contentless bound must name its own boundary, never %q",
				run, streamErr.Kind, streamErr.Cause, StreamFailureRead)
		}
	}
}

// TestContentlessExpiryNeverBecomesANetworkFailureOrCooldown proves the ROUTER
// consequence the ordering protects: the same stall, repeated, must always be
// recorded as the named no-content category with the reader's named kind, and the
// provider must never be cooled down. MUTATION KILLED: classifying the closed
// read as StreamFailureRead maps it to FailureNetwork, which arms the 30-second
// provider-wide cooldown asserted against here.
func TestContentlessExpiryNeverBecomesANetworkFailureOrCooldown(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	const model = "deepseek/deepseek-v4.1-flash-1017"
	const runs = 5

	// One reasoning frame, then silence: no heartbeat, no content, no [DONE].
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"still thinking\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)

	for run := 0; run < runs; run++ {
		timeouts := DefaultTimeouts()
		timeouts.NoContentProgress = 40 * time.Millisecond
		timeouts.IdleChunk = 10 * time.Second
		timeouts.HeartbeatCeiling = 10 * time.Second
		timeouts.TotalCallDeadline = 10 * time.Second
		var records []AttemptRecord
		router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)),
			WithTimeouts(timeouts),
			WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
		)

		sink := &syncBuffer{}
		_, execErr := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
		if execErr == nil {
			t.Fatalf("run %d: a reasoning-only stream was reported as success", run)
		}
		var exhausted *ExhaustedError
		if !errors.As(execErr, &exhausted) || len(exhausted.Attempted) != 1 {
			t.Fatalf("run %d: error = %v; want one named attempt", run, execErr)
		}
		attempt := exhausted.Attempted[0]
		if attempt.Category != FailureNoContentFromProvider {
			t.Fatalf("run %d: category = %q; want %q (never %q)", run, attempt.Category, FailureNoContentFromProvider, FailureNetwork)
		}
		if kind := attempt.failureKind(); kind != StreamFailureNoContentFromProvider {
			t.Fatalf("run %d: failure kind = %q; want %q", run, kind, StreamFailureNoContentFromProvider)
		}
		if len(records) != 1 || records[0].Failure != FailureNoContentFromProvider {
			t.Fatalf("run %d: attempt records = %+v; want one %q row", run, records, FailureNoContentFromProvider)
		}
		if until, cooling := router.CooldownUntil("vercel", model); cooling {
			t.Fatalf("run %d: the contentless attempt cooled the provider down until %v", run, until)
		}
	}
}
