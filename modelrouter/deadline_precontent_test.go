// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// ----------------------------------------------------------------------------
// a provider-attempt deadline that expires BEFORE content is
// committed must enter the EXISTING bounded fallback policy, not terminate the
// call.
//
// Why: measured on a review workload, one call in a session occasionally ran to
// the 10-minute per-attempt deadline while still pre-content (`content_deltas`
// 0, `content_committed` false, `pre_content_buffered_bytes` == `bytes_received`),
// while 16–33 sibling calls in the same session succeeded. Because the streaming
// deadline branch took the post-commit path unconditionally, that single call
// ended the whole session even though the caller had been handed no answer and a
// second eligible provider was configured.
//
// Every case below uses shortened deadlines and in-process servers: no live
// review, no ten-minute wait.
// ----------------------------------------------------------------------------

// deadlineShortTimeouts gives the attempt a small total budget while leaving the
// other bounds generous, so a case can only fail for the reason it names.
func deadlineShortTimeouts(total time.Duration) Timeouts {
	timeouts := DefaultTimeouts()
	timeouts.TotalCallDeadline = total
	timeouts.FirstByte = 2 * time.Second
	timeouts.IdleChunk = 2 * time.Second
	timeouts.HeartbeatCeiling = 2 * time.Second
	return timeouts
}

// deadlineProviders builds a two-provider router over in-process servers and
// counts the requests each provider actually received.
func deadlineProviders(t *testing.T, first, second http.HandlerFunc, timeouts Timeouts, options ...RouterOption) (*Router, *int32, *int32) {
	t.Helper()
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	var firstCalls, secondCalls int32
	firstServer := sseServer(t, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&firstCalls, 1)
		first(w, r)
	})
	secondServer := sseServer(t, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&secondCalls, 1)
		second(w, r)
	})
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", firstServer.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", secondServer.URL, 1)
	all := append([]RouterOption{WithTimeouts(timeouts), WithTransportHeartbeat(hbInterval)}, options...)
	return NewRouter(mustParse(t, doc), all...), &firstCalls, &secondCalls
}

// preContentHang commits headers, emits heartbeats, and never produces content:
// the exact pre-content shape the measured failure had.
func preContentHang(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flushStreamHeaders(t, w)
		ticker := time.NewTicker(hbInterval)
		defer ticker.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-ticker.C:
				if !writeAndFlush(t, w, ": keep-alive\n\n") {
					return
				}
			}
		}
	}
}

// answerStream sends one content delta, a finish frame and [DONE].
func answerStream(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flushStreamHeaders(t, w)
		writeAndFlush(t, w, hbDelayedAnswerFrame)
		writeAndFlush(t, w, hbFinishFrame)
		writeAndFlush(t, w, hbDoneFrame)
	}
}

// contentThenHang commits content and only then stalls: the post-content shape
// that must stay terminal.
func contentThenHang(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flushStreamHeaders(t, w)
		writeAndFlush(t, w, hbDelayedAnswerFrame)
		<-r.Context().Done()
	}
}

// Case 1: a pre-content attempt deadline, then an eligible attempt that succeeds.
func TestPreContentDeadlineFallsBackToEligibleProvider(t *testing.T) {
	recorder, dir := attemptTrace(t)
	router, _, secondCalls := deadlineProviders(t, preContentHang(t), answerStream(t),
		deadlineShortTimeouts(150*time.Millisecond), WithAttemptRecorder(recorder.AppendAttemptRecord))

	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err != nil {
		t.Fatalf("a pre-content deadline must not fail the call while an eligible attempt remains: %v", err)
	}
	if !result.Meta.Fallback {
		t.Fatalf("result.Fallback = false; want the second provider to serve the call")
	}
	if atomic.LoadInt32(secondCalls) != 1 {
		t.Fatalf("second provider calls = %d; want exactly 1", atomic.LoadInt32(secondCalls))
	}

	records := readAttemptRecords(t, dir)
	if len(records) != 2 {
		t.Fatalf("attempt records = %d; want 2", len(records))
	}
	if records[0].Outcome != "fallback" || records[0].Failure != FailureTimeout {
		t.Fatalf("first attempt outcome/failure = %q/%q; want fallback/%q",
			records[0].Outcome, records[0].Failure, FailureTimeout)
	}
	if records[1].Outcome != "success" {
		t.Fatalf("second attempt outcome = %q; want success", records[1].Outcome)
	}
}

// Case 2: pre-content exhaustion with no eligible attempt must stay terminal.
func TestPreContentDeadlineWithoutEligibleAttemptIsTerminal(t *testing.T) {
	recorder, dir := attemptTrace(t)
	router, _, secondCalls := deadlineProviders(t, preContentHang(t), answerStream(t),
		deadlineShortTimeouts(150*time.Millisecond), WithAttemptRecorder(recorder.AppendAttemptRecord))
	// Credentials resolve lazily at call time, so clearing this now is what makes
	// the second configured choice ineligible for THIS call.
	t.Setenv("OPENROUTER_API_KEY", "")

	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if !errors.Is(err, ErrTotalCallDeadlineExceeded) {
		t.Fatalf("error = %v; want ErrTotalCallDeadlineExceeded when no attempt remains", err)
	}
	if atomic.LoadInt32(secondCalls) != 0 {
		t.Fatalf("an ineligible provider was called %d time(s)", atomic.LoadInt32(secondCalls))
	}
	records := readAttemptRecords(t, dir)
	if len(records) != 1 || records[0].Outcome != "deadline" {
		t.Fatalf("records = %+v; want a single terminal deadline attempt", records)
	}
}

// Case 3: parent cancellation must not spawn a new attempt, and must not be
// reported as our deadline.
func TestParentCancellationBeforeContentDoesNotRetry(t *testing.T) {
	recorder, dir := attemptTrace(t)
	router, _, secondCalls := deadlineProviders(t, preContentHang(t), answerStream(t),
		deadlineShortTimeouts(5*time.Second), WithAttemptRecorder(recorder.AppendAttemptRecord))

	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(120 * time.Millisecond); cancel() }()
	_, err := router.ExecuteStream(ctx, "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err == nil {
		t.Fatal("expected an error on caller cancellation")
	}
	if errors.Is(err, ErrTotalCallDeadlineExceeded) {
		t.Fatalf("cancellation was reported as our deadline: %v", err)
	}
	if atomic.LoadInt32(secondCalls) != 0 {
		t.Fatalf("a new attempt ran after parent cancellation (%d calls)", atomic.LoadInt32(secondCalls))
	}
	// The router records a fallback row for the cancelled attempt and the loop's
	// next iteration fails immediately on the cancelled parent - that is existing
	// behaviour and it costs no provider call, which is the invariant this case
	// pins. What must not happen is a provider being contacted again.
	records := readAttemptRecords(t, dir)
	if len(records) == 0 {
		t.Fatal("no attempt was recorded at all")
	}
	for _, record := range records {
		if record.Outcome == "success" {
			t.Fatalf("an attempt succeeded after parent cancellation: %+v", record)
		}
	}
}

// Case 4: a deadline AFTER content must not replay or fall back.
func TestPostContentDeadlineDoesNotFallBack(t *testing.T) {
	recorder, _ := attemptTrace(t)
	router, _, secondCalls := deadlineProviders(t, contentThenHang(t), answerStream(t),
		deadlineShortTimeouts(200*time.Millisecond), WithAttemptRecorder(recorder.AppendAttemptRecord))

	buffer := &syncBuffer{}
	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, buffer, nil)
	if err == nil {
		t.Fatal("expected a terminal failure after content was committed")
	}
	if atomic.LoadInt32(secondCalls) != 0 {
		t.Fatalf("a second provider was tried after content was committed (%d calls)", atomic.LoadInt32(secondCalls))
	}
	if strings.Count(buffer.String(), contentTextOf(t, hbDelayedAnswerFrame)) != 1 {
		t.Fatalf("committed content was replayed: %q", buffer.String())
	}
}

// Case 5: transport heartbeats may hold the caller open across a pre-content
// fallback, and the answer must arrive exactly once afterwards.
func TestHeartbeatsSurvivePreContentFallbackWithoutDuplication(t *testing.T) {
	router, _, _ := deadlineProviders(t, preContentHang(t), answerStream(t),
		deadlineShortTimeouts(150*time.Millisecond))

	buffer := &syncBuffer{}
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, buffer, nil)
	if err != nil {
		t.Fatalf("fallback failed: %v", err)
	}
	if !strings.Contains(buffer.String(), ": keep-alive") {
		t.Fatalf("no transport heartbeat reached the caller before the answer: %q", buffer.String())
	}
	if got := strings.Count(buffer.String(), contentTextOf(t, hbDelayedAnswerFrame)); got != 1 {
		t.Fatalf("answer appears %d time(s); want exactly 1", got)
	}
	if !result.Commit.HeadersCommitted || !result.Commit.ContentCommitted {
		t.Fatalf("commit state = %+v; want headers and content committed by the winning attempt", result.Commit)
	}
}

// Case 6: configured provider order, agent attribution and sticky selection are
// preserved across the fallback.
func TestFallbackPreservesProviderOrderAndAttribution(t *testing.T) {
	recorder, dir := attemptTrace(t)
	router, _, _ := deadlineProviders(t, preContentHang(t), answerStream(t),
		deadlineShortTimeouts(150*time.Millisecond), WithAttemptRecorder(recorder.AppendAttemptRecord))

	order, _, err := router.Order("orchestrator")
	if err != nil || len(order) < 2 {
		t.Fatalf("Order() = %v, %v; want at least two configured profiles", order, err)
	}
	// Sticky order is pinned for the process: asking again BEFORE any attempt runs
	// must agree. (After a failed attempt the first provider is cooling down, so
	// Order() legitimately reports fewer ELIGIBLE profiles - it is not the sticky
	// order.)
	again, _, err := router.Order("orchestrator")
	if err != nil || len(again) != len(order) || again[0].Provider != order[0].Provider || again[1].Provider != order[1].Provider {
		t.Fatalf("sticky order changed between calls: %v then %v", order, again)
	}
	if _, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil); err != nil {
		t.Fatalf("fallback failed: %v", err)
	}
	records := readAttemptRecords(t, dir)
	if len(records) != 2 {
		t.Fatalf("attempt records = %d; want 2", len(records))
	}
	if records[0].Provider != order[0].Provider || records[1].Provider != order[1].Provider {
		t.Fatalf("providers = %q then %q; want the configured sticky order %q then %q",
			records[0].Provider, records[1].Provider, order[0].Provider, order[1].Provider)
	}
	for _, record := range records {
		if record.Agent != "orchestrator" {
			t.Fatalf("attempt attributed to agent %q; want orchestrator", record.Agent)
		}
	}
}

// Case 7: the NON-STREAMING fallback must still record that the provider
// answered. The response headers arrive before the body read times out, so a
// record written before markResponse reported http_status 0 / headers=false for a
// provider that had in fact returned 200 (review 5885056783).
func TestNonStreamingPreContentDeadlineRecordsUpstreamStatus(t *testing.T) {
	recorder, dir := attemptTrace(t)

	headersThenHang := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-r.Context().Done()
	}
	answers := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
	}
	router, _, _ := deadlineProviders(t, headersThenHang, answers,
		deadlineShortTimeouts(120*time.Millisecond), WithAttemptRecorder(recorder.AppendAttemptRecord))

	if _, err := router.Execute(context.Background(), "orchestrator", streamBody()); err != nil {
		t.Fatalf("a non-streaming pre-content deadline must fall back: %v", err)
	}
	records := readAttemptRecords(t, dir)
	if len(records) != 2 {
		t.Fatalf("attempt records = %d; want 2", len(records))
	}
	first := records[0]
	if first.Outcome != "fallback" || first.Failure != FailureTimeout {
		t.Fatalf("first outcome/failure = %q/%q; want fallback/%q", first.Outcome, first.Failure, FailureTimeout)
	}
	if first.UpstreamStatus != http.StatusOK || !first.ResponseHeaders {
		t.Fatalf("first attempt http_status=%d response_headers=%v; want 200/true (the provider answered)",
			first.UpstreamStatus, first.ResponseHeaders)
	}
}

// Case 8 (invariant 3): the PARENT deadline must prevent another attempt. Case 3
// covers caller cancellation; the caller's own deadline is a different way the
// context ends, and a pre-content fallback must not reset or extend it.
func TestParentDeadlinePreventsAnotherAttempt(t *testing.T) {
	recorder, dir := attemptTrace(t)
	// The parent budget (60ms) is far shorter than the per-attempt budget (500ms),
	// so the FIRST attempt is ended by the parent, not by our own deadline.
	router, _, secondCalls := deadlineProviders(t, preContentHang(t), answerStream(t),
		deadlineShortTimeouts(500*time.Millisecond), WithAttemptRecorder(recorder.AppendAttemptRecord))

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := router.ExecuteStream(ctx, "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	elapsed := time.Since(started)
	if err == nil {
		t.Fatal("expected a failure once the parent deadline expired")
	}
	// A tight bound, not a loose one: the per-attempt budget is 500ms, so a
	// regression that waited for OUR deadline before returning would pass any bound
	// above that. 250ms leaves generous scheduling headroom while still proving the
	// call ended with the PARENT, not with the attempt.
	if elapsed > 250*time.Millisecond {
		t.Fatalf("call ran %v against a 60ms parent deadline; the parent budget must not be extended", elapsed)
	}
	if atomic.LoadInt32(secondCalls) != 0 {
		t.Fatalf("a second attempt ran after the parent deadline expired (%d calls)", atomic.LoadInt32(secondCalls))
	}
	records := readAttemptRecords(t, dir)
	if len(records) == 0 {
		t.Fatal("no attempt was recorded")
	}
	if records[0].ParentContext.State != "deadline_exceeded" {
		t.Fatalf("parent context state = %q; want deadline_exceeded", records[0].ParentContext.State)
	}
	// The attempt context CANNOT distinguish the two causes: a child
	// context.WithTimeout created from a deadline-expired parent also reports
	// DeadlineExceeded, so its state is identical whether the parent or our own
	// 500ms budget expired. What discriminates is TIMING: the 250ms bound above is
	// far below the 500ms attempt budget, so an attempt-deadline regression cannot
	// satisfy this case.
}

// Case 9 (invariant 4): the non-streaming fallback must return ONLY the winning
// provider's body; nothing from the timed-out attempt may leak or be concatenated.
func TestNonStreamingFallbackDoesNotLeakPartialResponse(t *testing.T) {
	recorder, _ := attemptTrace(t)
	partialThenHang := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"leaked":"FROM-TIMED-OUT-ATTEMPT"`))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-r.Context().Done()
	}
	answers := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"WINNER"}}]}`))
	}
	router, _, _ := deadlineProviders(t, partialThenHang, answers,
		deadlineShortTimeouts(120*time.Millisecond), WithAttemptRecorder(recorder.AppendAttemptRecord))

	result, err := router.Execute(context.Background(), "orchestrator", streamBody())
	if err != nil {
		t.Fatalf("non-streaming pre-content deadline must fall back: %v", err)
	}
	// EXACT equality, not "marker absent and winner present": a leaked prefix such as
	// `{"leaked":"` followed by the winner's body contains neither failure, yet still
	// returns bytes from the abandoned attempt.
	const winnerBody = `{"choices":[{"message":{"content":"WINNER"}}]}`
	if string(result.Body) != winnerBody {
		t.Fatalf("result body = %q; want exactly the winning provider's response %q", string(result.Body), winnerBody)
	}
}
