// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// ----------------------------------------------------------------------------
// The overflow and heartbeat intersection.
//
// The two changes are independently reasonable and meet on ONE path: a provider
// that accepts, is held open by transport heartbeats while it stays silent, and
// THEN crosses the local pre-content byte bound. Both behaviours must survive
// that meeting:
//
// - overflow: the attempt is classified response_buffer_overflow (never
// "network"), the EFFECTIVE hold-back limit and the peak buffered bytes are
// recorded, and pre-content fallback still happens;
// - heartbeat: the heartbeats committed the HTTP response but NOT provider
// content, so the eventual exhaustion is expressed as the terminal in-stream
// error frame — never as a synthesised success and never as a silent
// truncation. Retry suppression (X-Should-Retry: false) is NOT claimed here:
// it is scoped to the no-replay boundary, and no content was ever committed.
//
// Neither side may be demonstrated by deleting the other: an overflow with
// heartbeats enabled must keep the overflow's category and telemetry AND the
// heartbeat's two separate commitments.
// ----------------------------------------------------------------------------

// slowOverflowHandler answers 200, then dribbles non-content framing in pauses
// long enough for the heartbeat ticker to fire before the configured 4 KiB
// hold-back bound is crossed. Five 1 KiB reasoning-only frames exceed the bound
// at roughly 100 ms, while hbInterval is 20 ms.
func slowOverflowHandler(t *testing.T) func(http.ResponseWriter, *http.Request) {
	t.Helper()
	frame := overflowFrameOfSize(t, 1024)
	return func(w http.ResponseWriter, _ *http.Request) {
		flushStreamHeaders(t, w)
		for index := 0; index < 5; index++ {
			if !writeAndFlush(t, w, frame) {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
}

// slowOverflowRouter points the two configured providers at the given servers
// and runs the small hold-back limit with a millisecond heartbeat cadence, so
// one attempt both buffers past its bound and is heartbeat-held.
func slowOverflowRouter(t *testing.T, first, second *httptest.Server, options ...RouterOption) *Router {
	t.Helper()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", first.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", second.URL, 1)
	all := append([]RouterOption{WithTimeouts(overflowSmallLimit()), WithTransportHeartbeat(hbInterval)}, options...)
	return NewRouter(mustParse(t, doc), all...)
}

// TestOverflowAfterHeartbeatsKeepsBothBehaviours is the merge regression for
// change onto the trunk. A failure here means one side's behaviour was
// dropped while integrating the other.
func TestOverflowAfterHeartbeatsKeepsBothBehaviours(t *testing.T) {
	// The router-level half: the overflow keeps its classification and its
	// effective-limit telemetry, while the call reports headers committed and
	// content NOT committed plus the heartbeat count that committed the former.
	t.Run("overflow classification and commitment facts coexist on one attempt", func(t *testing.T) {
		t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
		t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

		handler := slowOverflowHandler(t)
		first := sseServer(t, handler)
		second := sseServer(t, handler)
		recorder, dir := attemptTrace(t)
		router := slowOverflowRouter(t, first, second, WithAttemptRecorder(recorder.AppendAttemptRecord))

		result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
		if result != nil {
			t.Fatalf("result = %+v; an overflowed call must not report a successful stream", result)
		}
		var exhausted *ExhaustedError
		if !errors.As(err, &exhausted) {
			t.Fatalf("error = %v; want an *ExhaustedError", err)
		}
		if len(exhausted.Attempted) != 2 {
			t.Fatalf("attempts = %d; want both providers attempted", len(exhausted.Attempted))
		}
		for index, attempt := range exhausted.Attempted {
			if attempt.Category != FailureResponseBufferOverflow {
				t.Fatalf("attempt %d category = %q; the local hold-back bound must stay %q even when heartbeats are running",
					index, attempt.Category, FailureResponseBufferOverflow)
			}
		}
		if !exhausted.Commit.HeadersCommitted {
			t.Fatal("the exhaustion does not record that the response was already committed by heartbeats")
		}
		if exhausted.Commit.ContentCommitted {
			t.Fatal("the exhaustion claims provider content was committed; a heartbeat is response commitment only")
		}
		if exhausted.Commit.Heartbeats == 0 {
			t.Fatal("no transport heartbeat was emitted during the pre-content window")
		}

		records := readAttemptRecords(t, dir)
		if len(records) != 2 {
			t.Fatalf("attempt records = %d; want one per attempt", len(records))
		}
		limit := overflowSmallLimit().EffectivePreContentLimit()
		for index, record := range records {
			if record.Failure != FailureResponseBufferOverflow {
				t.Fatalf("attempt %d record failure = %q; want %q", index, record.Failure, FailureResponseBufferOverflow)
			}
			// the overflow's telemetry: the effective limit in force AND what the buffer
			// actually held when the boundary fired.
			if record.PreContentLimitBytes != limit {
				t.Fatalf("attempt %d effective limit = %d; want the configured %d", index, record.PreContentLimitBytes, limit)
			}
			if record.PreContentBufferedBytes <= record.PreContentLimitBytes {
				t.Fatalf("attempt %d buffered = %d at limit %d; an overflow must be a measurement, not a guess",
					index, record.PreContentBufferedBytes, record.PreContentLimitBytes)
			}
			// the heartbeat path's telemetry on the SAME row: the two commitments stay
			// distinct and the heartbeat count is not zero.
			if !record.HeadersCommitted {
				t.Fatalf("attempt %d record does not report the committed response", index)
			}
			if record.ContentCommitted {
				t.Fatalf("attempt %d record reports content commitment for a call that produced none", index)
			}
			if record.TransportHeartbeats == 0 {
				t.Fatalf("attempt %d record reports no transport heartbeats", index)
			}
		}
	})

	// The wire-level half: the caller holds HTTP 200 and a committed stream, so
	// the failure is represented in-band as exactly one terminal error frame,
	// with [DONE] to make the parser's terminal event reachable, and the call
	// record says stream_error_frame rather than partial_stream or success.
	t.Run("the committed overflow ends in the terminal error frame", func(t *testing.T) {
		const token = "test-token-0123456789abcdef"
		t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
		t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

		handler := slowOverflowHandler(t)
		first := sseServer(t, handler)
		second := sseServer(t, handler)
		router := slowOverflowRouter(t, first, second)
		server, err := NewServer(router.cfg, router, token)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		dir := t.TempDir()
		server.SetTrace(&PayloadRecorder{Dir: dir})
		gateway := httptest.NewServer(server.Handler())
		t.Cleanup(gateway.Close)

		response, body := postOverflowStream(t, gateway.URL, token)
		if response.StatusCode != http.StatusOK {
			t.Fatalf("status = %d; the first heartbeat committed the response, so it must be 200", response.StatusCode)
		}
		// The wire comment in this file says X-Should-Retry: false; that claim is
		// scoped to the NO-REPLAY boundary and this stream never reached it (no
		// content was committed), so the header must be absent and the terminal
		// frame below is what ends the turn.
		if got := response.Header.Get("X-Should-Retry"); got != "" {
			t.Fatalf("X-Should-Retry = %q; a stream committed without content must not suppress the caller's retry", got)
		}
		bodyText := string(body)
		if !strings.Contains(bodyText, ": keep-alive\n\n") {
			t.Fatal("no heartbeat was emitted before the overflow")
		}
		if strings.Contains(bodyText, `"choices"`) {
			t.Fatalf("the overflowed call delivered a chunk:\n%s", body)
		}

		var envelopes []struct {
			Error struct {
				Message string `json:"message"`
				Type    string `json:"type"`
				Code    int    `json:"code"`
			} `json:"error"`
		}
		for _, line := range strings.Split(bodyText, "\n") {
			payload, present := strings.CutPrefix(line, "data: ")
			if !present || payload == "[DONE]" {
				continue
			}
			var envelope struct {
				Error struct {
					Message string `json:"message"`
					Type    string `json:"type"`
					Code    int    `json:"code"`
				} `json:"error"`
			}
			if err := json.Unmarshal([]byte(payload), &envelope); err != nil {
				t.Fatalf("non-JSON data frame in the terminal stream: %q", payload)
			}
			envelopes = append(envelopes, envelope)
		}
		if len(envelopes) != 1 {
			t.Fatalf("terminal error frames = %d; want exactly 1", len(envelopes))
		}
		terminal := envelopes[0].Error
		if terminal.Type != "all_providers_failed" {
			t.Fatalf("error type = %q; want %q", terminal.Type, "all_providers_failed")
		}
		if terminal.Code != http.StatusUnprocessableEntity {
			t.Fatalf("error code = %d; want %d so the consumer's classifier treats the failure as terminal",
				terminal.Code, http.StatusUnprocessableEntity)
		}
		// The cause must survive into the frame the CALLER reads, so an operator
		// does not have to guess which side failed.
		if !strings.Contains(terminal.Message, FailureResponseBufferOverflow) {
			t.Fatalf("terminal message lost the overflow cause: %q", terminal.Message)
		}
		if !strings.HasSuffix(bodyText, "data: [DONE]\n\n") {
			t.Fatalf("the stream does not end with [DONE]:\n%q", body[max(0, len(body)-80):])
		}

		record := waitForCallRecord(t, dir)
		if record.Outcome != OutcomeStreamErrorFrame {
			t.Fatalf("call outcome = %q; want %q", record.Outcome, OutcomeStreamErrorFrame)
		}
		if !record.HeadersCommitted || record.ContentCommitted {
			t.Fatalf("call commitments = headers:%v content:%v; the response was committed without content",
				record.HeadersCommitted, record.ContentCommitted)
		}
		if record.TransportHeartbeats == 0 {
			t.Fatal("the call record reports no transport heartbeats")
		}
	})
}
