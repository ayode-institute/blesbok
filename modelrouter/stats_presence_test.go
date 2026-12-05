// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// a stream-counter zero must say WHICH zero
// it is, and a later pre-stream failure must not erase an earlier stream's
// measurements from the per-call failure row.
//
// MUTATION KILLED: removing StatsMeasured from recordAttempt/BuildAttemptRecord
// or from BuildErrorRecord makes the non-streaming and empty-stream assertions
// indistinguishable; removing the CallStats accumulation makes the multi-attempt
// row lose the bytes and heartbeats the first stream actually delivered.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func twoProviderConfig(t *testing.T, first, second string) string {
	t.Helper()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", first, 1)
	return strings.Replace(doc, "https://openrouter.ai/api/v1", second, 1)
}

// TestNonStreamingFailureRowStatesItsStreamStatsAreUnmeasured covers the first
// half of the finding: a non-streaming execution never has stream statistics, so
// its zero counters must be marked unmeasured rather than read as a stream that
// delivered nothing.
func TestNonStreamingFailureRowStatesItsStreamStatsAreUnmeasured(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":"boom"}`)
	}))
	t.Cleanup(server.Close)

	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)))
	_, err := router.Execute(context.Background(), "orchestrator", promptMeasurementBody())
	if err == nil {
		t.Fatal("a 500 response was reported as success")
	}
	row := BuildErrorRecord(err, "req-7961-l2-nonstream", http.StatusBadGateway, time.Second, StatsFromError(err))
	if row.StatsMeasured {
		t.Fatalf("a non-streaming row claims measured stream statistics: %+v", row)
	}
	if row.StreamTotals != nil {
		t.Fatalf("a non-streaming row carries call stream totals: %+v", row.StreamTotals)
	}
	encoded, marshalErr := json.Marshal(row)
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	if !strings.Contains(string(encoded), `"stats_measured":false`) {
		t.Fatalf("the row does not state that its stream counters are unmeasured: %s", encoded)
	}
	if strings.Contains(string(encoded), "stream_totals") {
		t.Fatalf("a row with no measured stream serialized stream_totals: %s", encoded)
	}
}

// TestMeasuredEmptyStreamIsNotAnUnmeasuredZero covers the other side of the same
// field: a stream that WAS measured and delivered nothing must report measured
// zeroes, so presence, not magnitude, carries the provenance.
func TestMeasuredEmptyStreamIsNotAnUnmeasuredZero(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
	}))
	t.Cleanup(server.Close)

	timeouts := DefaultTimeouts()
	timeouts.IdleChunk = 5 * time.Second
	var records []AttemptRecord
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)),
		WithTimeouts(timeouts),
		WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
	)
	sink := &syncBuffer{}
	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	if err == nil {
		t.Fatal("an empty stream was reported as success")
	}
	if len(records) != 1 || !records[0].StatsMeasured {
		t.Fatalf("attempt records = %+v; want one row that states its stream was measured", records)
	}
	row := BuildErrorRecord(err, "req-7961-l2-empty", http.StatusBadGateway, time.Second, StatsFromError(err))
	if !row.StatsMeasured {
		t.Fatalf("a measured empty stream was recorded as unmeasured: %+v", row)
	}
	if row.StreamTotals == nil {
		t.Fatal("a measured empty stream did not record call stream totals")
	}
	if row.StreamTotals.BytesReceived != 0 || row.StreamTotals.ContentDeltas != 0 || row.StreamTotals.Heartbeats != 0 {
		t.Fatalf("stream totals = %+v; a stream that delivered nothing must report measured zeroes", row.StreamTotals)
	}
}

// TestPreStreamFailureKeepsTheCallsMeasuredStreamTotals covers the second half:
// attempt 1 streams and heartbeats but ends without content, attempt 2 fails
// before a stream exists. LastAttemptStats is correctly reset for attempt 2, so
// the row's own counters stay unmeasured — but the call totals must still carry
// what attempt 1 actually delivered.
func TestPreStreamFailureKeepsTheCallsMeasuredStreamTotals(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, ": keep-alive\n\n: keep-alive\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	t.Cleanup(broken.Close)
	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(unavailable.Close)

	var records []AttemptRecord
	router := NewRouter(mustParse(t, twoProviderConfig(t, broken.URL, unavailable.URL)),
		WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
	)
	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Attempted) != 2 {
		t.Fatalf("error = %v; want a two-attempt exhaustion", err)
	}
	if exhausted.LastAttemptStats != nil {
		t.Fatalf("the final attempt borrowed an earlier attempt's statistics: %+v", *exhausted.LastAttemptStats)
	}
	if exhausted.CallStats == nil {
		t.Fatal("the call did not accumulate the stream attempt's measurements")
	}
	if exhausted.CallStats.Heartbeats != 2 || exhausted.CallStats.BytesReceived <= 0 || exhausted.CallStats.ContentDeltas != 0 {
		t.Fatalf("call stats = %+v; want two heartbeats, measured bytes and zero content deltas", *exhausted.CallStats)
	}

	row := BuildErrorRecord(err, "req-7961-l2-multi", http.StatusBadGateway, time.Second, StatsFromError(err))
	if row.StatsMeasured || row.BytesReceived != 0 || row.ContentDelta != 0 {
		t.Fatalf("the failing attempt's own counters are not unmeasured: %+v", row)
	}
	if row.StreamTotals == nil {
		t.Fatal("the earlier stream's measurements were erased from the per-call row")
	}
	if want := *exhausted.CallStats; row.StreamTotals.Heartbeats != want.Heartbeats ||
		row.StreamTotals.BytesReceived != want.BytesReceived ||
		row.StreamTotals.ContentDeltas != want.ContentDeltas {
		t.Fatalf("stream totals = %+v; want %+v", row.StreamTotals, want)
	}
	encoded, marshalErr := json.Marshal(row)
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	if !strings.Contains(string(encoded), fmt.Sprintf(`"stream_totals":{"bytes_received":%d`, row.StreamTotals.BytesReceived)) {
		t.Fatalf("the per-call totals are not on the row: %s", encoded)
	}

	// The per-attempt rows keep their OWN provenance: attempt 1 measured a
	// stream, attempt 2 did not.
	if len(records) != 2 {
		t.Fatalf("attempt records = %d; want 2", len(records))
	}
	if !records[0].StatsMeasured || records[0].Heartbeats != 2 {
		t.Fatalf("attempt 1 lost its measured stream facts: %+v", records[0])
	}
	if records[1].StatsMeasured {
		t.Fatalf("attempt 2 claims measured stream facts it never had: %+v", records[1])
	}
}
