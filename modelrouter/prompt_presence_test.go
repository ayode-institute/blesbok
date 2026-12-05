// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// a prompt-token zero must say WHICH zero
// it is.
//
// prompt_tokens_reported is omitted when it is zero, so an unmeasured zero and a
// provider-measured zero serialized identically. Non-streaming rows in particular
// never parse a usage frame, so their zero is always the unmeasured one. The
// records now carry prompt_tokens_reported_measured, true only when a usage frame
// supplied the count.
//
// MUTATION KILLED: dropping the measured flag from the reader, the event or either
// record builder fails the assertions below — a measured zero then reports false,
// and a non-streaming row loses nothing it should have kept.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// runStreamWithUsage serves one content delta and, when usage is non-empty, one
// usage frame carrying it, then [DONE], and returns the single attempt record.
func runStreamWithUsage(t *testing.T, usage string) AttemptRecord {
	t.Helper()
	payload := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"}}]}\n\n"
	if usage != "" {
		payload += "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":" + usage + "}\n\n"
	}
	payload += "data: [DONE]\n\n"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(payload))
	}))
	t.Cleanup(server.Close)

	var records []AttemptRecord
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)),
		WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
	)
	sink := &syncBuffer{}
	if _, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil); err != nil {
		t.Fatalf("the stream failed: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want one", len(records))
	}
	return records[0]
}

func TestMeasuredZeroPromptTokensIsDistinguishableFromUnmeasured(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")

	t.Run("a provider-reported zero is measured", func(t *testing.T) {
		record := runStreamWithUsage(t, `{"prompt_tokens":0,"completion_tokens":2}`)
		if record.PromptTokensReported != 0 {
			t.Fatalf("prompt_tokens_reported = %d; the provider reported zero", record.PromptTokensReported)
		}
		if !record.PromptTokensReportedMeasured {
			t.Fatal("a provider-reported zero was recorded as UNMEASURED")
		}
		encoded, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(encoded), `"prompt_tokens_reported_measured":true`) {
			t.Fatalf("the measured-zero row does not state the measurement: %s", encoded)
		}
	})

	t.Run("an absent usage frame is unmeasured even though it reads zero", func(t *testing.T) {
		record := runStreamWithUsage(t, "")
		if record.PromptTokensReported != 0 || record.PromptTokensReportedMeasured {
			t.Fatalf("no usage frame must be an UNMEASURED zero, got value=%d measured=%v",
				record.PromptTokensReported, record.PromptTokensReportedMeasured)
		}
		encoded, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(encoded), "prompt_tokens_reported") {
			t.Fatalf("an unmeasured row serialized a prompt_tokens_reported field: %s", encoded)
		}
	})
}

// TestNonStreamingTraceRowReportsThePromptMeasurementPresence pins the
// non-streaming half: such an attempt never observes a usage frame, so its zero
// must be explicitly unmeasured rather than indistinguishable from a measured
// zero. It also pins both cases on the caller-visible failure row.
func TestNonStreamingTraceRowReportsThePromptMeasurementPresence(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"boom"}`))
	}))
	t.Cleanup(server.Close)

	var records []AttemptRecord
	router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)),
		WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
	)
	_, err := router.Execute(context.Background(), "orchestrator", promptMeasurementBody())
	if err == nil {
		t.Fatal("a 500 response was reported as success")
	}
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want one", len(records))
	}
	if records[0].PromptTokensReportedMeasured {
		t.Fatal("a non-streaming attempt reported a measured prompt-token count")
	}
	failure := BuildErrorRecord(err, "req-7961-l2", http.StatusBadGateway, 0, StatsFromError(err))
	if failure.PromptTokensReportedMeasured {
		t.Fatal("a non-streaming failure row reported a measured prompt-token count")
	}
	encoded, marshalErr := json.Marshal(failure)
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	if strings.Contains(string(encoded), "prompt_tokens_reported") {
		t.Fatalf("a non-streaming failure row serialized prompt_tokens_reported: %s", encoded)
	}

	// The OTHER case on the same projection: a measured zero stays measured.
	measuredZero := BuildErrorRecord(&AttemptError{Provider: "vercel", Category: FailureNoContentFromProvider},
		"req-7961-l2b", http.StatusBadGateway, 0,
		&StreamStats{PromptTokensReported: 0, PromptTokensReportedMeasured: true})
	if !measuredZero.PromptTokensReportedMeasured {
		t.Fatal("a measured zero was flattened into an unmeasured zero on the failure row")
	}
	encoded, marshalErr = json.Marshal(measuredZero)
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	if !strings.Contains(string(encoded), `"prompt_tokens_reported_measured":true`) {
		t.Fatalf("a measured-zero failure row does not state the measurement: %s", encoded)
	}
}
