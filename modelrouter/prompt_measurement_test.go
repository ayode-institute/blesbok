// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// the prompt measurements every record must carry.
//
// The original artifacts answered "the model never answered" only from
// category/bytes/content_deltas; they could not state how large the PROMPT was,
// how much of the declared context window it claimed, or what the provider said
// it cost. These tests pin that each value is a MEASUREMENT of the serialized
// request (or of the provider's own usage frame), never a default.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func promptMeasurementBody() map[string]json.RawMessage {
	return map[string]json.RawMessage{
		"messages": json.RawMessage(`[{"role":"user","content":"measure this prompt"}]`),
	}
}

// TestAttemptRecordCarriesPromptMeasurements pins the non-streaming half: the
// per-attempt record states the serialized payload's bytes, the conservative
// token estimate derived from them, and the declared window/budget the attempt
// was measured against.
func TestAttemptRecordCarriesPromptMeasurements(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	var captured []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(server.Close)

	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
	var records []AttemptRecord
	router := NewRouter(mustParse(t, doc), WithAttemptRecorder(func(record AttemptRecord) {
		records = append(records, record)
	}))
	if _, err := router.Execute(context.Background(), "orchestrator", promptMeasurementBody()); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want exactly one", len(records))
	}
	record := records[0]
	if len(captured) == 0 {
		t.Fatal("the provider received no request body, so the measurement cannot be checked")
	}
	if record.PromptBytes != int64(len(captured)) {
		t.Fatalf("prompt_bytes = %d; want the serialized payload's %d bytes", record.PromptBytes, len(captured))
	}
	wantEstimate := estimatePromptTokens(int64(len(captured)))
	if record.PromptTokensEstimate != wantEstimate {
		t.Fatalf("prompt_tokens_estimate = %d; want the conservative %d", record.PromptTokensEstimate, wantEstimate)
	}
	if record.ContextWindowTokens != 1048576 {
		t.Fatalf("context_window_tokens = %d; want the declared 1048576", record.ContextWindowTokens)
	}
	if want := int(float64(record.ContextWindowTokens) * DefaultContextBudgetFraction); record.ContextBudgetTokens != want {
		t.Fatalf("context_budget_tokens = %d; want %d", record.ContextBudgetTokens, want)
	}
	// No usage frame arrived, so the provider's own count must be ABSENT, not
	// zero-invented as if the provider had reported zero tokens.
	if record.PromptTokensReported != 0 {
		t.Fatalf("prompt_tokens_reported = %d without a usage frame", record.PromptTokensReported)
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "prompt_tokens_reported") {
		t.Fatalf("a record without a usage frame serialized prompt_tokens_reported: %s", encoded)
	}
}

// TestStreamRecordCarriesReportedPromptTokens pins the other half: when the
// provider sends a usage frame, its own prompt-token count is recorded as a
// measurement alongside the estimate.
func TestStreamRecordCarriesReportedPromptTokens(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	upstream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"}}]}\n\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":4321,\"completion_tokens\":2}}\n\n" +
		"data: [DONE]\n\n"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(upstream))
	}))
	t.Cleanup(server.Close)

	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
	var records []AttemptRecord
	router := NewRouter(mustParse(t, doc), WithAttemptRecorder(func(record AttemptRecord) {
		records = append(records, record)
	}))
	sink := &syncBuffer{}
	if _, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil); err != nil {
		t.Fatalf("execute stream: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("attempt records = %d; want exactly one", len(records))
	}
	record := records[0]
	if record.PromptTokensReported != 4321 {
		t.Fatalf("prompt_tokens_reported = %d; want the provider's 4321", record.PromptTokensReported)
	}
	if record.PromptBytes <= 0 || record.PromptTokensEstimate <= 0 {
		t.Fatalf("prompt measurements were not carried on the stream record: %+v", record)
	}
}

// TestErrorRecordCarriesFailingPromptMeasurements pins the caller-visible
// failure row: the prompt of the failing attempt is part of the classification,
// so "the model never answered" can be read against the prompt that was sent.
func TestErrorRecordCarriesFailingPromptMeasurements(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"boom"}`))
	}))
	t.Cleanup(server.Close)

	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", server.URL, 1)
	doc = strings.Replace(doc, `[{"provider": "vercel", "model": "deepseek-flash-max"}, {"provider": "openrouter", "model": "deepseek-flash-max"}]`, `[{"provider": "vercel", "model": "deepseek-flash-max"}]`, 1)
	router := NewRouter(mustParse(t, doc))
	_, err := router.Execute(context.Background(), "orchestrator", promptMeasurementBody())
	if err == nil {
		t.Fatal("a 500 response was reported as success")
	}
	record := BuildErrorRecord(err, "req-7961", http.StatusBadGateway, 0, StatsFromError(err))
	if record.PromptBytes <= 0 {
		t.Fatalf("failure row carries no prompt_bytes: %+v", record)
	}
	if want := estimatePromptTokens(record.PromptBytes); record.PromptTokensEstimate != want {
		t.Fatalf("prompt_tokens_estimate = %d; want %d for %d bytes", record.PromptTokensEstimate, want, record.PromptBytes)
	}
	if record.ContextWindowTokens != 1048576 || record.ContextBudgetTokens <= 0 {
		t.Fatalf("failure row lost the declared window/budget: %+v", record)
	}
	if record.PromptTokensReported != 0 {
		t.Fatalf("failure row invented prompt_tokens_reported = %d", record.PromptTokensReported)
	}
}

// TestErrorRecordStatesWhetherResponseHeadersArrived pins the fact errors.jsonl
// was missing: whether the provider's response headers
// arrived, and its status when they did. A zero byte count is truthful in both
// cases, so without these fields a row could not separate "the provider never
// answered" from "it answered and delivered nothing".
func TestErrorRecordStatesWhetherResponseHeadersArrived(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")

	t.Run("an HTTP status failure reports the status", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"boom"}`))
		}))
		t.Cleanup(server.Close)

		router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)))
		_, err := router.Execute(context.Background(), "orchestrator", promptMeasurementBody())
		if err == nil {
			t.Fatal("a 500 response was reported as success")
		}
		record := BuildErrorRecord(err, "req-7961-l5a", http.StatusBadGateway, 0, StatsFromError(err))
		if !record.ResponseHeaders || record.UpstreamStatus != http.StatusInternalServerError {
			t.Fatalf("response_headers/http_status = %v/%d; want true/500", record.ResponseHeaders, record.UpstreamStatus)
		}
	})

	t.Run("a transport failure reports no headers", func(t *testing.T) {
		closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		closedURL := closed.URL
		closed.Close()

		router := NewRouter(mustParse(t, singleProviderStreamConfig(t, closedURL)))
		_, err := router.Execute(context.Background(), "orchestrator", promptMeasurementBody())
		if err == nil {
			t.Fatal("a refused connection was reported as success")
		}
		record := BuildErrorRecord(err, "req-7961-l5b", http.StatusBadGateway, 0, StatsFromError(err))
		if record.ResponseHeaders || record.UpstreamStatus != 0 {
			t.Fatalf("response_headers/http_status = %v/%d; want false/0 for a provider that never answered",
				record.ResponseHeaders, record.UpstreamStatus)
		}
	})

	t.Run("an established stream that delivers nothing reports 200", func(t *testing.T) {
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
		router := NewRouter(mustParse(t, singleProviderStreamConfig(t, server.URL)), WithTimeouts(timeouts))
		sink := &syncBuffer{}
		_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
		if err == nil {
			t.Fatal("an empty stream was reported as success")
		}
		record := BuildErrorRecord(err, "req-7961-l5c", http.StatusBadGateway, 0, StatsFromError(err))
		if !record.ResponseHeaders || record.UpstreamStatus != http.StatusOK {
			t.Fatalf("response_headers/http_status = %v/%d; want true/200 for an established stream",
				record.ResponseHeaders, record.UpstreamStatus)
		}
		// The field is written even when false, so a reader grepping the row gets
		// an answer instead of an absent key.
		encoded, marshalErr := json.Marshal(BuildErrorRecord(&AttemptError{Provider: "vercel"}, "req", 502, 0, nil))
		if marshalErr != nil {
			t.Fatalf("marshal: %v", marshalErr)
		}
		if !strings.Contains(string(encoded), `"response_headers":false`) {
			t.Fatalf("an unattempted row did not state response_headers: %s", encoded)
		}
	})
}
