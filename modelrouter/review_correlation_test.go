// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

const reviewCorrelationWire = `{"version":1,"mode":"review","reviewId":"review-7817","segmentId":"segment-2","callerRequestId":"call-3"}`

func TestReviewCorrelationMalformedRefusesBeforeProvider(t *testing.T) {
	for name, values := range map[string][]string{
		"empty": {""}, "invalid": {"secret malformed"}, "version": {strings.Replace(reviewCorrelationWire, `"version":1`, `"version":2`, 1)},
		"missing-segment":  {strings.Replace(reviewCorrelationWire, `"segmentId":"segment-2",`, "", 1)},
		"duplicate-key":    {strings.Replace(reviewCorrelationWire, `"version":1`, `"version":1,"version":1`, 1)},
		"duplicate-header": {reviewCorrelationWire, reviewCorrelationWire}, "oversize": {strings.Repeat("x", maxReviewCorrelationHeaderBytes+1)},
		"unknown-key": {strings.TrimSuffix(reviewCorrelationWire, "}") + `,"extra":true}`},
	} {
		t.Run(name, func(t *testing.T) {
			server, upstream, _ := newTestServer(t)
			request := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"orchestrator/deepseek-flash-max","messages":[]}`))
			request.Header.Set("Authorization", "Bearer "+testGatewayToken)
			for _, value := range values {
				request.Header.Add("X-Klipspringer-Correlation", value)
			}
			response := httptest.NewRecorder()
			server.Handler().ServeHTTP(response, request)
			if response.Code != http.StatusBadRequest || upstream.count() != 0 {
				t.Fatalf("malformed correlation reached provider: status=%d providerCalls=%d", response.Code, upstream.count())
			}
			if strings.Contains(response.Body.String(), "secret malformed") {
				t.Fatal("diagnostic leaked input")
			}
		})
	}
}

func TestReviewCorrelationRecordedOnCallAndAttempt(t *testing.T) {
	var observed []map[string]any
	record := func(_ string, value any) error {
		b, e := json.Marshal(value)
		if e != nil {
			return e
		}
		var row map[string]any
		if e = json.Unmarshal(b, &row); e != nil {
			return e
		}
		observed = append(observed, row)
		return nil
	}
	recorder := &PayloadRecorder{Dir: t.TempDir(), EventSink: record}
	fixture := newRouterFixture(t, WithAttemptRecorder(recorder.AppendAttemptRecord))
	server, e := NewServer(fixture.cfg, fixture.router, testGatewayToken)
	if e != nil {
		t.Fatal(e)
	}
	server.SetTrace(recorder)
	request := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"orchestrator/deepseek-flash-max","messages":[]}`))
	request.Header.Set("Authorization", "Bearer "+testGatewayToken)
	request.Header.Set("X-Klipspringer-Correlation", reviewCorrelationWire)
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != 200 {
		t.Fatalf("valid twin status=%d", response.Code)
	}
	count := 0
	for _, row := range observed {
		if row["req_id"] == nil || row["outcome"] == nil {
			continue
		}
		count++
		c, ok := row["correlation"].(map[string]any)
		if !ok || c["reviewId"] != "review-7817" || c["segmentId"] != "segment-2" || c["callerRequestId"] != "call-3" {
			t.Errorf("missing structured correlation on %v", row["outcome"])
		}
	}
	if count != 2 {
		t.Fatalf("expected call and attempt, got %d", count)
	}
}

func TestReviewCorrelationHeaderContextAndAuthentication(t *testing.T) {
	var valid ReviewCorrelation
	if e := json.Unmarshal([]byte(reviewCorrelationWire), &valid); e != nil {
		t.Fatal(e)
	}
	h := http.Header{"x-klipspringer-correlation": {reviewCorrelationWire}}
	got, e := ReviewCorrelationFromHeader(h)
	if e != nil || got != valid {
		t.Fatal(got, e)
	}
	h[ReviewCorrelationHeader] = []string{reviewCorrelationWire}
	if _, e = ReviewCorrelationFromHeader(h); !errors.Is(e, ErrReviewCorrelation) {
		t.Fatal("case-aliased duplicate accepted")
	}
	if e = SetReviewCorrelation(h, valid); e != nil || len(h) != 1 {
		t.Fatal("setter left ambiguous aliases", h, e)
	}
	before := h.Clone()
	bad := valid
	bad.Version = 2
	if e = SetReviewCorrelation(h, bad); e == nil || !reflect.DeepEqual(before, h) {
		t.Fatal("invalid setter changed headers", h, e)
	}
	if SetReviewCorrelation(nil, valid) == nil {
		t.Fatal("nil headers accepted")
	}
	if _, e = WithReviewCorrelation(nil, valid); e == nil {
		t.Fatal("nil context accepted")
	}
	if _, e = WithReviewCorrelation(context.Background(), bad); e == nil {
		t.Fatal("invalid context accepted")
	}
	ctx, e := WithReviewCorrelation(context.Background(), valid)
	if e != nil {
		t.Fatal(e)
	}
	valid.ReviewID = "changed-after-context-copy"
	if ReviewCorrelationFromContext(ctx).ReviewID != "review-7817" {
		t.Fatal("context aliases caller value")
	}
	absent, e := ReviewCorrelationFromHeader(nil)
	if e != nil || absent.Mode != "unattributed" || absent.Reason == "" {
		t.Fatal("absent correlation fabricated", absent, e)
	}
	server, upstream, _ := newTestServer(t)
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{}`))
	r.Header.Set(ReviewCorrelationHeader, "invalid")
	w := httptest.NewRecorder()
	server.Handler().ServeHTTP(w, r)
	if w.Code != 401 || upstream.count() != 0 {
		t.Fatal("correlation ran before authentication", w.Code)
	}
}

type correlationRoundTripper struct {
	base http.RoundTripper
	t    *testing.T
}

func (r correlationRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.Header.Get(ReviewCorrelationHeader) != "" {
		r.t.Error("review correlation leaked to upstream")
	}
	return r.base.RoundTrip(request)
}
func TestReviewCorrelationFallbackFailureAndIndependentContexts(t *testing.T) {
	for _, failure := range []bool{false, true} {
		t.Run(map[bool]string{false: "fallback", true: "failure"}[failure], func(t *testing.T) {
			var mu sync.Mutex
			var rows []map[string]any
			sink := func(_ string, value any) error {
				b, e := json.Marshal(value)
				if e != nil {
					return e
				}
				var row map[string]any
				if e = json.Unmarshal(b, &row); e != nil {
					return e
				}
				mu.Lock()
				rows = append(rows, row)
				mu.Unlock()
				return nil
			}
			recorder := &PayloadRecorder{Dir: t.TempDir(), EventSink: sink}
			first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get(ReviewCorrelationHeader) != "" {
					t.Error("header leaked")
				}
				w.WriteHeader(500)
			}))
			defer first.Close()
			second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if failure {
					w.WriteHeader(500)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
			}))
			defer second.Close()
			doc := strings.Replace(strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", first.URL, 1), "https://openrouter.ai/api/v1", second.URL, 1)
			t.Setenv("AI_GATEWAY_API_KEY", "synthetic-first")
			t.Setenv("OPENROUTER_API_KEY", "synthetic-second")
			cfg := mustParse(t, doc)
			router := NewRouter(cfg, WithAttemptRecorder(recorder.AppendAttemptRecord), WithTransportDecorator(func(base http.RoundTripper) http.RoundTripper { return correlationRoundTripper{base, t} }))
			server, e := NewServer(cfg, router, testGatewayToken)
			if e != nil {
				t.Fatal(e)
			}
			server.SetTrace(recorder)
			req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"orchestrator/deepseek-flash-max","messages":[]}`))
			req.Header.Set("Authorization", "Bearer "+testGatewayToken)
			req.Header.Set(ReviewCorrelationHeader, reviewCorrelationWire)
			w := httptest.NewRecorder()
			server.Handler().ServeHTTP(w, req)
			if failure && w.Code < 400 || !failure && w.Code != 200 {
				t.Fatal(w.Code)
			}
			attempts, terminals := 0, 0
			for _, row := range rows {
				if row["req_id"] == nil {
					continue
				}
				if row["parent_context"] != nil {
					attempts++
				} else if row["outcome"] != nil || row["category"] != nil {
					terminals++
				} else {
					continue
				}
				c, ok := row["correlation"].(map[string]any)
				if !ok || c["reviewId"] != "review-7817" || c["callerRequestId"] != "call-3" {
					t.Errorf("correlation missing from record %v", row["outcome"])
				}
			}
			if attempts != 2 || terminals != 1 {
				t.Fatalf("attempts=%d terminals=%d", attempts, terminals)
			}
		})
	}
	// Contexts are independent, including when the caller mutates its local value.
	var wg sync.WaitGroup
	for _, id := range []string{"review-A", "review-B"} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			c := ReviewCorrelation{Version: 1, Mode: "review", ReviewID: id, SegmentID: "segment", CallerRequestID: "call"}
			ctx, e := WithReviewCorrelation(context.Background(), c)
			if e != nil || ReviewCorrelationFromContext(ctx).ReviewID != id {
				t.Errorf("cross-request correlation: %s %v", id, e)
			}
		}(id)
	}
	wg.Wait()
}

func TestReviewCorrelationConcurrentStreamingAndUnattributed(t *testing.T) {
	var mu sync.Mutex
	var rows []map[string]any
	sink := func(_ string, v any) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		var row map[string]any
		if err = json.Unmarshal(b, &row); err != nil {
			return err
		}
		mu.Lock()
		rows = append(rows, row)
		mu.Unlock()
		return nil
	}
	recorder := &PayloadRecorder{Dir: t.TempDir(), EventSink: sink}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(ReviewCorrelationHeader) != "" {
			t.Error("private correlation reached provider")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Write([]byte(sseStream))
	}))
	defer upstream.Close()
	t.Setenv("AI_GATEWAY_API_KEY", "synthetic")
	t.Setenv("OPENROUTER_API_KEY", "synthetic")
	doc := strings.ReplaceAll(strings.ReplaceAll(testConfigJSON, "https://ai-gateway.vercel.sh/v1", upstream.URL), "https://openrouter.ai/api/v1", upstream.URL)
	cfg := mustParse(t, doc)
	router := NewRouter(cfg, WithAttemptRecorder(recorder.AppendAttemptRecord))
	server, err := NewServer(cfg, router, testGatewayToken)
	if err != nil {
		t.Fatal(err)
	}
	server.SetTrace(recorder)
	var wg sync.WaitGroup
	expected := map[string]string{}
	for _, id := range []string{"review-A", "review-B", ""} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"orchestrator/deepseek-flash-max","messages":[],"stream":true}`))
			req.Header.Set("Authorization", "Bearer "+testGatewayToken)
			if id != "" {
				err := SetReviewCorrelation(req.Header, ReviewCorrelation{Version: 1, Mode: "review", ReviewID: id, SegmentID: "segment", CallerRequestID: "call-" + id})
				if err != nil {
					t.Error(err)
					return
				}
			}
			w := httptest.NewRecorder()
			server.Handler().ServeHTTP(w, req)
			if w.Code != 200 || !strings.Contains(w.Body.String(), "[DONE]") {
				t.Errorf("stream %s: %d %s", id, w.Code, w.Body.String())
				return
			}
			mu.Lock()
			expected[w.Header().Get("X-Modelrouter-Request-Id")] = id
			mu.Unlock()
		}(id)
	}
	wg.Wait()
	if len(expected) != 3 {
		t.Fatalf("request IDs not unique: %v", expected)
	}
	count := map[string]int{}
	for _, row := range rows {
		requestID, ok := row["req_id"].(string)
		if !ok || row["outcome"] == nil {
			continue
		}
		id, ok := expected[requestID]
		if !ok {
			t.Fatalf("unknown call %s", requestID)
		}
		c, ok := row["correlation"].(map[string]any)
		if !ok {
			t.Fatal("missing correlation")
		}
		if id == "" {
			if c["mode"] != "unattributed" || c["reason"] != "not-supplied" || c["reviewId"] != nil {
				t.Errorf("fabricated association: %v", c)
			}
		} else if c["reviewId"] != id || c["callerRequestId"] != "call-"+id {
			t.Errorf("cross-call association: %v expected %s", c, id)
		}
		count[requestID]++
	}
	for id := range expected {
		if count[id] != 2 {
			t.Errorf("call %s: want attempt and terminal, got %d", id, count[id])
		}
	}
}

// pinnedCorrelationCorpusSHA256 pins the correlation corpus this build is checked
// against. The corpus travels as data rather than as a Go import: the wire value
// is a contract between producers, and a contract that only holds when two
// modules are compiled together is not a contract. Changing the corpus is a
// deliberate act that shows up as a new digest in a review.
const pinnedCorrelationCorpusSHA256 = "7c2a21d2c792be66caa0c0a5c1d975a6071c8bc7e49408d7b493f4dd80befe83"

func correlationCorpus(t *testing.T) []struct{ Name, Input, Expected string } {
	t.Helper()
	wire, err := os.ReadFile(filepath.Join("testdata", "correlation-corpus-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(wire)
	if got := hex.EncodeToString(sum[:]); got != pinnedCorrelationCorpusSHA256 {
		t.Fatalf("correlation corpus digest changed: %s", got)
	}
	var cases []struct{ Name, Input, Expected string }
	if err = json.Unmarshal(wire, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("correlation corpus is empty")
	}
	return cases
}

func TestReviewCorrelationPinnedCorpusAtAdmission(t *testing.T) {
	for _, test := range correlationCorpus(t) {
		t.Run(test.Name, func(t *testing.T) {
			server, upstream, _ := newTestServer(t)
			req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"orchestrator/deepseek-flash-max","messages":[]}`))
			req.Header.Set("Authorization", "Bearer "+testGatewayToken)
			req.Header.Set(ReviewCorrelationHeader, test.Input)
			result := httptest.NewRecorder()
			server.Handler().ServeHTTP(result, req)
			if test.Expected == "valid" {
				if result.Code != 200 || upstream.count() != 1 {
					t.Fatalf("valid shared fixture refused: %d", result.Code)
				}
			} else if result.Code != 400 || upstream.count() != 0 {
				t.Fatalf("invalid/unsupported shared fixture admitted: %d", result.Code)
			}
		})
	}
	// A maximum-length Unicode reason is valid in the shared contract and
	// exceeds the originally proposed 2KiB transport cap.
	c := ReviewCorrelation{Version: 1, Mode: "unattributed", Reason: strings.Repeat("🌍", 512)}
	h := http.Header{}
	if err := SetReviewCorrelation(h, c); err != nil {
		t.Fatal("shared boundary rejected", err)
	}
	got, err := ReviewCorrelationFromHeader(h)
	if err != nil || got != c {
		t.Fatal("shared boundary changed", got, err)
	}
}

func TestAuxiliaryRoutingEventsRemainExplicitlyUnattributed(t *testing.T) {
	now, _ := probeClock()
	router := coolingRouter(t, now)
	var events []RoutingEvent
	router.logf = func(event RoutingEvent) { events = append(events, event) }
	router.setCooldown("vercel", "", time.Minute, FailureServer)
	state := router.cooldown(ResolvedProfile{Provider: "vercel"})
	if !router.markProbed("orchestrator", blockedChoice{profile: ResolvedProfile{Provider: "vercel"}, state: state}) {
		t.Fatal("probe not claimed")
	}
	router.logSyntheticTruncation(ResolvedProfile{Provider: "vercel"}, 10, 20)
	if len(events) != 2 {
		t.Fatal(events)
	}
	for _, event := range events {
		if event.Correlation.Validate() != nil || event.Correlation.Mode != "unattributed" {
			t.Fatal("auxiliary event fabricated attribution", event.Correlation)
		}
	}
}
