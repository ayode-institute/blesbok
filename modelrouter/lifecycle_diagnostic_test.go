// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ayode-institute/blesbok/records"
	"github.com/ayode-institute/blesbok/runstore"
)

type diagnosticLifecycleSink struct {
	store         *runstore.Store
	failAt, calls int
	cause         error
}

func (s *diagnosticLifecycleSink) RecordLifecycle(r records.Record) error {
	s.calls++
	if s.calls == s.failAt {
		return s.cause
	}
	return s.store.RecordLifecycle(r)
}

func diagnosticStore(t *testing.T) *runstore.Store {
	t.Helper()
	store, err := runstore.New(t.TempDir(), "orchestrator", func(b []byte) ([]byte, error) { return b, nil }, func(string, []byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	if err := runstore.SyncWrite(filepath.Join(store.Dir, "manifest.json"), []byte(`{"synthetic":true}`)); err != nil {
		t.Fatal(err)
	}
	return store
}

func diagnosticGateway(t *testing.T, store *runstore.Store, sink LifecycleSink) *GatewayLifecycle {
	t.Helper()
	ref, err := store.RunReference()
	if err != nil {
		t.Fatal(err)
	}
	g, err := StartGatewayLifecycle(sink, ref, records.Known("orchestrator"), records.Unknown("synthetic fixture"))
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func diagnosticRequest(review string, stream bool) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(fmt.Sprintf(`{"model":"orchestrator/deepseek-flash-max","stream":%t,"messages":[{"role":"user","content":"test"}]}`, stream)))
	req.Header.Set("Authorization", "Bearer "+testGatewayToken)
	corr := ReviewCorrelation{Version: 1, Mode: "review", ReviewID: review, SegmentID: review + "-segment", CallerRequestID: review + "-caller"}
	wire, _ := json.Marshal(corr)
	req.Header.Set(ReviewCorrelationHeader, string(wire))
	return req
}

func diagnosticRows(t *testing.T, store *runstore.Store) []map[string]any {
	t.Helper()
	reader, err := runstore.OpenCollection(store.Dir, "errors.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var rows []map[string]any
	decoder := json.NewDecoder(reader)
	for {
		var row map[string]any
		if err := decoder.Decode(&row); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
	}
	return rows
}

func TestLifecycleDiagnosticRouteRetainsFirstOrigin(t *testing.T) {
	for _, tc := range []struct {
		failAt     int
		stage      string
		dispatched int
	}{
		{2, "model-call.active", 0}, {5, "provider-attempt.completed", 1}, {6, "model-call.completed", 1},
	} {
		t.Run(fmt.Sprint(tc.failAt), func(t *testing.T) {
			store := diagnosticStore(t)
			sink := &diagnosticLifecycleSink{store: store, failAt: tc.failAt, cause: errors.Join(errors.New("synthetic-secret /private/synthetic-storage"), records.ErrLimit)}
			g := diagnosticGateway(t, store, sink)
			fixture := newRouterFixture(t, WithLifecycle(g))
			server, err := NewServer(fixture.cfg, fixture.router, testGatewayToken)
			if err != nil {
				t.Fatal(err)
			}
			server.trace = &PayloadRecorder{Dir: store.Dir, EventSink: store.Record}
			first := httptest.NewRecorder()
			server.Handler().ServeHTTP(first, diagnosticRequest("first-review", false))
			if tc.failAt == 6 {
				if first.Code != 200 || strings.Count(first.Body.String(), "from-vercel") != 1 || strings.Contains(first.Body.String(), "lifecycle_publication") {
					t.Fatal("late publication rewrote response", first.Body.String())
				}
			} else if first.Code != 500 || !strings.Contains(first.Body.String(), `"code":"lifecycle_publication_incomplete"`) || first.Header().Get("X-Should-Retry") != "false" {
				t.Fatal("lost precommit classification", first.Code, first.Header(), first.Body.String())
			}
			second := httptest.NewRecorder()
			server.Handler().ServeHTTP(second, diagnosticRequest("later-review", false))
			if second.Code != 500 || !strings.Contains(second.Body.String(), `"code":"lifecycle_publication_incomplete"`) || second.Header().Get("X-Should-Retry") != "false" {
				t.Fatal("poisoned request misclassified", second.Body.String())
			}
			if fixture.vercel.count() != tc.dispatched || fixture.openrouter.count() != 0 {
				t.Fatal("provider work duplicated or invented", fixture.vercel.count(), fixture.openrouter.count())
			}
			if !errors.Is(g.Close(), ErrLifecyclePublication) {
				t.Fatal("uncertain gateway completed")
			}
			rows := diagnosticRows(t, store)
			if len(rows) != 2 {
				t.Fatal("failure history missing", len(rows))
			}
			firstOrigin, ok := rows[0]["lifecycle_failure"].(map[string]any)
			if !ok {
				t.Fatal("first publication origin missing", rows[0])
			}
			if firstOrigin["stage"] != tc.stage || firstOrigin["cause"] != "record_limit" || firstOrigin["gateway_id"] != g.id || firstOrigin["record_id"] == "" {
				t.Fatal("wrong first cause", firstOrigin)
			}
			if firstOrigin["correlation"].(map[string]any)["reviewId"] != "first-review" {
				t.Fatal("origin correlation lost", firstOrigin)
			}
			before, _ := json.Marshal(firstOrigin)
			after, _ := json.Marshal(rows[1]["lifecycle_failure"])
			if !bytes.Equal(before, after) {
				t.Fatal("first failure overwritten", string(before), string(after))
			}
			for i, row := range rows {
				want := []string{"first-review", "later-review"}[i]
				if row["category"] != "lifecycle_publication_incomplete" || row["correlation"].(map[string]any)["reviewId"] != want || row["req_id"] == "" {
					t.Fatal("request attribution changed", row)
				}
				wire, _ := json.Marshal(row)
				if strings.Contains(string(wire), "synthetic-secret") || strings.Contains(string(wire), "/private/") {
					t.Fatal("raw sink error persisted", string(wire))
				}
			}
			if rows[0]["req_id"] == rows[1]["req_id"] {
				t.Fatal("request IDs reused")
			}
		})
	}
}

func TestLifecycleDiagnosticWrappedAndUnrelated(t *testing.T) {
	for _, failure := range []error{ErrLifecyclePublication, fmt.Errorf("synthetic-secret: %w", ErrLifecyclePublication), errors.Join(context.DeadlineExceeded, ErrLifecyclePublication)} {
		w := httptest.NewRecorder()
		if status := writeRoutingErrorTo(w, failure); status != 500 || w.Code != 500 || w.Header().Get("X-Should-Retry") != "false" || !strings.Contains(w.Body.String(), `"code":"lifecycle_publication_incomplete"`) || strings.Contains(w.Body.String(), "synthetic-secret") {
			t.Fatal("unsafe lifecycle response", w.Code, w.Body.String())
		}
		if row := BuildErrorRecord(failure, "request", 500, 0, nil); row.Category != "lifecycle_publication_incomplete" {
			t.Fatal("wrapped category lost", row)
		}
	}
	w := httptest.NewRecorder()
	if status := writeRoutingErrorTo(w, errors.New("synthetic-secret")); status != 500 || !strings.Contains(w.Body.String(), `"code":"internal_error"`) || w.Header().Get("X-Should-Retry") != "" || strings.Contains(w.Body.String(), "synthetic-secret") {
		t.Fatal("unrelated error changed", w.Code, w.Body.String())
	}
	if row := BuildErrorRecord(errors.New("other"), "request", 500, 0, nil); row.Category == "lifecycle_publication_incomplete" {
		t.Fatal("unrelated trace changed")
	}
}

func TestLifecycleDiagnosticCauseClassesAndDetachedOrigin(t *testing.T) {
	for _, tc := range []struct {
		cause error
		class string
	}{
		{fmt.Errorf("synthetic-secret: %w", records.ErrConflict), "record_conflict"},
		{&os.PathError{Op: "write", Path: "/private/synthetic-secret", Err: io.ErrShortWrite}, "short_write"},
		{fmt.Errorf("synthetic-secret: %w", context.DeadlineExceeded), "deadline_exceeded"},
		{errors.New("synthetic-secret /private/unknown"), "unknown"},
	} {
		t.Run(tc.class, func(t *testing.T) {
			store := diagnosticStore(t)
			sink := &diagnosticLifecycleSink{store: store, failAt: 2, cause: tc.cause}
			g := diagnosticGateway(t, store, sink)
			_, err := g.begin(context.Background())
			if !errors.Is(err, ErrLifecyclePublication) || err.Error() != "model lifecycle publication incomplete" {
				t.Fatal("unsafe publication error", err)
			}
			row := BuildErrorRecord(err, "first", 500, time.Second, nil)
			wire, _ := json.Marshal(row)
			var parsed map[string]any
			json.Unmarshal(wire, &parsed)
			origin, ok := parsed["lifecycle_failure"].(map[string]any)
			if !ok || origin["cause"] != tc.class || strings.Contains(string(wire), "synthetic-secret") || strings.Contains(string(wire), "/private/") {
				t.Fatal("wrong safe cause", string(wire))
			}
			// The returned record cannot mutate the gateway's retained first cause.
			row.LifecycleFailure.Cause = "changed"
			next := BuildErrorRecord(g.Close(), "next", 500, 0, nil)
			if next.LifecycleFailure.Cause != tc.class {
				t.Fatal("mutable first failure")
			}
		})
	}
}

func TestLifecycleDiagnosticStreamAndDroppedJournal(t *testing.T) {
	store := diagnosticStore(t)
	sink := &diagnosticLifecycleSink{store: store, failAt: 2, cause: records.ErrLimit}
	g := diagnosticGateway(t, store, sink)
	fixture := newRouterFixture(t, WithLifecycle(g))
	server, err := NewServer(fixture.cfg, fixture.router, testGatewayToken)
	if err != nil {
		t.Fatal(err)
	}
	var diagnostics bytes.Buffer
	server.trace = &PayloadRecorder{Dir: store.Dir, Diagnostics: &diagnostics, EventSink: func(collection string, value any) error {
		if collection == "errors" {
			return io.ErrShortWrite
		}
		return store.Record(collection, value)
	}}
	w := httptest.NewRecorder()
	server.Handler().ServeHTTP(w, diagnosticRequest("stream-review", true))
	if w.Code != 500 || w.Header().Get("X-Should-Retry") != "false" || !strings.Contains(w.Body.String(), `"code":"lifecycle_publication_incomplete"`) {
		t.Fatal("stream admission failure hidden", w.Code, w.Body.String())
	}
	if server.trace.dropped.Load() != 1 || !strings.Contains(diagnostics.String(), "trace record dropped:") || !strings.Contains(diagnostics.String(), "short write") {
		t.Fatal("journal failure hidden", diagnostics.String())
	}
	if fixture.vercel.count() != 0 || fixture.openrouter.count() != 0 || !errors.Is(g.Close(), ErrLifecyclePublication) {
		t.Fatal("diagnostic failure allowed effects")
	}
}

// A response writer failure must remain the original transport failure even
// when publishing its terminal lifecycle record also fails.
type diagnosticBrokenResponse struct{ *httptest.ResponseRecorder }

func (w diagnosticBrokenResponse) Write([]byte) (int, error) { return 0, io.ErrShortWrite }

func TestLifecycleDiagnosticCommittedStreamAndWriterFailure(t *testing.T) {
	for _, broken := range []bool{false, true} {
		t.Run(fmt.Sprint(broken), func(t *testing.T) {
			t.Setenv("AI_GATEWAY_API_KEY", "synthetic-vercel-key")
			t.Setenv("OPENROUTER_API_KEY", "synthetic-openrouter-key")
			var dispatched atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				dispatched.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(sseStream))
			}))
			defer upstream.Close()
			doc := strings.ReplaceAll(testConfigJSON, "https://ai-gateway.vercel.sh/v1", upstream.URL)
			doc = strings.ReplaceAll(doc, "https://openrouter.ai/api/v1", upstream.URL)
			store := diagnosticStore(t)
			sink := &diagnosticLifecycleSink{store: store, failAt: 5, cause: records.ErrLimit}
			g := diagnosticGateway(t, store, sink)
			cfg := mustParse(t, doc)
			server, err := NewServer(cfg, NewRouter(cfg, WithLifecycle(g)), testGatewayToken)
			if err != nil {
				t.Fatal(err)
			}
			server.trace = &PayloadRecorder{Dir: store.Dir, EventSink: store.Record}
			response := httptest.NewRecorder()
			var writer http.ResponseWriter = response
			if broken {
				writer = diagnosticBrokenResponse{response}
			}
			server.Handler().ServeHTTP(writer, diagnosticRequest("stream-origin", true))
			if response.Code != 200 || strings.Contains(response.Body.String(), "lifecycle_publication_incomplete") {
				t.Fatal("committed stream rewritten", response.Code, response.Body.String())
			}
			if !broken && (strings.Count(response.Body.String(), "data: [DONE]") != 1 || !strings.Contains(response.Body.String(), "hello")) {
				t.Fatal("stream delivery changed", response.Body.String())
			}
			rows := diagnosticRows(t, store)
			if len(rows) != 1 {
				t.Fatal("missing terminal failure", rows)
			}
			origin := rows[0]["lifecycle_failure"].(map[string]any)
			stage := "provider-attempt.completed"
			if broken {
				stage = "provider-attempt.cancelled"
			}
			if rows[0]["category"] != lifecyclePublicationCode || origin["stage"] != stage || origin["cause"] != "record_limit" {
				t.Fatal("lost lifecycle origin", rows[0])
			}
			if broken && response.Body.Len() != 0 {
				t.Fatal("failed writer received a second response")
			}
			later := httptest.NewRecorder()
			server.Handler().ServeHTTP(later, diagnosticRequest("later-stream", true))
			if later.Code != 500 || later.Header().Get("X-Should-Retry") != "false" || dispatched.Load() != 1 {
				t.Fatal("failed stream replayed", later.Code, dispatched.Load())
			}
			if !errors.Is(g.Close(), ErrLifecyclePublication) {
				t.Fatal("failed publication completed")
			}
		})
	}
}

func TestLifecycleDiagnosticPreservesAttemptClassification(t *testing.T) {
	attempt := &AttemptError{Provider: "synthetic", Profile: "profile", Category: "network", origin: "transport", cause: context.DeadlineExceeded}
	before := BuildErrorRecord(attempt, "first", 500, 0, nil)
	after := BuildErrorRecord(errors.Join(attempt, ErrLifecyclePublication), "first", 500, 0, nil)
	if after.Category != lifecyclePublicationCode || after.FailureKind != before.FailureKind || after.FailureType != before.FailureType || after.Attempts != before.Attempts || after.FailureMessage != before.FailureMessage {
		t.Fatal("original provider classification changed", before, after)
	}
}

func TestLifecycleDiagnosticPreservesWriterError(t *testing.T) {
	store := diagnosticStore(t)
	sink := &diagnosticLifecycleSink{store: store, failAt: 5, cause: records.ErrLimit}
	g := diagnosticGateway(t, store, sink)
	router, _ := streamingFixture(t, DefaultTimeouts())
	WithLifecycle(g)(router)
	result, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, diagnosticBrokenResponse{httptest.NewRecorder()}, nil)
	if result != nil || !errors.Is(err, io.ErrShortWrite) || !errors.Is(err, errStreamDelivery) || !errors.Is(err, ErrLifecyclePublication) {
		t.Fatal("first write error or publication failure lost", result, err)
	}
	if row := BuildErrorRecord(err, "writer", 200, 0, nil); row.LifecycleFailure == nil || row.LifecycleFailure.Cause != "record_limit" {
		t.Fatal("publication diagnostic lost", row)
	}
	if !errors.Is(g.Close(), ErrLifecyclePublication) {
		t.Fatal("failed publication completed")
	}
}
