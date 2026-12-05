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

type lifecycleDeliveryWriter struct {
	*httptest.ResponseRecorder
	sink                *lifecycleTestSink
	mode                string
	terminalBeforeWrite bool
	writes              int
}

func (w *lifecycleDeliveryWriter) Write(b []byte) (int, error) {
	w.writes++
	for _, row := range w.sink.rows {
		if row.ModelCall != nil && row.ModelCall.Lifecycle.FinishedAt != "" {
			w.terminalBeforeWrite = true
		}
	}
	if w.mode == "write" {
		return 0, errors.New("synthetic client write failure")
	}
	if w.mode == "short" {
		return len(b) / 2, nil
	}
	return w.ResponseRecorder.Write(b)
}
func (w *lifecycleDeliveryWriter) FlushError() error {
	if w.mode == "flush" {
		return errors.New("synthetic client flush failure")
	}
	return nil
}
func TestLifecycleNonStreamingDeliveryState(t *testing.T) {
	for _, mode := range []string{"success", "write", "short", "flush"} {
		t.Run(mode, func(t *testing.T) {
			sink := &lifecycleTestSink{}
			g := lifecycleTestGateway(t, sink)
			f := newRouterFixture(t, WithLifecycle(g))
			server, err := NewServer(f.cfg, f.router, "synthetic-delivery-token")
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"orchestrator/deepseek-flash-max","messages":[{"role":"user","content":"test"}]}`))
			req.Header.Set("Authorization", "Bearer synthetic-delivery-token")
			req.Header.Set("Content-Type", "application/json")
			w := &lifecycleDeliveryWriter{ResponseRecorder: httptest.NewRecorder(), sink: sink, mode: mode}
			server.Handler().ServeHTTP(w, req)
			if w.writes != 1 {
				t.Fatalf("response writes: got %d, want 1; status %d", w.writes, w.Code)
			}
			if w.terminalBeforeWrite {
				t.Error("typed call completed before client delivery")
			}
			final := sink.rows[len(sink.rows)-1].ModelCall
			wantState, wantOutcome := "completed", "success"
			if mode != "success" {
				wantState, wantOutcome = "failed", "failed"
			}
			if final == nil || final.Lifecycle.State != wantState || final.Transport.Outcome != wantOutcome {
				t.Fatalf("delivery mode %s: wrong typed terminal %+v", mode, final)
			}
			if err := g.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func TestLifecycleContextGuardIsRefusedTransport(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(map[bool]string{false: "nonstream", true: "stream"}[stream], func(t *testing.T) {
			sink := &lifecycleTestSink{}
			g := lifecycleTestGateway(t, sink)
			f := newRouterFixture(t)
			cfg := mustParse(t, strings.Replace(tinyWindowConfigJSON, "https://ai-gateway.vercel.sh/v1", f.vercelURL, 1))
			r := NewRouter(cfg, WithLifecycle(g))
			body := guardedBody(strings.Repeat("x", 400))
			var err error
			if stream {
				body["stream"] = json.RawMessage(`true`)
				_, err = r.ExecuteStream(context.Background(), "orchestrator", body, nil, httptest.NewRecorder(), nil)
			} else {
				_, err = r.Execute(context.Background(), "orchestrator", body)
			}
			if err == nil || f.vercel.count() != 0 {
				t.Fatal("guard did not refuse before dispatch", err, f.vercel.count())
			}
			found := false
			for _, row := range sink.rows {
				if a := row.ProviderAttempt; a != nil && a.Lifecycle.FinishedAt != "" {
					found = true
					if a.Transport.Outcome != "refused" || a.Transport.Category != FailurePromptOverContextBudget {
						t.Fatalf("local refusal recorded as provider transport failure: %+v", a.Transport)
					}
				}
			}
			if !found {
				t.Fatal("refused attempt disappeared")
			}
		})
	}
}
func TestLifecycleUnsettledAttemptCannotCloseGateway(t *testing.T) {
	sink := &lifecycleTestSink{}
	g := lifecycleTestGateway(t, sink)
	ctx, err := g.begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err = beginLifecycleAttempt(ctx, ResolvedProfile{Provider: "synthetic", ModelID: "model"}); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(finishLifecycleCall(ctx, errors.New("synthetic interrupted attempt")), ErrLifecyclePublication) {
		t.Fatal("unsettled attempt accepted")
	}
	if !errors.Is(g.Close(), ErrLifecyclePublication) {
		t.Fatal("gateway completed with an unsettled attempt")
	}
	if _, err = g.begin(context.Background()); !errors.Is(err, ErrLifecyclePublication) {
		t.Fatal("gateway admitted work after unresolved attempt")
	}
}

func TestLifecycleBackwardWallClockKeepsTransitionsValid(t *testing.T) {
	sink := &lifecycleTestSink{}
	g := lifecycleTestGateway(t, sink)
	first := g.lastStamp
	g.now = func() time.Time { return first.Add(-time.Hour) }
	f := newRouterFixture(t, WithLifecycle(g))
	if _, err := f.router.Execute(context.Background(), "orchestrator", f.request()); err != nil {
		t.Fatal("backward clock refused work", err)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	for _, row := range sink.rows {
		if row.Timestamp != first.Format(time.RFC3339Nano) {
			t.Fatal("backward or invented timestamp", row.Timestamp)
		}
	}
}

func TestLifecycleHTTPPublicationFailuresKeepAdmissionClosed(t *testing.T) {
	for _, failAt := range []int{5, 6} {
		t.Run(map[int]string{5: "attempt-before-delivery", 6: "call-after-delivery"}[failAt], func(t *testing.T) {
			sink := &lifecycleTestSink{failAt: failAt}
			g := lifecycleTestGateway(t, sink)
			f := newRouterFixture(t, WithLifecycle(g))
			server, err := NewServer(f.cfg, f.router, "synthetic-delivery-token")
			if err != nil {
				t.Fatal(err)
			}
			request := func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"orchestrator/deepseek-flash-max","messages":[{"role":"user","content":"test"}]}`))
				r.Header.Set("Authorization", "Bearer synthetic-delivery-token")
				return r
			}
			w := httptest.NewRecorder()
			server.Handler().ServeHTTP(w, request())
			if failAt == 5 && w.Code == http.StatusOK {
				t.Fatal("uncertain attempt allowed success delivery")
			}
			if failAt == 6 && (w.Code != http.StatusOK || strings.Count(w.Body.String(), "from-vercel") != 1 || strings.Contains(w.Body.String(), "error")) {
				t.Fatal("late failure wrote another response", w.Body.String())
			}
			if !errors.Is(g.Close(), ErrLifecyclePublication) {
				t.Fatal("uncertain publication closed successfully")
			}
			next := httptest.NewRecorder()
			server.Handler().ServeHTTP(next, request())
			if next.Code == http.StatusOK || f.vercel.count() != 1 {
				t.Fatal("uncertain publication admitted new inference")
			}
		})
	}
}

func TestLifecycleDeliveryPanicCannotPublishSuccess(t *testing.T) {
	sink := &lifecycleTestSink{}
	g := lifecycleTestGateway(t, sink)
	f := newRouterFixture(t, WithLifecycle(g))
	func() {
		defer func() {
			if recover() != "synthetic delivery panic" {
				t.Fatal("delivery panic was suppressed or changed")
			}
		}()
		_, _ = f.router.execute(context.Background(), "orchestrator", f.request(), func(*Execution) error { panic("synthetic delivery panic") })
	}()
	last := sink.rows[len(sink.rows)-1].ModelCall
	if last == nil || last.Lifecycle.State != "failed" || last.Transport.Outcome != "failed" {
		t.Fatal("panic recorded as success", last)
	}
	if err := g.Close(); err != nil {
		t.Fatal("settled failed call blocked close", err)
	}
}
