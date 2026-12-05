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
	"github.com/ayode-institute/blesbok/records"
	"github.com/ayode-institute/blesbok/runstore"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type lifecycleTestSink struct {
	mu     sync.Mutex
	rows   []records.Record
	failAt int
}

func (s *lifecycleTestSink) RecordLifecycle(r records.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failAt == len(s.rows)+1 {
		return errors.New("synthetic persistence outage")
	}
	r.SchemaVersion = 1
	r.StreamID = "test-stream"
	r.Sequence = int64(len(s.rows) + 1)
	r.EventID = fmt.Sprintf("test-event-%d", r.Sequence)
	wire, e := records.Encode(r)
	if e != nil {
		return e
	}
	r, e = records.Decode(wire)
	if e != nil {
		return e
	}
	rows := append(append([]records.Record(nil), s.rows...), r)
	if e = records.ValidateHistory(rows); e != nil {
		return e
	}
	s.rows = rows
	return nil
}
func lifecycleTestGateway(t *testing.T, s *lifecycleTestSink) *GatewayLifecycle {
	t.Helper()
	raw := records.Reference{Version: 1, Host: "host", Path: "/synthetic/manifest.json", Length: 1, SHA256: strings.Repeat("a", 64), MediaType: "application/json", ArtifactVersion: "blesbok-run-v1"}
	g, e := StartGatewayLifecycle(s, raw, records.Known("orchestrator"), records.Unknown("test fixture"))
	if e != nil {
		t.Fatal(e)
	}
	return g
}
func TestLifecycleRouterSuccessPreservesCorrelation(t *testing.T) {
	s := &lifecycleTestSink{}
	g := lifecycleTestGateway(t, s)
	f := newRouterFixture(t, WithLifecycle(g))
	corr := ReviewCorrelation{Version: 1, Mode: "review", ReviewID: "review", SegmentID: "segment", CallerRequestID: "caller"}
	ctx, e := WithReviewCorrelation(context.Background(), corr)
	if e != nil {
		t.Fatal(e)
	}
	result, e := f.router.Execute(ctx, "orchestrator", f.request())
	if e != nil || result == nil {
		t.Fatal(e)
	}
	if e = g.Close(); e != nil {
		t.Fatal(e)
	}
	if len(s.rows) != 7 {
		t.Fatalf("lost lifecycle transitions: %d", len(s.rows))
	}
	for _, r := range s.rows {
		if r.ModelCall != nil && r.ModelCall.Correlation != corr {
			t.Fatal("call correlation changed")
		}
		if r.ProviderAttempt != nil && r.ProviderAttempt.Correlation != corr {
			t.Fatal("attempt correlation changed")
		}
	}
	if s.rows[4].ProviderAttempt.Lifecycle.State != "completed" || s.rows[5].ModelCall.Lifecycle.State != "completed" || s.rows[6].Gateway.Lifecycle.State != "completed" {
		t.Fatal("missing terminal states")
	}
	if s.rows[5].ModelCall.Usage.Input.State != "unknown" {
		t.Fatal("fabricated usage")
	}
}
func TestLifecycleRouterPublicationFailureStopsInference(t *testing.T) {
	for _, failAt := range []int{2, 3, 4, 5, 6} {
		t.Run(fmt.Sprint(failAt), func(t *testing.T) {
			s := &lifecycleTestSink{failAt: failAt}
			g := lifecycleTestGateway(t, s)
			f := newRouterFixture(t, WithLifecycle(g))
			result, e := f.router.Execute(context.Background(), "orchestrator", f.request())
			if !errors.Is(e, ErrLifecyclePublication) || result != nil {
				t.Fatal("false successful call", e)
			}
			want := 0
			if failAt >= 5 {
				want = 1
			}
			if f.vercel.count() != want || f.openrouter.count() != 0 {
				t.Fatalf("provider admitted at wrong boundary %d %d", f.vercel.count(), f.openrouter.count())
			}
			if g.Close() == nil {
				t.Fatal("false successful gateway close")
			}
			if _, e = f.router.Execute(context.Background(), "orchestrator", f.request()); !errors.Is(e, ErrLifecyclePublication) {
				t.Fatal("new call admitted after publication failure")
			}
		})
	}
}
func TestLifecycleRouterFallbackRecordsBothAttempts(t *testing.T) {
	s := &lifecycleTestSink{}
	g := lifecycleTestGateway(t, s)
	f := newRouterFixture(t)
	failed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }))
	defer failed.Close()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", failed.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", f.openURL, 1)
	r := NewRouter(mustParse(t, doc), WithLifecycle(g))
	result, e := r.Execute(context.Background(), "orchestrator", f.request())
	if e != nil || result == nil || result.Meta.Attempts != 2 {
		t.Fatal(result, e)
	}
	if e = g.Close(); e != nil {
		t.Fatal(e)
	}
	var finals []*records.ProviderAttempt
	var finalCall *records.ModelCall
	for _, row := range s.rows {
		if a := row.ProviderAttempt; a != nil && a.Lifecycle.FinishedAt != "" {
			finals = append(finals, a)
		}
		if c := row.ModelCall; c != nil && c.Lifecycle.FinishedAt != "" {
			finalCall = c
		}
	}
	if len(finals) != 2 || finals[0].Transport.Outcome != "failed" || finals[1].Transport.Outcome != "success" || finals[1].PreviousAttemptID != finalCall.ProviderAttemptIDs[0] || finals[1].Ordinal != 2 {
		t.Fatal("fallback lineage incomplete")
	}
}
func TestLifecycleStreamAndConcurrentCallIdentities(t *testing.T) {
	s := &lifecycleTestSink{}
	g := lifecycleTestGateway(t, s)
	r, out := streamingFixture(t, DefaultTimeouts())
	WithLifecycle(g)(r)
	result, e := r.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, out, nil)
	if e != nil || result == nil {
		t.Fatal(e)
	}
	f := newRouterFixture(t, WithLifecycle(g))
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, e := f.router.Execute(context.Background(), "orchestrator", f.request()); e != nil {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	if e = g.Close(); e != nil {
		t.Fatal(e)
	}
	calls := map[string]bool{}
	attempts := map[string]bool{}
	for _, row := range s.rows {
		if row.ModelCall != nil {
			calls[row.RecordID] = true
		}
		if row.ProviderAttempt != nil {
			attempts[row.RecordID] = true
		}
	}
	if len(calls) != 5 || len(attempts) != 5 {
		t.Fatal("shared call/attempt identities", len(calls), len(attempts))
	}
}

func TestLifecycleZeroAttemptRefusalDoesNotInventProvider(t *testing.T) {
	s := &lifecycleTestSink{}
	g := lifecycleTestGateway(t, s)
	ctx, e := g.begin(context.Background())
	if e != nil {
		t.Fatal(e)
	}
	r := &Router{now: time.Now}
	r.recordUnattempted(ctx, "orchestrator", nil, time.Now())
	if e = finishLifecycleCall(ctx, errors.New("no provider eligible")); e != nil {
		t.Fatal("zero-attempt failure misclassified as publication failure", e)
	}
	if e = g.Close(); e != nil {
		t.Fatal(e)
	}
	for _, row := range s.rows {
		if row.ProviderAttempt != nil {
			t.Fatal("invented provider attempt")
		}
	}
	final := s.rows[len(s.rows)-2].ModelCall
	if final == nil || final.Lifecycle.State != "failed" || len(final.ProviderAttemptIDs) != 0 {
		t.Fatal("zero-attempt failure not recorded")
	}
}

func TestLifecycleCancelledCallIsNotTransportSuccess(t *testing.T) {
	s := &lifecycleTestSink{}
	g := lifecycleTestGateway(t, s)
	f := newRouterFixture(t, WithLifecycle(g))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if result, e := f.router.Execute(ctx, "orchestrator", f.request()); e == nil || result != nil {
		t.Fatal("cancelled call succeeded")
	}
	if f.vercel.count() != 0 || f.openrouter.count() != 0 {
		t.Fatal("cancelled call reached provider")
	}
	final := s.rows[len(s.rows)-1].ModelCall
	if final == nil || final.Lifecycle.State != "cancelled" || final.Transport.Outcome != "cancelled" {
		t.Fatal("cancellation lost")
	}
	if e := g.Close(); e != nil {
		t.Fatal(e)
	}
}

type lifecycleBrokenWriter struct{}

func (lifecycleBrokenWriter) Write([]byte) (int, error) {
	return 0, errors.New("synthetic client write failure")
}
func TestLifecycleFailedDeliveryNeverCompletesCall(t *testing.T) {
	s := &lifecycleTestSink{}
	g := lifecycleTestGateway(t, s)
	r, _ := streamingFixture(t, DefaultTimeouts())
	WithLifecycle(g)(r)
	if result, e := r.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, lifecycleBrokenWriter{}, nil); e == nil || result != nil {
		t.Fatal("broken client delivery succeeded")
	}
	final := s.rows[len(s.rows)-1].ModelCall
	if final == nil || final.Lifecycle.State != "failed" || final.Transport.Outcome != "failed" {
		t.Fatal("broken delivery recorded as success")
	}
	if e := g.Close(); e != nil {
		t.Fatal(e)
	}
}

func TestLifecycleRealJournalAcrossManyCallsAndReplay(t *testing.T) {
	projected := map[string][]byte{}
	project := func(path string, b []byte) error { projected[path] = bytes.Clone(b); return nil }
	store, e := runstore.New(t.TempDir(), "orchestrator", func(b []byte) ([]byte, error) { return b, nil }, project)
	if e != nil {
		t.Fatal(e)
	}
	defer store.Close()
	if e = runstore.SyncWrite(filepath.Join(store.Dir, "manifest.json"), []byte(`{"synthetic":true}`)); e != nil {
		t.Fatal(e)
	}
	ref, e := store.RunReference()
	if e != nil {
		t.Fatal(e)
	}
	g, e := StartGatewayLifecycle(store, ref, records.Known("orchestrator"), records.Unknown("test fixture"))
	if e != nil {
		t.Fatal(e)
	}
	f := newRouterFixture(t, WithLifecycle(g))
	start := time.Now()
	for i := 0; i < 70; i++ {
		if e = store.Record("events", map[string]any{"kind": "synthetic diagnostic"}); e != nil {
			t.Fatal(e)
		}
		if _, e = f.router.Execute(context.Background(), "orchestrator", f.request()); e != nil {
			t.Fatal(i, e)
		}
	}
	if e = g.Close(); e != nil {
		t.Fatal(e)
	}
	if e = store.Close(); e != nil {
		t.Fatal(e)
	}
	t.Logf("70 calls committed in %s", time.Since(start))
	reader, e := runstore.OpenCollection(store.Dir, "lifecycle.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer reader.Close()
	decoder := json.NewDecoder(reader)
	var rows []records.Record
	for {
		var r records.Record
		e = decoder.Decode(&r)
		if e == io.EOF {
			break
		}
		if e != nil {
			t.Fatal(e)
		}
		rows = append(rows, r)
	}
	if len(rows) != 352 {
		t.Fatal("history lost at collection rollover", len(rows))
	}
	if e = records.ValidateHistory(rows); e != nil {
		t.Fatal(e)
	}
	var aggregate []records.Record
	for path, b := range projected {
		if !strings.HasSuffix(path, "/@events") {
			continue
		}
		for _, line := range bytes.Split(bytes.TrimSpace(b), []byte{'\n'}) {
			r, e := records.Decode(line)
			if e != nil {
				t.Fatal(e)
			}
			aggregate = append(aggregate, r)
		}
	}
	// A mixed lifecycle/capture history must admit cleanly: the two row families
	// share one stream and one sequence, so a validator that treated them as
	// separate histories would report a conflict here.
	if e = records.ValidateHistory(aggregate); e != nil {
		t.Fatal(e)
	}
	before := map[string][]byte{}
	for path, b := range projected {
		before[path] = bytes.Clone(b)
	}
	if e = runstore.ReplayToUnverifiedSink(store.Dir, project); e != nil {
		t.Fatal(e)
	}
	for path, b := range before {
		if !bytes.Equal(b, projected[path]) {
			t.Fatal("replay changed lifecycle projection")
		}
	}
}
