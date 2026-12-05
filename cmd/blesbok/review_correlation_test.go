// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"github.com/ayode-institute/blesbok/modelrouter"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type correlationBody struct{ reads int }

func (b *correlationBody) Read([]byte) (int, error) { b.reads++; return 0, io.EOF }
func (b *correlationBody) Close() error             { return nil }
func TestAuditReviewCorrelationRefusesBeforeBodyAndRetainsValidJoin(t *testing.T) {
	a := testAudit(t)
	called := 0
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called++
		c := modelrouter.ReviewCorrelationFromContext(r.Context())
		if c.ReviewID != "review-a" {
			t.Error(c)
		}
		w.WriteHeader(204)
	})
	body := &correlationBody{}
	r := httptest.NewRequest("POST", "/v1/chat/completions", body)
	r.Header.Set("Authorization", "Bearer "+a.token)
	r.Header.Set(modelrouter.ReviewCorrelationHeader, "bad")
	w := httptest.NewRecorder()
	a.handler(next).ServeHTTP(w, r)
	if w.Code != 400 || body.reads != 0 || called != 0 {
		t.Fatal(w.Code, body.reads, called)
	}
	r = httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader("{}"))
	r.Header.Set("Authorization", "Bearer "+a.token)
	if e := modelrouter.SetReviewCorrelation(r.Header, modelrouter.ReviewCorrelation{Version: 1, Mode: "review", ReviewID: "review-a", SegmentID: "segment-a", CallerRequestID: "caller-a"}); e != nil {
		t.Fatal(e)
	}
	w = httptest.NewRecorder()
	a.handler(next).ServeHTTP(w, r)
	if w.Code != 204 || called != 1 {
		t.Fatal(w.Code, called)
	}
	evidence := allEvidence(t, a.store.Dir)
	for _, want := range []string{`"kind":"correlated"`, `"reviewId":"review-a"`, `"segmentId":"segment-a"`, `"callerRequestId":"caller-a"`} {
		if !strings.Contains(evidence, want) {
			t.Errorf("missing durable correlation %s", want)
		}
	}
}
