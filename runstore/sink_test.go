// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// TestSinkPostsVersionedCollection pins the wire contract a receiver implements:
// the version, the collection path, and the exact bytes with their digest, so a
// receiver can verify what it stores instead of trusting it.
func TestSinkPostsVersionedCollection(t *testing.T) {
	var got SinkBody
	var method, contentType string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, contentType = r.Method, r.Header.Get("Content-Type")
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	records := []byte("{\"sequence\":1}\n{\"sequence\":2}\n")
	if err := SinkProjector(SinkConfig{Endpoint: server.URL})(t.TempDir()+"/@events", records); err != nil {
		t.Fatalf("sink refused a healthy post: %v", err)
	}
	if method != http.MethodPost || contentType != "application/json" {
		t.Fatalf("method=%s content-type=%s", method, contentType)
	}
	sum := sha256.Sum256(records)
	if got.Version != SinkVersion || got.Bytes != len(records) || got.SHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("body header fields wrong: %+v", got)
	}
	if got.Records != string(records) || !strings.HasSuffix(got.Collection, "/@events") {
		t.Fatalf("body content wrong: collection=%q records=%q", got.Collection, got.Records)
	}
}

// TestSinkRetriesUntilSuccessAndThenGivesUp pins bounded retry: a transient
// refusal is retried, a permanent one is reported with the count, because a
// projection that silently stopped would leave a run's evidence incomplete.
func TestSinkRetriesUntilSuccessAndThenGivesUp(t *testing.T) {
	var posts int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		posts++
		if posts == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	project := SinkProjector(SinkConfig{Endpoint: server.URL, Attempts: 2, RetryDelay: -1})
	if err := project("run/@events", []byte("{}\n")); err != nil {
		t.Fatalf("second attempt should succeed: %v", err)
	}
	if posts != 2 {
		t.Fatalf("posts = %d, want 2", posts)
	}

	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer failing.Close()
	err := SinkProjector(SinkConfig{Endpoint: failing.URL, Attempts: 3, RetryDelay: -1})("run/@events", []byte("{}\n"))
	if err == nil {
		t.Fatal("a permanently failing sink must report an error")
	}
	for _, want := range []string{failing.URL, "status 503", "3 attempt(s)"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not name %q", err, want)
		}
	}
}

// TestSinkBearerTokenComesFromTheEnvironment pins that the token is read at post
// time from a named variable, never carried in configuration, and that a missing
// value is an error rather than an unauthenticated post.
func TestSinkBearerTokenComesFromTheEnvironment(t *testing.T) {
	var authorization string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorization = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	t.Setenv("SINK_TOKEN", "fixture-token")
	project := SinkProjector(SinkConfig{Endpoint: server.URL, TokenEnv: "SINK_TOKEN"})
	if err := project("run/@events", []byte("{}\n")); err != nil {
		t.Fatal(err)
	}
	if authorization != "Bearer fixture-token" {
		t.Fatalf("authorization = %q", authorization)
	}

	t.Setenv("SINK_TOKEN", " ")
	if err := project("run/@events", []byte("{}\n")); err == nil || !strings.Contains(err.Error(), "SINK_TOKEN") {
		t.Fatalf("an empty token variable must refuse the post: %v", err)
	}
}

// TestMultiProjectsEverywhereAndReportsEachFailure pins the fanout: a sink
// outage must not stop the local projection, and a local failure must not stop
// the sink.
func TestMultiProjectsEverywhereAndReportsEachFailure(t *testing.T) {
	var order []string
	var mu sync.Mutex
	record := func(name string, err error) Projector {
		return func(string, []byte) error {
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
			return err
		}
	}
	localFailure := record("local", assertError{})
	if err := Multi(localFailure, record("sink", nil))("run/@events", nil); err == nil {
		t.Fatal("the local failure must be reported")
	}
	if len(order) != 2 || order[0] != "local" || order[1] != "sink" {
		t.Fatalf("both projectors must run: %v", order)
	}
	order = nil
	sinkFailure := record("sink", assertError{})
	if err := Multi(record("local", nil), sinkFailure)("run/@events", nil); err == nil {
		t.Fatal("the sink failure must be reported")
	}
	if len(order) != 2 {
		t.Fatalf("both projectors must run: %v", order)
	}
}

// TestSinkRefusesWhatCannotWork pins configuration refusals: a non-http endpoint
// is refused on use, so a typo cannot silently disable the sink.
func TestSinkRefusesWhatCannotWork(t *testing.T) {
	for _, endpoint := range []string{"", "ftp://example.test/sink", "not a url", "/relative/path"} {
		if err := SinkProjector(SinkConfig{Endpoint: endpoint})("run/@events", nil); err == nil {
			t.Fatalf("endpoint %q accepted", endpoint)
		}
	}
}

type assertError struct{}

func (assertError) Error() string { return "fixture failure" }
