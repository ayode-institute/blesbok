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
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestSinkEventEmitterPostsBlesboksOwnFormat pins what a receiver of the event
// stream actually gets: the run identity, the exact journal line, and its
// digest — no shared schema, and nothing naming another project.
func TestSinkEventEmitterPostsBlesboksOwnFormat(t *testing.T) {
	var got EventBatch
	var posts int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts++
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	emit, err := SinkEventEmitter(SinkConfig{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	line := []byte(`{"hostId":"h","collection":"requests","sequence":1}` + "\n")
	if err := emit("host/20261204/run-1", "h", line); err != nil {
		t.Fatalf("healthy sink refused: %v", err)
	}
	sum := sha256.Sum256(line)
	if posts != 1 || got.Version != EventStreamVersion || got.Run != "host/20261204/run-1" || got.HostID != "h" {
		t.Fatalf("batch header wrong: %+v", got)
	}
	if got.Events != string(line) || got.Bytes != len(line) || got.SHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("batch body wrong: %+v", got)
	}
	if strings.Contains(got.Events, "registry") || strings.Contains(got.Events, "klipspringer") {
		t.Fatalf("the event stream must not carry another project's vocabulary: %s", got.Events)
	}
}

// TestEventSinkConfigurationIsCheckedAtStartup pins that a sink which cannot
// work is refused when it is configured, not silently dropped.
func TestEventSinkConfigurationIsCheckedAtStartup(t *testing.T) {
	for _, endpoint := range []string{"", "ftp://example.test/sink", "not a url"} {
		if _, err := SinkEventEmitter(SinkConfig{Endpoint: endpoint}); err == nil {
			t.Fatalf("endpoint %q accepted", endpoint)
		}
	}
}

// TestStoreDeliversEachCommittedLineAndSurvivesAFailedSink pins the semantics
// that make the sink safe to add: every committed journal line is delivered,
// and a sink failure is reported on its own — the run keeps working and the
// local projection keeps running.
func TestStoreDeliversEachCommittedLineAndSurvivesAFailedSink(t *testing.T) {
	s, err := New(t.TempDir(), "atlas", identity, func(string, []byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var delivered []string
	s.SetEventSink(func(run, hostID string, line []byte) error {
		if run == "" || hostID == "" {
			t.Fatal("every line must carry its run and host identity")
		}
		delivered = append(delivered, string(line))
		return nil
	})
	if err = s.Record("requests", map[string]string{"req_id": "one"}); err != nil {
		t.Fatal(err)
	}
	if len(delivered) != 1 || !strings.Contains(delivered[0], `"req_id":"one"`) {
		t.Fatalf("delivered = %v", delivered)
	}

	failing, err := New(t.TempDir(), "atlas", identity, func(string, []byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer failing.Close()
	failing.SetEventSink(func(string, string, []byte) error { return errors.New("sink down") })
	if err = failing.Record("requests", map[string]string{"req_id": "two"}); err != nil {
		t.Fatalf("a failed sink must not fail the request: %v", err)
	}
	if failing.SinkError() == nil {
		t.Fatal("a failed sink must be reported")
	}
	if failing.ProjectionError() != nil || failing.Err() != nil {
		t.Fatalf("a sink failure must not stop the run or the projection: %v %v",
			failing.ProjectionError(), failing.Err())
	}
}
