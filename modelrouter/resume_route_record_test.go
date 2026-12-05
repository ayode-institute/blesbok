// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"os"
	"path/filepath"
	"testing"
)

// A request id can appear more than once in the journal: a pre-content fallback records
// the provider that FAILED, then the retry records the provider that answered. The pin
// must name the attempt that produced the output, or a replay is pinned to a provider
// that has nothing to replay.
func TestRecordedRouteNamesTheAttemptThatAnswered(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "journal"), 0o755); err != nil {
		t.Fatal(err)
	}
	lines := `{"collection":"modelrouter","data":{"req_id":"req-1","provider":"openrouter","model":"m-one","effort":"low"}}
{"collection":"modelrouter","data":{"req_id":"req-1","provider":"vercel","model":"m-two","effort":"high"}}
`
	path := filepath.Join(dir, "journal", "s000000000000.jsonl")
	if err := os.WriteFile(path, []byte(lines), 0o600); err != nil {
		t.Fatal(err)
	}

	route, ok := findRecordedRoute(dir, "req-1")
	if !ok {
		t.Fatal("no route recorded for a request id that appears twice")
	}
	if route.Provider != "vercel" || route.Model != "m-two" || route.Effort != "high" {
		t.Fatalf("route = %+v; want the LAST attempt (the one that answered), not the failed one", route)
	}

	// A different request id is still absent rather than silently borrowed.
	if _, ok := findRecordedRoute(dir, "req-2"); ok {
		t.Fatal("a request id that was never recorded produced a route")
	}
}

// Effort is merged into the upstream parameters at send time, so it is not part of the
// recorded body and an absent value would let a replay drop to the default effort. It
// was set on the RoutingEvent and then dropped by the record builder.
func TestAttemptRecordCarriesEffort(t *testing.T) {
	event := RoutingEvent{Provider: "vercel", ModelID: "m", Effort: "high", Attempt: 1, Outcome: "success"}
	record := BuildAttemptRecord(event)
	if record.Effort != "high" {
		t.Fatalf("attempt record effort = %q; want %q", record.Effort, "high")
	}
}
