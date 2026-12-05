// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// Timeouts.Validate must be enforced by the
// constructor, not merely available to a caller that remembers to run it.
//
// Invalid timeout configuration used to be accepted by NewRouter and then used
// silently (or, for the guard fields, quietly swapped by an Effective* accessor
// while the record reported a contract nobody configured). The constructor now
// refuses the WHOLE set, falls back to the defaults, and publishes the refusal on
// the router and on every record's deadlines block.
//
// MUTATION KILLED: removing the Validate() call from NewRouter makes
// TestNewRouterRefusesInvalidTimeoutConfiguration see a nil TimeoutProblem and
// an applied invalid value, and it removes timeout_problem from the record.

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestNewRouterRefusesInvalidTimeoutConfiguration proves the constructor acts on
// Validate: the refused set is NOT applied (not even its valid fields), the
// refusal is reportable, and a valid configured set is still applied exactly.
func TestNewRouterRefusesInvalidTimeoutConfiguration(t *testing.T) {
	cfg := mustParse(t, testConfigJSON)
	for _, test := range []struct {
		name      string
		configure func(*Timeouts)
		want      string
	}{
		{
			"negative contentless bound",
			func(timeouts *Timeouts) { timeouts.NoContentProgress = -time.Second },
			"no-content progress bound",
		},
		{
			"contentless bound not below the total-call deadline",
			func(timeouts *Timeouts) {
				timeouts.TotalCallDeadline = 30 * time.Minute
				timeouts.NoContentProgress = timeouts.TotalCallDeadline
			},
			"must be shorter than the total call deadline",
		},
		{
			"fraction above one",
			func(timeouts *Timeouts) { timeouts.ContextBudgetFraction = 1.5 },
			"context budget fraction",
		},
		{
			"NaN fraction",
			func(timeouts *Timeouts) { timeouts.ContextBudgetFraction = math.NaN() },
			"context budget fraction",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			timeouts := DefaultTimeouts()
			test.configure(&timeouts)
			if err := timeouts.Validate(); err == nil {
				t.Fatal("Validate accepted the value this test exists to refuse")
			}
			router := NewRouter(cfg, WithTimeouts(timeouts))
			problem := router.TimeoutProblem()
			if problem == nil {
				t.Fatal("NewRouter accepted an invalid timeout set silently")
			}
			if !strings.Contains(problem.Error(), test.want) {
				t.Fatalf("timeout problem = %q; want it to name %q", problem, test.want)
			}
			if got, want := router.timeouts, DefaultTimeouts(); got != want {
				t.Fatalf("refused set was partially applied:\n got %+v\nwant %+v", got, want)
			}
		})
	}

	t.Run("a valid configured set is applied as given", func(t *testing.T) {
		timeouts := DefaultTimeouts()
		timeouts.NoContentProgress = 5 * time.Minute
		timeouts.ContextBudgetFraction = 0.5
		if err := timeouts.Validate(); err != nil {
			t.Fatalf("the valid set was refused: %v", err)
		}
		router := NewRouter(cfg, WithTimeouts(timeouts))
		if problem := router.TimeoutProblem(); problem != nil {
			t.Fatalf("a valid set was reported as refused: %v", problem)
		}
		if router.timeouts.NoContentProgress != 5*time.Minute || router.timeouts.ContextBudgetFraction != 0.5 {
			t.Fatalf("configured budgets were not applied: %+v", router.timeouts)
		}
	})

	t.Run("nil router has no problem", func(t *testing.T) {
		var router *Router
		if problem := router.TimeoutProblem(); problem != nil {
			t.Fatalf("nil router reported %v", problem)
		}
	})
}

// TestRefusedTimeoutConfigurationTravelsOnTheRecord proves the substitution is
// visible in BOTH artifacts: the deadlines block names the refusal and reports
// the effective default, and the human line carries the refusal marker.
func TestRefusedTimeoutConfigurationTravelsOnTheRecord(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(server.Close)

	timeouts := DefaultTimeouts()
	timeouts.ContextBudgetFraction = 2 // invalid: above one
	var records []AttemptRecord
	var lines []string
	router := NewRouter(mustParse(t, strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", server.URL, 1)),
		WithTimeouts(timeouts),
		WithAttemptRecorder(func(record AttemptRecord) { records = append(records, record) }),
		WithLogger(func(event RoutingEvent) { lines = append(lines, event.LogLine()) }),
	)
	if _, err := router.Execute(context.Background(), "orchestrator", promptMeasurementBody()); err != nil {
		t.Fatalf("execute on a defaulted contract failed: %v", err)
	}
	if len(records) != 1 || len(lines) != 1 {
		t.Fatalf("records=%d lines=%d; want one of each", len(records), len(lines))
	}
	record := records[0]
	if record.Deadlines.TimeoutProblem == "" || !strings.Contains(record.Deadlines.TimeoutProblem, "context budget fraction") {
		t.Fatalf("deadlines.timeout_problem = %q; want the refused fraction named", record.Deadlines.TimeoutProblem)
	}
	if got, want := record.Deadlines.NoContentProgress, DefaultNoContentProgress.String(); got != want {
		t.Fatalf("deadlines.no_content_progress = %q; want the effective default %q", got, want)
	}
	if !strings.Contains(lines[0], "deadlines_refused=true") {
		t.Fatalf("human line does not state the refused contract: %s", lines[0])
	}
}
