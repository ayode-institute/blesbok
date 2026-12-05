// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// trace_directory_7729_test.go — review finding 1 at the package
// boundary: the trace directory is resolved ONCE and the resolved answer is
// validated no matter which input produced it.
//
// The bug was that MODELROUTER_TRACE_DIR was returned as-is, so a gateway
// started with a tmpfs pin (or a checkout-local one) wrote calls.jsonl,
// errors.jsonl, attempts.jsonl and its payload files somewhere a reboot erases
// — or a worktree sweep deletes. Each source is exercised separately here so a
// future edit that validates only one of them fails loudly.

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func traceDirectoryEnv(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

func TestResolveTraceDirectoryValidatesEverySource(t *testing.T) {
	durablePin := "/srv/agent-traces/modelrouter"
	defaultDir := func(stateHome string) string {
		return filepath.Join(stateHome, "blesbok", "traces", strconv.Itoa(os.Getpid()))
	}
	cases := []struct {
		name        string
		env         map[string]string
		wantDir     string
		wantSource  string
		wantRefusal string
	}{
		{
			name:       "an absolute disk-backed pin is honoured and cleaned",
			env:        map[string]string{"MODELROUTER_TRACE_DIR": durablePin + "/"},
			wantDir:    durablePin,
			wantSource: TraceDirectorySourcePin,
		},
		{
			name:        "a tmpfs pin is refused",
			env:         map[string]string{"MODELROUTER_TRACE_DIR": "/tmp/modelrouter-trace"},
			wantSource:  TraceDirectorySourcePin,
			wantRefusal: "volatile-root",
		},
		{
			name:        "a relative pin is refused",
			env:         map[string]string{"MODELROUTER_TRACE_DIR": "modelrouter-trace"},
			wantSource:  TraceDirectorySourcePin,
			wantRefusal: "relative-root",
		},
		{
			name:        "a checkout-local pin is refused",
			env:         map[string]string{"MODELROUTER_TRACE_DIR": "/home/u/project/.artifacts/traces"},
			wantSource:  TraceDirectorySourcePin,
			wantRefusal: "checkout-local",
		},
		{
			name:        "a pin with an embedded newline is refused",
			env:         map[string]string{"MODELROUTER_TRACE_DIR": "/srv/tra\nces"},
			wantSource:  TraceDirectorySourcePin,
			wantRefusal: "malformed-root",
		},
		{
			name:       "no pin resolves the durable root by pid",
			env:        map[string]string{"HOME": "/home/u"},
			wantDir:    defaultDir(filepath.Join("/home/u", ".local", "state")),
			wantSource: TraceDirectorySourceRoot,
		},
		{
			name:       "XDG_STATE_HOME wins over HOME when no pin is set",
			env:        map[string]string{"XDG_STATE_HOME": "/home/u/state", "HOME": "/home/u"},
			wantDir:    defaultDir("/home/u/state"),
			wantSource: TraceDirectorySourceRoot,
		},
		{
			name:        "no state root at all is a refusal, never a fallback",
			env:         map[string]string{},
			wantSource:  TraceDirectorySourceRoot,
			wantRefusal: "no-state-root",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir, source, refusal := ResolveTraceDirectory(traceDirectoryEnv(tc.env))
			if source != tc.wantSource {
				t.Fatalf("source = %q; want %q", source, tc.wantSource)
			}
			if refusal != tc.wantRefusal {
				t.Fatalf("refusal = %q; want %q", refusal, tc.wantRefusal)
			}
			if dir != tc.wantDir {
				t.Fatalf("dir = %q; want %q", dir, tc.wantDir)
			}
			if refusal != "" && dir != "" {
				t.Fatalf("a refused trace directory must carry NO path, got %q", dir)
			}
		})
	}
}

// TestTraceDirectoryReturnsNothingForARefusedPin pins the compatibility
// accessor: a caller that does not need the refusal token gets "" (do not
// write) rather than the unusable pin. Before this fix it got the raw /tmp
// path and started a gateway on tmpfs.
func TestTraceDirectoryReturnsNothingForARefusedPin(t *testing.T) {
	t.Setenv("MODELROUTER_TRACE_DIR", "/tmp/modelrouter-trace")
	if dir := TraceDirectory(); dir != "" {
		t.Fatalf("TraceDirectory() = %q; want no directory for a tmpfs pin", dir)
	}
	t.Setenv("MODELROUTER_TRACE_DIR", "/srv/agent-traces/modelrouter")
	if dir := TraceDirectory(); dir != "/srv/agent-traces/modelrouter" {
		t.Fatalf("TraceDirectory() = %q; want the durable pin", dir)
	}
}

// TestValidateTraceDirectoryUsesTheSharedRule pins that the package's rule is
// durableroot's, not a second copy: every token of the shared refusal set is
// reachable through this entry point.
func TestValidateTraceDirectoryUsesTheSharedRule(t *testing.T) {
	cases := []struct {
		path string
		want string
	}{
		{path: "", want: ""},
		{path: "/srv/agent-traces", want: ""},
		{path: "/tmp/x", want: "volatile-root"},
		{path: "/var/tmp/x", want: "volatile-root"},
		{path: "relative", want: "relative-root"},
		{path: "/home/u/wt/.artifacts/traces", want: "checkout-local"},
		{path: "/srv/tra\nces", want: "malformed-root"},
		{path: "/tmpfoo/traces", want: ""},
	}
	for _, tc := range cases {
		if got := ValidateTraceDirectory(tc.path); got != tc.want {
			t.Errorf("ValidateTraceDirectory(%q) = %q; want %q", tc.path, got, tc.want)
		}
	}
}
