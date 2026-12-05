// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

// a terminal failure that happens AFTER the response was
// committed must still end the stream by name.
//
// ExecuteStream starts transport heartbeats once a provider answers 2xx, and a
// heartbeat COMMITS the HTTP response. A later profile can then be refused by
// the pre-call context guard before its request is issued, or fail terminally
// (malformed/refusal). At that point no status line can carry the failure, so
// the only channel left is the in-band terminal frame — and the call record has
// to agree with what the caller actually received.
//
// Both tests below fail if the terminal frame stops being written, and the
// second also fails if the commitment snapshot stops travelling on the error
// (the record would read `partial_stream` for a stream that delivered no answer
// at all).

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// postCommitTerminalConfigJSON declares a roomy first choice and a second
// choice whose window is one token, so the 0.8 fraction floors its budget to
// zero and the guard refuses every non-empty prompt.
const postCommitTerminalConfigJSON = `{
  "providers": {
    "vercel": {
      "api": "chat-completions",
      "base_url": "https://ai-gateway.vercel.sh/v1",
      "api_key_env": "AI_GATEWAY_API_KEY",
      "models": {"deepseek-flash-max": {"id": "vendor/roomy-model", "context_window_tokens": 1000000}}
    },
    "openrouter": {
      "api": "chat-completions",
      "base_url": "https://openrouter.ai/api/v1",
      "api_key_env": "OPENROUTER_API_KEY",
      "models": {"tiny": {"id": "vendor/tiny-model", "context_window_tokens": 1}}
    }
  },
  "agents": {
    "orchestrator": {"selection": "preferred", "choices": [
      {"provider": "vercel", "model": "deepseek-flash-max"},
      {"provider": "openrouter", "model": "tiny"}
    ]}
  }
}`

// postCommitTerminalRouter builds the two-choice router over the given servers
// with the property tests need: a heartbeat cadence measured in milliseconds,
// no idle/no-content interference, and the production deadlines otherwise.
func postCommitTerminalRouter(t *testing.T, doc string, roomy, second *httptest.Server) *Router {
	t.Helper()
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	doc = strings.Replace(doc, "https://ai-gateway.vercel.sh/v1", roomy.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", second.URL, 1)
	timeouts := DefaultTimeouts()
	timeouts.IdleChunk = 5 * time.Second
	timeouts.TotalCallDeadline = 30 * time.Second
	timeouts.NoContentProgress = 30 * time.Second
	return NewRouter(mustParse(t, doc), WithTimeouts(timeouts), WithTransportHeartbeat(hbInterval))
}

// committedThenStalled accepts the request (200 + event stream), holds it open
// long enough for the gateway to emit transport heartbeats to the caller, and
// then ends it with no content at all — the state in which the response IS
// committed and the answer is NOT.
func committedThenStalled(t *testing.T) *httptest.Server {
	t.Helper()
	return sseServer(t, func(w http.ResponseWriter, _ *http.Request) {
		flushStreamHeaders(t, w)
		time.Sleep(3 * hbInterval)
	})
}

// terminalErrorFrames returns every JSON `data:` frame carrying an error
// envelope, which is what the consumer's parser classifies as a terminal
// failure (as opposed to a chunk or a [DONE] terminator).
func terminalErrorFrames(t *testing.T, body string) []struct {
	Message string
	Type    string
	Code    int
} {
	t.Helper()
	var frames []struct {
		Message string
		Type    string
		Code    int
	}
	for _, line := range strings.Split(body, "\n") {
		payload, present := strings.CutPrefix(line, "data: ")
		if !present || payload == "[DONE]" {
			continue
		}
		var envelope struct {
			Error *struct {
				Message string `json:"message"`
				Type    string `json:"type"`
				Code    int    `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal([]byte(payload), &envelope); err != nil {
			continue
		}
		if envelope.Error == nil {
			continue
		}
		frames = append(frames, struct {
			Message string
			Type    string
			Code    int
		}{envelope.Error.Message, envelope.Error.Type, envelope.Error.Code})
	}
	return frames
}

// TestPostCommitGuardRefusalTerminatesTheCommittedStream is the H1 regression:
// provider 1 commits the response with heartbeats and fails pre-content, then
// provider 2 is refused by the guard before its request. The caller must receive
// a terminal error frame naming the refusal (not a body that simply stops), and
// the call record must say `stream_error_frame` rather than `partial_stream`.
func TestPostCommitGuardRefusalTerminatesTheCommittedStream(t *testing.T) {
	const token = "test-token-0123456789abcdef"
	roomy := committedThenStalled(t)
	var tinyCalls atomic.Int32
	tiny := sseServer(t, func(w http.ResponseWriter, _ *http.Request) {
		tinyCalls.Add(1)
		// The guard must refuse before any request is issued for this profile.
		flushStreamHeaders(t, w)
	})

	router := postCommitTerminalRouter(t, postCommitTerminalConfigJSON, roomy, tiny)
	server, err := NewServer(router.cfg, router, token)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	dir := t.TempDir()
	server.SetTrace(&PayloadRecorder{Dir: dir})
	gateway := httptest.NewServer(server.Handler())
	t.Cleanup(gateway.Close)

	response, body := postOverflowStream(t, gateway.URL, token)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; the response was committed by heartbeats, so it must be 200", response.StatusCode)
	}
	bodyText := string(body)
	if !strings.Contains(bodyText, ": keep-alive\n\n") {
		t.Fatal("no heartbeat was emitted before the failure, so the post-commit path was not exercised")
	}
	if tinyCalls.Load() != 0 {
		t.Fatalf("provider calls = %d; the guard must refuse before issuing a request", tinyCalls.Load())
	}
	frames := terminalErrorFrames(t, bodyText)
	if len(frames) != 1 {
		t.Fatalf("terminal error frames = %d; want exactly 1 (a committed stream must still end by name)", len(frames))
	}
	frame := frames[0]
	if !strings.Contains(frame.Message, FailurePromptOverContextBudget) {
		t.Fatalf("terminal frame message = %q; want it to name %q", frame.Message, FailurePromptOverContextBudget)
	}
	if frame.Type != "all_providers_failed" || frame.Code != http.StatusUnprocessableEntity {
		t.Fatalf("terminal frame type/code = %q/%d; want the terminal all_providers_failed/422 envelope", frame.Type, frame.Code)
	}
	if !strings.HasSuffix(bodyText, "data: [DONE]\n\n") {
		t.Fatalf("the stream does not end with [DONE]:\n%q", tailOf(bodyText, 160))
	}
	if strings.Index(bodyText, ": keep-alive") > strings.Index(bodyText, `"error"`) {
		t.Fatal("the terminal frame was written before the heartbeat, so it is not the last thing the caller sees")
	}

	// The record must agree with the wire: 200 + terminal frame is
	// stream_error_frame, never a partial answer.
	record := waitForCallRecord(t, dir)
	if record.Outcome != OutcomeStreamErrorFrame {
		t.Fatalf("call outcome = %q; want %q", record.Outcome, OutcomeStreamErrorFrame)
	}
	if !record.HeadersCommitted || record.ContentCommitted {
		t.Fatalf("call commitments = headers:%v content:%v; want a committed response with no content",
			record.HeadersCommitted, record.ContentCommitted)
	}
	errRecord := waitForOverflowErrorRecord(t, dir)
	if errRecord.Category != FailurePromptOverContextBudget {
		t.Fatalf("error record category = %q; want %q", errRecord.Category, FailurePromptOverContextBudget)
	}
}

// TestPostCommitTerminalAttemptCarriesTheCommitment pins the second half of H1:
// a TERMINAL attempt failure (here a 400 the router classifies as malformed) on
// a fallback attempt after the response was committed. The returned error must
// carry the commitment facts, because that snapshot is what makes the record
// truthful, and the carrier must still unwrap to the attempt so every existing
// classification keeps working.
func TestPostCommitTerminalAttemptCarriesTheCommitment(t *testing.T) {
	roomy := committedThenStalled(t)
	rejects := sseServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"message":"bad request"}}`))
	})

	// The second choice must be big enough to ADMIT the prompt: this test is
	// about a terminal response failure, not about the pre-call guard.
	admissible := strings.Replace(postCommitTerminalConfigJSON, `"context_window_tokens": 1}`, `"context_window_tokens": 1000000}`, 1)
	router := postCommitTerminalRouter(t, admissible, roomy, rejects)
	sink := &syncBuffer{}
	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, sink, nil)
	if err == nil {
		t.Fatal("a terminal abort was reported as success")
	}
	var terminal *PostCommitTerminalError
	if !errors.As(err, &terminal) {
		t.Fatalf("error = %T; want the post-commit terminal carrier", err)
	}
	if !terminal.Commit.HeadersCommitted || terminal.Commit.ContentCommitted {
		t.Fatalf("carrier commit = %+v; want committed headers with no content", terminal.Commit)
	}
	if terminal.Commit.Heartbeats == 0 {
		t.Fatal("the carrier reports no transport heartbeats")
	}
	var attempt *AttemptError
	if !errors.As(err, &attempt) {
		t.Fatalf("error = %v; the carrier must unwrap to the attempt it ended on", err)
	}
	if attempt.Category != FailureMalformed {
		t.Fatalf("category = %q; want %q", attempt.Category, FailureMalformed)
	}
	if !postCommitNoContentFailure(err) {
		t.Fatal("the post-commit terminal failure was not recognised as the in-stream terminal case")
	}
	if commit := failureCommit(err); !commit.HeadersCommitted || commit.ContentCommitted {
		t.Fatalf("failureCommit = %+v; the commitment facts must be read from the carrier", commit)
	}
	frames := terminalErrorFrames(t, sink.String())
	if len(frames) != 1 {
		t.Fatalf("terminal error frames = %d; want exactly 1", len(frames))
	}
	if !strings.Contains(frames[0].Message, FailureMalformed) {
		t.Fatalf("terminal frame message = %q; want it to name %q", frames[0].Message, FailureMalformed)
	}
	record := BuildErrorRecord(err, "req-7961-h1", http.StatusBadGateway, 0, StatsFromError(err))
	if record.Category != FailureMalformed {
		t.Fatalf("error record category = %q; want %q", record.Category, FailureMalformed)
	}
}

// tailOf returns at most limit trailing bytes of s, for failure messages.
func tailOf(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	return s[len(s)-limit:]
}
