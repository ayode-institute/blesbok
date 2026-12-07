// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Server is an OpenAI-compatible gateway. It exposes five authenticated routes:
// POST /v1/chat/completions, GET /v1/models, POST /v1/resume, GET /v1/progress/<scope> and GET /healthz. Every one of
// them requires the bearer token — including the health check, so an
// unauthenticated prober cannot even learn whether the gateway is running.
type Server struct {
	progress    progressRegistry
	allowedRole string
	// agentProgress is this instance's OWN progress scope when the gateway is
	// agent-logging: one scope, fed by every request it serves, and read by the
	// liveness rows so they never recompute what the registry already measured.
	agentProgress *agentProgressScope
	agentObserve  func([]byte)
	agentFinish   func()
	cfg           *Config
	router        *Router
	token         string
	// trace is the record sink for calls, payloads and caller-visible errors.
	// Nil disables file records; the routing line still carries the same facts.
	trace *PayloadRecorder
	// attribution is the run attribution this gateway records in
	// its trace directory. nil records nothing, which is the explicit
	// unattributed posture — never an implicit default issue.
	attribution *AttributionRecorder
	// attributionHeaders is the slot-to-header mapping the launcher declared.
	// An empty mapping means this gateway reads no per-request attribution.
	attributionHeaders AttributionHeaders
	// attributionBase is what a LAUNCHER declared for this process
	// (`-attribution-*`). A per-request header overrides it, so a standing
	// gateway serving several runs attributes each call to its own run.
	attributionBase Attribution
	// attributionLogf reports failures to record attribution. Attribution is a
	// diagnostic: a write failure must never fail the model call, but it must
	// also never be silent, or a run looks attributed when it is not.
	attributionLogf func(format string, args ...any)
	// resumeRoot is the tree under which POST /v1/resume resolves a run
	// reference. It is deliberately separate from trace.Dir: the recorder's
	// directory is THIS run's, while a resume addresses an EARLIER one. Empty
	// disables the endpoint, which is the correct posture for a gateway that
	// was not told where previous runs live.
	resumeRoot string
}

// SetRole restricts a router run to the role whose instructions were snapshotted.
func (s *Server) SetRole(role string) { s.allowedRole = role }

// SetTrace attaches the record sink. It is a setter rather than a constructor
// argument so every existing construction site keeps compiling.
func (s *Server) SetTrace(recorder *PayloadRecorder) { s.trace = recorder }

// SetResumeRoot declares the tree that POST /v1/resume resolves run references
// beneath. The recorder's directory is this run's own; a resume names an
// earlier run, so the two are set independently. An empty root leaves the
// endpoint answering 503 rather than guessing a tree it was never given.
func (s *Server) SetResumeRoot(root string) { s.resumeRoot = root }

// SetAttribution attaches the run-attribution recorder and the launch-scoped
// attribution a launcher declared. A zero-value base is the
// explicit "this gateway does not know which issue it serves" state: only a
// per-request attribution header can attribute a call then, and a call that
// carries neither records nothing. The logf seam keeps failures visible without
// making this package print.
func (s *Server) SetAttribution(recorder *AttributionRecorder, base Attribution, logf func(format string, args ...any)) {
	s.attribution = recorder
	s.attributionBase = base.Normalized()
	s.attributionLogf = logf
}

// SetAttributionHeaders declares which request header carries which attribution
// slot. It is separate from SetAttribution because the mapping is a launch-time
// decision about names, while the recorder and base are about this process. An
// empty mapping leaves request-scoped attribution off: the gateway will not
// guess a header name.
func (s *Server) SetAttributionHeaders(names AttributionHeaders) { s.attributionHeaders = names }

// attributionForRequest resolves the attribution of ONE call: a per-request
// header wins over what the launcher declared, because the request knows which
// run it belongs to and the process may serve many. Headers that name no issue
// cannot attribute anything, so they fall back to the launch-scoped value rather
// than silently discarding an attribution the launcher DID know.
func (s *Server) attributionForRequest(header http.Header) (Attribution, string) {
	if fromHeaders, present := AttributionFromHeaders(header, s.attributionHeaders); present {
		if fromHeaders.Known() {
			return fromHeaders, AttributionSourceRequest
		}
		// Present but issue-less: the caller knows some context and not the
		// issue. That is the "does not know its issue" case; the launch-scoped
		// value (possibly zero) is all this call can honestly carry.
		if s.attributionLogf != nil {
			s.attributionLogf("attribution headers present without %s; this call records no request-scoped attribution",
				s.attributionHeaders.Issue)
		}
	}
	if s.attributionBase.Known() {
		return s.attributionBase, AttributionSourceLauncher
	}
	return Attribution{}, ""
}

// recordAttribution writes the run reference and the request id the gateway is
// about to issue. It runs BEFORE dispatch, so a call that never returns still
// left both behind — which is the whole requirement.
// The run reference is the JOIN RECORD; the request id is what joins to it. A
// REJECTED run-reference write therefore stamps NOTHING: writing
// the request id anyway left a call record with no run behind it — an id in a
// file whose only purpose is to be joined, pointing at a row that does not
// exist. An attribution half-recorded that way is worse than none, because it
// reads as attributable. The call itself is still served: attribution is a
// diagnostic and a write failure must never fail a model call.
func (s *Server) recordAttribution(attribution Attribution, source, requestID, role string) {
	if s.attribution == nil || !attribution.Known() {
		return
	}
	// A dedupe hit (written == false with no error) is a run reference that is
	// ALREADY persisted, so it is a success and still stamps its request id.
	// Only an error means no run reference landed.
	if _, _, err := s.attribution.RecordAttribution(attribution, role, source, requestID); err != nil {
		if s.attributionLogf != nil {
			s.attributionLogf("attribution record for issue %d NOT written: %s; request id %s is NOT stamped, because it would join to no run",
				attribution.IssueNumber, err, requestID)
		}
		return
	}
	if err := s.attribution.RecordRequestID(attribution, requestID, role); err != nil && s.attributionLogf != nil {
		s.attributionLogf("request id %s for issue %d NOT recorded: %s", requestID, attribution.IssueNumber, err)
	}
}

// NewServer builds a gateway over a validated configuration.
func NewServer(cfg *Config, router *Router, token string) (*Server, error) {
	if cfg == nil || router == nil {
		return nil, refuse("gateway requires a configuration and a router")
	}
	if len(token) < 16 {
		return nil, refuse("gateway bearer token must be at least 16 characters")
	}
	return &Server{cfg: cfg, router: router, token: token}, nil
}

// Handler returns the HTTP handler for the gateway.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", s.authorize(s.handleChatCompletions))
	mux.HandleFunc("/v1/models", s.authorize(s.handleModels))
	mux.HandleFunc("/v1/resume", s.authorize(s.handleResume))
	mux.HandleFunc("/healthz", s.authorize(s.handleHealth))
	mux.HandleFunc("/v1/progress/", s.authorize(s.handleProgress))
	return mux
}

func (s *Server) authorize(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		presented := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if subtle.ConstantTimeCompare([]byte(presented), []byte(s.token)) != 1 {
			writeJSONError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing bearer token")
			return
		}
		if r.URL.Path == "/v1/chat/completions" {
			correlation, err := ReviewCorrelationFromHeader(r.Header)
			if err != nil {
				writeJSONError(w, http.StatusBadRequest, "invalid_correlation", "review correlation is invalid")
				return
			}
			ctx, err := WithReviewCorrelation(r.Context(), correlation)
			if err != nil {
				writeJSONError(w, http.StatusBadRequest, "invalid_correlation", "review correlation is invalid")
				return
			}
			r = r.WithContext(ctx)
		}
		next(w, r)
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "health check is GET only")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

type modelEntry struct {
	ID        string         `json:"id"`
	Object    string         `json:"object"`
	OwnedBy   string         `json:"owned_by"`
	Reasoning *reasoningInfo `json:"reasoning,omitempty"`
	Variants  []variantInfo  `json:"variants,omitempty"`
}

type reasoningInfo struct {
	SupportedEfforts []string `json:"supported_efforts"`
}

type variantInfo struct {
	ID string `json:"id"`
}

// handleModels advertises every configured `<role>/<profile>` entry. The shape
// is the OpenCode/coordinator catalog contract: a `data` array whose entries
// carry `id`, and effort metadata as `reasoning.supported_efforts` plus
// `variants[].id`, so BOTH an effort-less selection and an explicit
// `--opencode-variant <effort>` resolve against this gateway.
func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "model inventory is GET only")
		return
	}
	// One entry per `<role>/<profile>`, regardless of how many providers the
	// role's choices reference. A role's two choices normally name the SAME
	// profile (vercel then openrouter), so a per-choice projection would
	// advertise duplicates and the coordinator's catalog lookup would refuse an
	// ambiguous model. Distinct efforts for one id are unioned, so both an
	// effort-less and any advertised explicit selector stay valid.
	type advertised struct {
		efforts map[string]bool
	}
	models := map[string]*advertised{}
	roles := s.cfg.Roles()
	for _, role := range roles {
		profiles, err := s.cfg.Eligible(role)
		if err != nil {
			continue
		}
		for _, profile := range profiles {
			id := role + "/" + profile.Profile
			entry, present := models[id]
			if !present {
				entry = &advertised{efforts: map[string]bool{}}
				models[id] = entry
			}
			if effort := profile.Effort(); effort != "" {
				entry.efforts[effort] = true
			}
		}
	}
	ids := make([]string, 0, len(models))
	for id := range models {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	entries := make([]modelEntry, 0, len(ids))
	for _, id := range ids {
		entry := modelEntry{ID: id, Object: "model", OwnedBy: "modelrouter"}
		efforts := make([]string, 0, len(models[id].efforts))
		for effort := range models[id].efforts {
			efforts = append(efforts, effort)
		}
		sort.Strings(efforts)
		if len(efforts) > 0 {
			entry.Reasoning = &reasoningInfo{SupportedEfforts: efforts}
			entry.Variants = make([]variantInfo, 0, len(efforts))
			for _, effort := range efforts {
				entry.Variants = append(entry.Variants, variantInfo{ID: effort})
			}
		}
		entries = append(entries, entry)
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": entries})
}

// resolveRequestedModel maps the inbound `model` onto a role. Both the bare
// `<role>/<profile>` form and the provider-prefixed
// `modelrouter/<role>/<profile>` form are accepted, because OpenCode sends the
// provider-qualified selector; nothing else is.
func (s *Server) resolveRequestedModel(model string) (role string, err error) {
	trimmed := strings.TrimPrefix(model, "modelrouter/")
	parts := strings.Split(trimmed, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", refuse("model %q must be <role>/<profile>; this gateway serves only configured roles", model)
	}
	role = parts[0]
	agent, ok := s.cfg.Agents[role]
	if !ok {
		return "", refuse("model %q names an unknown role; this gateway serves only configured roles", model)
	}
	found := false
	for _, choice := range agent.Choices {
		if choice.Model == parts[1] {
			found = true
			break
		}
	}
	if !found {
		return "", refuse("model %q names a profile the role does not reference; this gateway serves only configured <role>/<profile> pairs", model)
	}
	return role, nil
}

func (s *Server) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "chat completions is POST only")
		return
	}
	rawBody := readRequestBody(r)
	body, err := DecodeChatRequest(rawBody)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	rawModel, present := body["model"]
	if !present {
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", `request field "model" is required and must be <role>/<profile>`)
		return
	}
	var model string
	if err := json.Unmarshal(rawModel, &model); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", `request field "model" must be a string`)
		return
	}
	role, err := s.resolveRequestedModel(model)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	if s.allowedRole != "" && role != s.allowedRole {
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", "role has no instruction snapshot for this run")
		return
	}
	var finishProgress func()
	r, finishProgress, err = s.bindProgress(r, role)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_progress_scope", err.Error())
		return
	}
	defer finishProgress()
	// The model is the gateway's to stamp; a caller value never reaches the
	// provider as an override.
	delete(body, "model")
	stream := false
	if rawStream, present := body["stream"]; present {
		_ = json.Unmarshal(rawStream, &stream)
	}
	// resolve and RECORD this call's attribution before dispatch.
	requestID := RequestIDFromContext(r.Context())
	if requestID == "" {
		requestID = NewRequestID()
	}
	attribution, attributionSource := s.attributionForRequest(r.Header)
	// A request-scoped attribution that omitted the run header gets THIS
	// call's request id as its run identity, so two distinct runs of a standing
	// gateway never collapse into one attribution line (review finding).
	attribution = attribution.WithRequestRunIdentity(attributionSource, requestID)
	s.recordAttribution(attribution, attributionSource, requestID, role)
	// The join key travels back to the caller too, so a run that loses its
	// client can still cite the id of the call it lost.
	w.Header().Set("X-Modelrouter-Request-Id", requestID)
	// A caller may pin the route it wants, so a replay lands where the body was
	// recorded for rather than wherever routing happens to send it.
	if pin := routePinFromHeaders(r.Header); !pin.Empty() {
		r = r.WithContext(WithRoutePin(r.Context(), pin))
	}
	if stream {
		s.streamCompletion(w, r, role, body, rawBody, requestID, attribution)
		return
	}
	// One join key per call, shared by the routing line, the call record and
	// the payload file names, so a failure can be followed across all three.
	callContext := WithRequestID(r.Context(), requestID)
	callStarted := time.Now()
	deliveryStarted := false
	_, err = s.router.execute(callContext, role, body, func(execution *Execution) error {
		deliveryStarted = true
		return s.deliverNonStreaming(w, r, execution, role, rawBody, requestID, attribution)
	})
	if deliveryStarted {
		// Bytes may already be committed. A late publication failure stays an
		// explicit capture error and poisons new admission; never write another
		// response or imply that already-delivered bytes can be retracted.
		if errors.Is(err, ErrLifecyclePublication) {
			s.appendErrorRecord(r.Context(), attribution, err, requestID, 0, time.Since(callStarted), nil)
		}
		return
	}
	if err != nil {
		status := writeRoutingErrorTo(w, err)
		// The failing attempt's MEASURED statistics travel on the error, so the
		// record reports measurements instead of defaults, and the
		// call's own attribution is stamped on the same row — the
		// row that answers "which issue did this break" is the row that carries
		// what actually happened.
		s.appendErrorRecord(r.Context(), attribution, err, requestID, status, time.Since(callStarted), StatsFromError(err))
		return
	}
	return
}

func (s *Server) deliverNonStreaming(w http.ResponseWriter, r *http.Request, execution *Execution, role string, rawBody []byte, requestID string, attribution Attribution) error {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-ModelRouter-Provider", execution.Meta.Provider)
	w.Header().Set("X-ModelRouter-Profile", execution.Meta.Profile)
	w.Header().Set("X-ModelRouter-Attempts", fmt.Sprintf("%d", execution.Meta.Attempts))
	// Declare the length BEFORE writing. Flushing without it makes Go fall back to
	// chunked transfer-encoding on every non-streaming success, which is a framing
	// change the caller never asked for (review finding). With the length set, the
	// flush below costs nothing in framing terms.
	// Set the length only when the status PERMITS a body and the caller has not
	// already declared one. RFC 9110 forbids Content-Length on 1xx/204/304, and
	// overwriting a value someone else set would hide a disagreement rather than
	// surface it (review findings).
	// ALWAYS declare the true length for a status that permits a body - including
	// zero. Skipping it for an empty body made a 200 flush as chunked, which is the
	// regression two rounds were spent removing (review finding). A pre-set value is
	// OVERWRITTEN rather than trusted: execution.Body is what actually gets written,
	// so a disagreeing header would describe bytes that are not sent (review finding).
	if statusPermitsContentLength(execution.Status) {
		w.Header().Set("Content-Length", strconv.Itoa(len(execution.Body)))
	}
	w.WriteHeader(execution.Status)
	written, writeErr := w.Write(execution.Body)
	if writeErr == nil && written != len(execution.Body) {
		writeErr = io.ErrShortWrite
	}
	// Flush BEFORE recording: Go flushes a buffered response when the handler
	// returns, so record I/O here would otherwise sit between the body write and
	// the client receiving it. ResponseController unwraps
	// a wrapped ResponseWriter, which a bare type assertion silently misses.
	// The flush error is part of the delivery: a failed flush means the client did
	// not receive what this record is about to claim (review finding).
	flushErr := http.NewResponseController(w).Flush()
	if errors.Is(flushErr, http.ErrNotSupported) {
		// No Flusher behind this writer: nothing was flushed, and nothing failed.
		// Treating it as a delivery failure would mark healthy responses failed
		// (review finding).
		flushErr = nil
	}

	// A non-streaming SUCCESS previously wrote no call record and captured no
	// payload, so a 200 was indistinguishable from "no call happened" in
	// calls.jsonl. The response body is already in hand.
	if s.trace != nil {
		requestRef := s.trace.Record(requestID, "req.json", rawBody)
		responseRef := s.trace.Record(requestID, "resp.json", execution.Body)
		recordedHeaders, dropped := RecordHeaders(r.Header)
		s.trace.AppendCallRecord(CallRecord{
			Correlation: ReviewCorrelationFromContext(r.Context()),
			RequestID:   requestID, Agent: role,
			Provider: execution.Meta.Provider, Profile: execution.Meta.Profile,
			Attempt: execution.Meta.Attempts, Outcome: nonStreamingOutcome(writeErr, flushErr),
			RequestBytes: len(rawBody), RequestSHA: digestFull(rawBody),
			Headers: recordedHeaders, HeadersDrop: dropped,
			RequestRef: &requestRef, ResponseRef: &responseRef,
			// the row carries its own attribution, so a reader
			// needs no second lookup to know whose call this was.
			IssueNumber: attribution.IssueNumber, RunID: attribution.RunID,
			// BytesWritten is what the ResponseWriter ACCEPTED, not the body
			// length: a short write must not be recorded as a full delivery.
			// TimeToFirst is deliberately empty - for a non-streaming call it would
			// only restate the total duration, which the operator reads as
			// time-to-first-token (review finding).
			Status: execution.Status, BytesWritten: written,
		})
	}
	return errors.Join(writeErr, flushErr)
}

// nonStreamingOutcome reports what the response write actually did. A failed or
// short write must not be recorded as "success": the record exists to say what
// happened, and a log line that claimed something that
// did not happen.
func nonStreamingOutcome(writeErr, flushErr error) string {
	if writeErr != nil {
		return "response-write-failed"
	}
	if flushErr != nil {
		return "response-flush-failed"
	}
	return "success"
}

// and therefore whether Content-Length is legal (RFC 9110: not on 1xx/204/304).
// statusPermitsContentLength reports whether a response with this status may carry
// a Content-Length derived from OUR body.
//
// RFC 9110 allows a 304 to carry the length of the representation it refers to, but
// this handler would fill it from len(execution.Body) - a body a 304 does not send.
// Declaring a length we do not deliver is worse than omitting it, so 304 is
// excluded here. 1xx and 204 are excluded for the same reason: no body is sent.
func statusPermitsContentLength(status int) bool {
	if status >= 100 && status < 200 {
		return false
	}
	return status != 204 && status != 304
}

func (s *Server) streamCompletion(w http.ResponseWriter, r *http.Request, role string, body map[string]json.RawMessage, rawBody []byte, requestID string, attribution Attribution) {
	flusher, _ := w.(http.Flusher)
	flush := func() {
		if flusher != nil {
			flusher.Flush()
		}
	}
	var status int
	headers := http.Header{}
	setHeaders := func(upstream http.Header) {
		headers.Set("Content-Type", "text/event-stream")
		headers.Set("Cache-Control", "no-cache")
		headers.Set("Connection", "keep-alive")
		// The join key of the call this stream belongs to. It is
		// emitted with the deferred headers, not before dispatch, so a
		// pre-content failure can still fall back cleanly.
		headers.Set("X-Modelrouter-Request-Id", requestID)
		// Retry suppression is NOT declared here. Accepting a provider is not the
		// no-replay boundary; content commitment is, and this callback runs
		// before either can happen. It is claimed in
		// commitStatus, at the only instant a response header can be written.
		if provider := upstream.Get("X-Request-Id"); provider != "" {
			headers.Set("X-Upstream-Request-Id", provider)
		}
		status = http.StatusOK
	}
	// Header emission is deferred until an upstream attempt has actually
	// produced a 2xx, so a pre-content failure can still fall back cleanly.
	capture := &bytes.Buffer{}
	writer := &deferredStreamWriter{w: w, headers: headers, flush: flush, capture: capture}
	// One join key per call, shared by the routing line, the call record and
	// the payload file names.
	callContext := WithRequestID(r.Context(), requestID)
	callStarted := time.Now()
	result, err := s.router.ExecuteStream(callContext, role, body, setHeaders, writer, flush)
	if err != nil {
		aborted := errors.Is(err, http.ErrAbortHandler)
		deliveryFailed := errors.Is(err, errStreamDelivery)
		if writer.started {
			// The caller already holds delivered frames; a status line can no
			// longer be corrected. It is still a failure and must be recorded —
			// silently returning here left partial streams with NO record at
			// all, which is precisely the case that is hardest to reconstruct.
			//
			// Two distinct post-commit outcomes are recorded: a stream that broke
			// AFTER content was committed is `partial_stream` (the no-replay
			// case), while one that was exhausted with only heartbeats committed
			// is `stream_error_frame` — the caller received HTTP 200 and a
			// terminal error frame, which must not be read as a partial answer
			// or as a success.
			outcome := FailurePartial
			if postCommit := postCommitNoContentFailure(err); postCommit && !aborted && !deliveryFailed {
				outcome = OutcomeStreamErrorFrame
			}
			if status == 0 {
				// The status line was committed by the first heartbeat (or the
				// first content byte), which always commits 200.
				status = http.StatusOK
			}
			// RETRY SUPPRESSION MUST SURVIVE THE HEADER CHANNEL CLOSING. A stream that committed CONTENT and then broke is the
			// no-replay case: a caller replay repeats an answer the caller has
			// already partially received. The header carries that declaration only
			// when CONTENT committed the response, and a HEARTBEAT commits the
			// response before any content exists — after which a header can never
			// be added. Rather than leave such a truncation to the consumer's
			// ordinary retry classification, the same deterministic (4xx)
			// classification the pre-content terminal frame uses is written
			// IN-BAND, with no `[DONE]` so a truncated answer is never presented
			// as a complete one.
			// The condition is exactly "the record's outcome is partial_stream
			// AND the headers did not already say it", so suppression reaches the
			// caller through one channel or the other and never through neither.
			// A caller that has already gone away is never written to.
			// Written for EVERY content-committed partial stream, suppressed-by-header or
			// not: this frame is the only carrier that reaches the consumer's message, so it
			// is what a retry gate can classify. The no-`[DONE]` rule in the
			// reader still holds, so a truncated answer is never presented as complete.
			if !aborted && !deliveryFailed && contentCommittedFailure(err) && r.Context().Err() == nil {
				// ExecuteStream has joined its heartbeat worker. Keep this final
				// write/flush inside the same abort boundary, then record the
				// original provider failure before propagating a delivery abort.
				terminal := newStreamEgress(writer, flush)
				if terminalErr := writePartialStreamTerminalFrame(terminal, "", s.resumeReference(requestID)); terminalErr != nil {
					err = errors.Join(err, terminalErr)
					aborted = errors.Is(terminalErr, http.ErrAbortHandler)
				}
			}
			if s.trace != nil {
				requestRef := s.trace.Record(requestID, "req.json", rawBody)
				responseRef := s.trace.Record(requestID, "resp.sse", capture.Bytes())
				recordedHeaders, dropped := RecordHeaders(r.Header)
				commit := failureCommit(err)
				s.trace.AppendCallRecord(CallRecord{
					Correlation: ReviewCorrelationFromContext(r.Context()),
					RequestID:   requestID, Agent: role, Outcome: outcome,
					RequestBytes: len(rawBody), RequestSHA: digestFull(rawBody),
					Headers: recordedHeaders, HeadersDrop: dropped,
					RequestRef: &requestRef, ResponseRef: &responseRef,
					IssueNumber: attribution.IssueNumber, RunID: attribution.RunID,
					Status: status, BytesWritten: writer.bytesWritten,
					HeadersCommitted:    commit.HeadersCommitted,
					ContentCommitted:    commit.ContentCommitted,
					TransportHeartbeats: commit.Heartbeats,
					BufferingDuration:   bufferDurationText(commit),
				})
				// Measured statistics and this call's attribution
				// travel on the same partial-stream row.
				s.appendErrorRecord(r.Context(), attribution, err, requestID, status, time.Since(callStarted), StatsFromError(err))
			}
			if aborted {
				panic(http.ErrAbortHandler)
			}
			return
		}
		if aborted {
			s.appendErrorRecord(r.Context(), attribution, err, requestID, status, time.Since(callStarted), StatsFromError(err))
			panic(http.ErrAbortHandler)
		}
		status := writeRoutingErrorTo(w, err)
		s.appendErrorRecord(r.Context(), attribution, err, requestID, status, time.Since(callStarted), StatsFromError(err))
		return
	}
	writer.commitStatus(status)
	if s.trace != nil && result != nil {
		requestRef := s.trace.Record(requestID, "req.json", rawBody)
		responseRef := s.trace.Record(requestID, "resp.sse", capture.Bytes())
		recordedHeaders, dropped := RecordHeaders(r.Header)
		s.trace.AppendCallRecord(CallRecord{
			Correlation: ReviewCorrelationFromContext(r.Context()),
			RequestID:   requestID, Agent: role,
			Provider: result.Meta.Provider, Profile: result.Meta.Profile,
			Attempt: result.Meta.Attempts, Outcome: "success",
			RequestBytes: len(rawBody), RequestSHA: digestFull(rawBody),
			Headers: recordedHeaders, HeadersDrop: dropped,
			RequestRef: &requestRef, ResponseRef: &responseRef,
			IssueNumber: attribution.IssueNumber, RunID: attribution.RunID,
			Status: status, FinishReason: result.Stats.FinishReason,
			Terminal: result.Stats.Terminal, ContentDelta: result.Stats.ContentDeltas,
			BytesWritten: result.Written, TimeToFirst: result.Meta.Duration.String(),
			// The two commitments are recorded separately, never collapsed: a
			// stream held open by heartbeats reports headers_committed at the
			// first comment and content_committed only at the first answer delta
			HeadersCommitted: result.Commit.HeadersCommitted, ContentCommitted: result.Commit.ContentCommitted,
			TransportHeartbeats: result.Commit.Heartbeats, BufferingDuration: bufferDurationText(result.Commit),
		})
	}
	_ = result
}

// appendErrorRecord writes one caller-visible failure with this call's
// attribution stamped on it, so the ingested error row names its
// issue without a second lookup and without a heuristic.
func (s *Server) appendErrorRecord(ctx context.Context, attribution Attribution, err error, requestID string, status int, elapsed time.Duration, stats *StreamStats) {
	record := BuildErrorRecord(err, requestID, status, elapsed, stats)
	record.Correlation = ReviewCorrelationFromContext(ctx)
	record.IssueNumber = attribution.IssueNumber
	record.RunID = attribution.RunID
	s.trace.AppendErrorRecord(record)
}

// deferredStreamWriter delays the response status/headers until the first byte
// is written, which is what makes pre-content fallback invisible to the caller.
type deferredStreamWriter struct {
	w       http.ResponseWriter
	headers http.Header
	flush   func()
	started bool
	// contentCommitted reports that the caller's ANSWER has begun, which is the
	// no-replay boundary and therefore the only state in which retry suppression
	// is true. The call's egress sets it through
	// contentCommitObserver, BEFORE the first content byte is written, so
	// commitStatus can still decide the header correctly.
	contentCommitted bool
	// declaredNonRetryable records that X-Should-Retry: false actually went out
	// with the response headers. That is only possible when CONTENT committed the
	// headers; a stream whose headers a HEARTBEAT committed first has no header
	// channel left, so its suppression must be delivered IN-BAND instead.
	declaredNonRetryable bool
	// capture records the prefix accepted by ResponseWriter.Write, bounded by
	// PayloadLimit. Accepted writes do not prove remote receipt after a flush
	// failure; the call outcome retains that failure separately.
	capture      *bytes.Buffer
	bytesWritten int
}

// retrySuppressed reports whether the response headers already told the caller
// that a replay recovers nothing. When it is false, the suppression still owes
// the caller a channel.
func (d *deferredStreamWriter) retrySuppressed() bool {
	return d.declaredNonRetryable
}

// observeContentCommitted records the content-commitment boundary the call's
// egress reports (contentCommitObserver). It runs before the content byte that
// commits it is written, so the response can still carry — or withhold — the
// retry-suppression header.
func (d *deferredStreamWriter) observeContentCommitted() {
	d.contentCommitted = true
}

func (d *deferredStreamWriter) commitStatus(status int) {
	if d.started {
		return
	}
	d.started = true
	for key, values := range d.headers {
		for _, value := range values {
			d.w.Header().Set(key, value)
		}
	}
	// Retry suppression is scoped to the NO-REPLAY boundary, never to "a provider
	// was accepted". The statement "a replay cannot recover
	// anything" becomes true only once provider CONTENT has reached the caller:
	// before that, a caller replay can still produce the whole answer, and
	// OpenCode v2.0.26's retry policy consults exactly this header
	// (`isRetryable`: `error.reason.http?.headers["x-should-retry"]`) before any
	// reason-based classification. Declaring it on a stream that was committed by
	// heartbeats and then truncated before content therefore forbade the one
	// retry that could still have recovered the turn. After content, the gateway
	// has already performed its own cross-provider fallback, so a replay can only
	// repeat the whole request — measured at ten replays and ~85 s
	// before the turn ended. The header is inert on success: it is only read when
	// the caller holds an error.
	// A header can only be written once, so a stream whose headers a HEARTBEAT
	// committed first cannot claim suppression here. That case is NOT left
	// retryable, though: once such a stream commits content and then breaks, the
	// suppression travels in-band as the 4xx terminal frame instead, so a
	// partially delivered answer is never replayed. A pre-content failure stays
	// terminal through that same in-band classification.
	if d.contentCommitted {
		d.w.Header().Set("X-Should-Retry", "false")
		d.declaredNonRetryable = true
	}
	if status == 0 {
		status = http.StatusOK
	}
	d.w.WriteHeader(status)
	d.flush()
}

func (d *deferredStreamWriter) Write(data []byte) (int, error) {
	d.commitStatus(http.StatusOK)
	n, err := d.w.Write(data)
	d.bytesWritten += n
	if n > 0 && d.capture != nil && d.capture.Len() < PayloadLimit {
		remaining := PayloadLimit - d.capture.Len()
		if n > remaining {
			d.capture.Write(data[:remaining])
		} else {
			d.capture.Write(data[:n])
		}
	}
	return n, err
}

// setAttemptHeaders exposes the attempt count and last failure classification
// on a routing error response so a run that retried is attributable without
// re-deriving a timeline from raw-response.json.
func setAttemptHeaders(w http.ResponseWriter, attempts []AttemptError) {
	w.Header().Set("X-ModelRouter-Attempts", fmt.Sprintf("%d", len(attempts)))
	if len(attempts) > 0 {
		w.Header().Set("X-ModelRouter-Last-Failure", attempts[len(attempts)-1].Category)
	}
}

func writeRoutingError(w http.ResponseWriter, err error) {
	writeRoutingErrorTo(w, err)
}

func writeRoutingErrorTo(w http.ResponseWriter, err error) int {
	// A pinned call that cannot be honoured is a REFUSAL, not a routing failure: the
	// caller asked for one route and must be told it is unavailable, never quietly
	// given another. 409 with the specific code, and explicitly not retryable.
	var pinned *PinError
	if errors.As(err, &pinned) {
		w.Header().Set("X-Should-Retry", "false")
		writeJSONError(w, http.StatusConflict, pinned.Code, pinned.Error())
		return http.StatusConflict
	}
	if errors.Is(err, ErrLifecyclePublication) {
		w.Header().Set("X-Should-Retry", "false")
		writeJSONError(w, http.StatusInternalServerError, lifecyclePublicationCode, ErrLifecyclePublication.Error())
		return http.StatusInternalServerError
	}
	var exhausted *ExhaustedError
	if errors.As(err, &exhausted) {
		setAttemptHeaders(w, exhausted.Attempted)
		if exhausted.PromptOverBudget {
			// 422, not 502: the provider was never contacted — the prompt itself
			// is what does not fit the declared window. Declaring
			// the refusal non-retryable has the same basis as empty_completion:
			// re-sending the identical prompt cannot change the fit.
			w.Header().Set("X-Should-Retry", "false")
			writeJSONError(w, http.StatusUnprocessableEntity, FailurePromptOverContextBudget, exhausted.Error())
			return http.StatusUnprocessableEntity
		}
		if exhausted.Deadline {
			writeJSONError(w, http.StatusGatewayTimeout, "total_call_deadline_exceeded", exhausted.Error())
			return http.StatusGatewayTimeout
		}
		if exhausted.EmptyCompletion {
			// 422, not 502, on purpose. The transport was healthy and the
			// providers answered; they answered with nothing. Re-sending the
			// identical turn cannot change that, and a retryable status is what
			// made the caller replay it eight times for ~495s of billed input.
			writeJSONError(w, http.StatusUnprocessableEntity, FailureEmptyCompletion, exhausted.Error())
			return http.StatusUnprocessableEntity
		}
		if noContentExplainsExhaustion(exhausted) {
			// 502 with its OWN code: the named reason used to exist only inside
			// the message text, so a caller that greps the code field saw
			// all_providers_failed for every cause, including the one this issue
			// exists to make nameable. The status stays
			// 502 because the transport was fine but no answer was produced,
			// which is not the caller's request to fix.
			writeJSONError(w, http.StatusBadGateway, FailureNoContentFromProvider, exhausted.Error())
			return http.StatusBadGateway
		}
		writeJSONError(w, http.StatusBadGateway, "all_providers_failed", exhausted.Error())
		return http.StatusBadGateway
	}
	if errors.Is(err, ErrTotalCallDeadlineExceeded) {
		writeJSONError(w, http.StatusGatewayTimeout, "total_call_deadline_exceeded", err.Error())
		return http.StatusGatewayTimeout
	}
	var partial *PartialStreamError
	if errors.As(err, &partial) {
		writeJSONError(w, http.StatusBadGateway, "partial_stream", partial.Error())
		return http.StatusBadGateway
	}
	var attempt *AttemptError
	if errors.As(err, &attempt) {
		status := http.StatusBadGateway
		if attempt.Category == FailureMalformed {
			status = http.StatusBadRequest
		}
		if attempt.Category == FailurePromptOverContextBudget {
			w.Header().Set("X-Should-Retry", "false")
			status = http.StatusUnprocessableEntity
		}
		writeJSONError(w, status, attempt.Category, attempt.Message)
		return status
	}
	var refusal *Refusal
	if errors.As(err, &refusal) {
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", refusal.Message)
		return http.StatusBadRequest
	}
	writeJSONError(w, http.StatusInternalServerError, "internal_error", "routing failed")
	return http.StatusInternalServerError
}

// noContentExplainsExhaustion reports whether every attempt that RAN ended with
// the named contentless-stream failure and nothing was skipped, so the wire code
// can name that cause instead of the generic all_providers_failed. A MIXED exhaustion keeps the generic code: one provider that never
// produced content does not explain a call that also failed to connect, and a
// skipped profile was never asked.
func noContentExplainsExhaustion(exhausted *ExhaustedError) bool {
	if exhausted == nil || len(exhausted.Attempted) == 0 || len(exhausted.Skipped) > 0 {
		return false
	}
	for _, attempt := range exhausted.Attempted {
		if attempt.Category != FailureNoContentFromProvider {
			return false
		}
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, "internal encoding error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func writeJSONError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{"message": message, "type": "invalid_request_error", "code": code},
	})
}
