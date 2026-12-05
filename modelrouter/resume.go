// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/ayode-institute/blesbok/runstore"
)

// A resume reference names a recorded request; it never carries a path.
//
// The gateway already writes every request body into its own payload segments,
// indexed by `req_id` with byte ranges and per-range checksums (see
// PayloadRecorder). GETting that body back is what a caller needs to continue a
// run whose stream was cut: replaying the recorded request on
// /v1/chat/completions reproduces the turn rather than rebuilding the context.
//
// The reference is deliberately NOT a filesystem path. An endpoint that reads a
// caller-supplied path and returns (or forwards) its contents is a
// file-disclosure primitive, and this process is reachable over HTTP by anything
// holding the bearer token. `run` is resolved strictly beneath the configured
// resume root, and `req_id` selects one recorded call inside it.
var (
	resumeRunPattern   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*(/[A-Za-z0-9][A-Za-z0-9._-]*)*$`)
	resumeReqIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
)

// journalScanLimit bounds one journal line. Instruction snapshots are the
// largest records the journal carries; a line beyond this bound is skipped
// rather than truncated, because a truncated payload descriptor would name the
// wrong bytes.
const journalScanLimit = 16 << 20

// handleResume returns the recorded request body for one call.
//
//	POST /v1/resume {"run": "<run directory, relative to the trace root>",
//	                 "req_id": "<recorded call id>"}
//
// A 200 response is the exact bytes that were sent to the provider, verified
// against the checksum recorded beside them. The caller replays it on
// /v1/chat/completions, which is the ordinary path; this endpoint adds no
// second inference path and no second failure mode.
func (s *Server) handleResume(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "resume is POST only")
		return
	}
	if s.resumeRoot == "" {
		writeJSONError(w, http.StatusServiceUnavailable, "no_resume_root",
			"this gateway was not given a resume root, so it cannot resolve recorded runs")
		return
	}

	var req struct {
		Run   string `json:"run"`
		ReqID string `json:"req_id"`
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request",
			`body must be {"run":"<run directory>","req_id":"<call id>"}`)
		return
	}
	if !resumeRunPattern.MatchString(req.Run) || !resumeReqIDPattern.MatchString(req.ReqID) {
		writeJSONError(w, http.StatusBadRequest, "invalid_reference",
			"run and req_id must be plain relative names")
		return
	}

	root, err := filepath.Abs(s.resumeRoot)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "trace_root_unreadable", "the trace root cannot be resolved")
		return
	}
	dir, err := resumeDir(root, req.Run)
	if err != nil {
		writeJSONError(w, http.StatusNotFound, "unknown_run", "no recorded run matches that reference")
		return
	}

	ref, err := findIncomingPayload(dir, req.ReqID)
	if err != nil {
		writeJSONError(w, http.StatusNotFound, "unknown_request", "no recorded request matches that reference")
		return
	}

	// Name the route the attempt actually took, beside the body. A replay that is
	// not pinned to all three is not a replay of this call: the provider selects
	// the front that accepts the body, the model comes from the roster at replay
	// time, and effort is merged into the parameters at send time.
	if route, ok := findRecordedRoute(dir, req.ReqID); ok {
		w.Header().Set("X-ModelRouter-Recorded-Provider", route.Provider)
		w.Header().Set("X-ModelRouter-Recorded-Model", route.Model)
		w.Header().Set("X-ModelRouter-Recorded-Effort", route.Effort)
	}

	body, err := runstore.ReadPayload(dir, ref)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "payload_unreadable", "the recorded request body cannot be read")
		return
	}
	if err := verifyPayloadDigest(ref, body); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "payload_mismatch",
			"the recorded request body does not match its recorded checksum")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	if _, err := w.Write(body); err != nil {
		return
	}
}

// resumeDir resolves run beneath root and refuses anything that escapes it.
// The pattern already forbids "." and ".." components; this is the second,
// independent check, because a lexical pattern is not a filesystem guarantee.
func resumeDir(root, run string) (string, error) {
	dir := filepath.Join(root, filepath.FromSlash(run))
	rel, err := filepath.Rel(root, dir)
	if err != nil {
		return "", err
	}
	if rel == "." || rel == ".." || len(rel) > 2 && rel[:3] == ".."+string(filepath.Separator) {
		return "", errors.New("run escapes the trace root")
	}
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return "", errors.New("run is not a directory")
	}
	return dir, nil
}

// findIncomingPayload returns the descriptor recorded for one inbound request.
// A req_id that appears twice with DIFFERENT descriptors is an error rather
// than a first-match win: two descriptors mean the record cannot be trusted to
// name one body.
func findIncomingPayload(dir, reqID string) (runstore.Payload, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "journal", "*.jsonl"))
	if err != nil || len(paths) == 0 {
		return runstore.Payload{}, errors.New("no journal")
	}
	var found runstore.Payload
	matches := 0
	for _, path := range paths {
		file, err := os.Open(path)
		if err != nil {
			continue
		}
		scanner := bufio.NewScanner(file)
		scanner.Buffer(make([]byte, 0, 64<<10), journalScanLimit)
		for scanner.Scan() {
			var line struct {
				Collection string `json:"collection"`
				Data       struct {
					Kind    string           `json:"kind"`
					ReqID   string           `json:"req_id"`
					Payload runstore.Payload `json:"payload"`
				} `json:"data"`
			}
			if json.Unmarshal(scanner.Bytes(), &line) != nil {
				continue
			}
			if line.Collection != "payloads" || line.Data.Kind != "incoming" || line.Data.ReqID != reqID {
				continue
			}
			matches++
			if matches > 1 && !samePayload(found, line.Data.Payload) {
				file.Close()
				return runstore.Payload{}, errors.New("ambiguous request id")
			}
			found = line.Data.Payload
		}
		file.Close()
	}
	if matches == 0 {
		return runstore.Payload{}, errors.New("not recorded")
	}
	return found, nil
}

func samePayload(a, b runstore.Payload) bool {
	if a.Bytes != b.Bytes || a.SHA256 != b.SHA256 || len(a.Ranges) != len(b.Ranges) {
		return false
	}
	for i := range a.Ranges {
		if a.Ranges[i] != b.Ranges[i] {
			return false
		}
	}
	return true
}

// verifyPayloadDigest recomputes the whole-body checksum when the descriptor
// carries one, so a truncated or partially overwritten segment cannot be served
// as a resumable request.
func verifyPayloadDigest(ref runstore.Payload, body []byte) error {
	if ref.SHA256 == "" {
		return nil
	}
	sum := sha256.Sum256(body)
	if hex.EncodeToString(sum[:]) != ref.SHA256 {
		return errors.New("digest mismatch")
	}
	return nil
}

// resumeReference names this call in the in-band terminal frame, when the gateway
// can resolve it: a resume root was configured AND this process recorded the run.
// It answers nil otherwise, which the frame omits — a consumer must read absence as
// "not resumable" rather than as a failure.
//
// The run is expressed relative to the resume root because that is the only form
// POST /v1/resume accepts: a reference is never a filesystem path.
func (s *Server) resumeReference(requestID string) *streamResumeReference {
	if s == nil || s.resumeRoot == "" || s.trace == nil || s.trace.Dir == "" || requestID == "" {
		return nil
	}
	relative, err := filepath.Rel(s.resumeRoot, s.trace.Dir)
	if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return nil
	}
	if !resumeRunPattern.MatchString(filepath.ToSlash(relative)) || !resumeReqIDPattern.MatchString(requestID) {
		return nil
	}
	return &streamResumeReference{Run: filepath.ToSlash(relative), ReqID: requestID}
}

// recordedRoute is the (provider, model, effort) triple an attempt was actually
// routed with. It is what a replay must be pinned to: the provider selects the
// front that accepts the body, the model is resolved from the roster at replay
// time, and the effort is merged into the parameters at send time — none of the
// three is pinned by the recorded body itself.
type recordedRoute struct {
	Provider string
	Model    string
	Effort   string
}

// findRecordedRoute reads the attempt record for reqID out of the run's journal.
// An absent record is not an error: the caller simply gets no pin to compare
// against, rather than a pin invented from today's configuration.
func findRecordedRoute(dir, reqID string) (recordedRoute, bool) {
	paths, err := filepath.Glob(filepath.Join(dir, "journal", "*.jsonl"))
	if err != nil || len(paths) == 0 {
		return recordedRoute{}, false
	}
	var recorded recordedRoute
	found := false
	for _, path := range paths {
		file, err := os.Open(path)
		if err != nil {
			continue
		}
		scanner := bufio.NewScanner(file)
		scanner.Buffer(make([]byte, 0, 64<<10), journalScanLimit)
		for scanner.Scan() {
			var line struct {
				Collection string `json:"collection"`
				Data       struct {
					ReqID    string `json:"req_id"`
					Provider string `json:"provider"`
					Model    string `json:"model"`
					Effort   string `json:"effort"`
				} `json:"data"`
			}
			if json.Unmarshal(scanner.Bytes(), &line) != nil || line.Collection != "modelrouter" {
				continue
			}
			if line.Data.ReqID != "" && line.Data.ReqID == reqID {
				// Attempts are recorded in order, and a request id can appear more than
				// once: a pre-content fallback records the provider that failed, then the
				// retry records the one that answered. Returning the first match pinned a
				// replay to the provider that never produced the output — refused, or run
				// on the wrong route, which is the failure the pin exists to prevent.
				recorded = recordedRoute{Provider: line.Data.Provider, Model: line.Data.Model, Effort: line.Data.Effort}
				found = true
			}
		}
		_ = file.Close()
	}
	return recorded, found
}
