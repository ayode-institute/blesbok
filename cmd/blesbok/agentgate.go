// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

// The deferred agent identity. A launch that does not yet know the agent pid
// starts the gateway CLOSED: every request except the declaration route is
// refused until the launcher supplies the agent's process identity, and the
// declaration is accepted only from the launcher's control credential and only
// for a process in the launcher's tree. This is what lets Klipspringer start the
// gateway before OpenCode exists without ever serving an inference request whose
// liveness observer does not know which process to watch.

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/ayode-institute/blesbok/modelrouter"
)

const (
	// agentDeclarationPath is the only route the closed gateway answers.
	agentDeclarationPath = "/v1/agent"
	// agentPausePath and agentResumePath are launcher-authenticated control
	// routes for deliberate, unlimited-length pauses of the agent's liveness.
	agentPausePath  = "/v1/agent/pause"
	agentResumePath = "/v1/agent/resume"
	// agentStatusPath is the launcher-authenticated read of the live liveness
	// state. It is separate from the gateway bearer token for the same reason:
	// the control credential belongs to the launcher, not the agent.
	agentStatusPath = "/v1/agent/status"
	// maxAgentDeclarationBytes bounds the declaration envelope.
	maxAgentDeclarationBytes = 4 << 10
)

// agentDeclaration is the launcher's statement of which process is the agent.
// start_ticks is a string for the same reason the ready file carries it as one:
// it is a /proc token, not a number the gateway should reformat.
type agentDeclaration struct {
	Version    int    `json:"version"`
	PID        int    `json:"pid"`
	StartTicks string `json:"start_ticks"`
	BootID     string `json:"boot_id"`
}

// gate wraps the gateway handler. In deferred mode the declaration route is
// served here and every other route is refused with 503 until DeclareAgent has
// accepted the identity. After that the gate is transparent: the identity is
// fixed and the liveness rule is the only remaining authority.
func (l *agentLog) gate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == agentDeclarationPath {
			l.declareHTTP(w, r)
			return
		}
		if !l.Declared() {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "agent identity not declared", http.StatusServiceUnavailable)
			return
		}
		switch r.URL.Path {
		case agentPausePath, agentResumePath, agentStatusPath:
			l.controlHTTP(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// controlHTTP accepts the launcher's pause/resume control and status read for
// the liveness observer. It uses the same control credential as the agent
// declaration, never the gateway bearer token OpenCode holds: the agent itself
// must not be able to declare itself paused or read the launcher control.
func (l *agentLog) controlHTTP(w http.ResponseWriter, r *http.Request) {
	if len(l.options.controlToken) == 0 {
		http.Error(w, "agent control unavailable", http.StatusServiceUnavailable)
		return
	}
	presented := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if subtle.ConstantTimeCompare([]byte(presented), []byte(l.options.controlToken)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if r.URL.Path == agentStatusPath {
		if r.Method != http.MethodGet {
			http.Error(w, "GET required", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(l.Status())
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	if r.Body != nil {
		body, err := io.ReadAll(io.LimitReader(r.Body, maxAgentDeclarationBytes+1))
		if err != nil || len(body) > maxAgentDeclarationBytes {
			http.Error(w, "invalid agent control request", http.StatusBadRequest)
			return
		}
	}
	switch r.URL.Path {
	case agentPausePath:
		l.Pause()
	case agentResumePath:
		l.Resume()
	default:
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	_ = l.Sample()
	w.WriteHeader(http.StatusNoContent)
}

// declareHTTP accepts one agent identity from the launcher. The control token is
// SEPARATE from the gateway bearer token: OpenCode holds the gateway token and
// must not be able to declare a different process, so the declaration credential
// reaches only the launcher.
func (l *agentLog) declareHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	presented := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if subtle.ConstantTimeCompare([]byte(presented), []byte(l.options.controlToken)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxAgentDeclarationBytes+1))
	if err != nil || len(body) > maxAgentDeclarationBytes {
		http.Error(w, "invalid agent declaration", http.StatusBadRequest)
		return
	}
	var declaration agentDeclaration
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&declaration); err != nil || declaration.Version != 1 || declaration.PID <= 0 {
		http.Error(w, "invalid agent declaration", http.StatusBadRequest)
		return
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		http.Error(w, "invalid agent declaration", http.StatusBadRequest)
		return
	}
	ticks, err := strconv.ParseUint(strings.TrimSpace(declaration.StartTicks), 10, 64)
	if err != nil || ticks == 0 {
		http.Error(w, "invalid agent declaration", http.StatusBadRequest)
		return
	}
	identity := modelrouter.ProducerIdentity{PID: declaration.PID, StartTicks: ticks, BootID: strings.TrimSpace(declaration.BootID)}
	if err := l.DeclareAgent(identity); err != nil {
		status := http.StatusBadRequest
		switch {
		case errors.Is(err, ErrAgentNotOwned):
			status = http.StatusForbidden
		case errors.Is(err, ErrAgentConflict):
			status = http.StatusConflict
		}
		http.Error(w, err.Error(), status)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
