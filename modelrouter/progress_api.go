// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"
)

// ProgressKeyHeader scopes observable progress to one authenticated caller's
// runtime. It is never forwarded to the provider and grants no new capability.
const ProgressKeyHeader = "X-Blesbok-Progress-Scope"

var progressKeyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{16,128}$`)

// ProgressSnapshot contains counters only, never prompt or generated text.
//
// The four class fields are ADDITIVE: Sequence is still advanced by the content
// fingerprint alone (so a repeated frame still reports the same sequence), while
// Frames and the per-class character counts are advanced by the frame IDENTITY
// gate. Two byte-identical payloads on two distinct frames are two units of work
// and count twice; the same frame delivered twice is one.
type ProgressSnapshot struct {
	Version  int    `json:"version"`
	Key      string `json:"key"`
	Sequence uint64 `json:"sequence"`
	Active   int    `json:"active"`

	ReasoningChars int64 `json:"reasoningChars"`
	ContentChars   int64 `json:"contentChars"`
	ToolArgChars   int64 `json:"toolArgChars"`
	Frames         int64 `json:"frames"`
}

type progressEntry struct {
	snapshot ProgressSnapshot
	role     string
	updated  time.Time
	seen     map[[32]byte]struct{}
	// identities is the frame-identity gate: the same bound as the content
	// fingerprint, and reset with the entry.
	identities *IdentitySet
}

type progressRegistry struct {
	mu       sync.Mutex
	sequence uint64
	entries  map[string]*progressEntry
}

type progressCallbackKey struct{}

func (p *progressRegistry) begin(key, role string) (func([]byte) (ProgressSnapshot, bool), func(), error) {
	if !progressKeyPattern.MatchString(key) {
		return nil, nil, errors.New("invalid progress key")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.entries == nil {
		p.entries = map[string]*progressEntry{}
	}
	for name, entry := range p.entries {
		if entry.snapshot.Active == 0 && time.Since(entry.updated) > time.Hour {
			delete(p.entries, name)
		}
	}
	entry := p.entries[key]
	if entry == nil {
		if len(p.entries) >= 64 {
			return nil, nil, errors.New("progress scope capacity reached")
		}
		entry = &progressEntry{snapshot: ProgressSnapshot{Version: 1, Key: key}, role: role,
			seen: map[[32]byte]struct{}{}, identities: NewIdentitySet(0)}
		p.entries[key] = entry
	}
	if entry.role != role {
		return nil, nil, errors.New("progress key belongs to another role")
	}
	entry.snapshot.Active++
	entry.updated = time.Now()
	observe := func(data []byte) (ProgressSnapshot, bool) {
		fingerprint := sha256.Sum256(data)
		p.mu.Lock()
		defer p.mu.Unlock()
		if _, exists := entry.seen[fingerprint]; exists || len(entry.seen) >= 100000 {
			return entry.snapshot, false
		}
		entry.seen[fingerprint] = struct{}{}
		p.sequence++
		entry.snapshot.Sequence = p.sequence
		entry.updated = time.Now()
		return entry.snapshot, true
	}
	var once sync.Once
	finish := func() {
		once.Do(func() {
			p.mu.Lock()
			defer p.mu.Unlock()
			entry.snapshot.Active--
			entry.updated = time.Now()
		})
	}
	return observe, finish, nil
}

// admit applies the IDENTITY gate to one completed frame. It never touches
// Sequence, which the content gate alone advances, so the two dedupe notions stay
// independent: a repeated frame on a new ordinal counts as work while reporting
// the same progress sequence.
func (p *progressRegistry) admit(key string, identity FrameIdentity, counts DeltaCounts) (ProgressSnapshot, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entries[key]
	if entry == nil {
		return ProgressSnapshot{}, false
	}
	if entry.identities == nil {
		entry.identities = NewIdentitySet(0)
	}
	if !entry.identities.Admit(identity) {
		return entry.snapshot, false
	}
	entry.snapshot.Frames++
	entry.snapshot.ReasoningChars += counts.Reasoning
	entry.snapshot.ContentChars += counts.Content
	entry.snapshot.ToolArgChars += counts.ToolArgs
	entry.updated = time.Now()
	return entry.snapshot, true
}

func (p *progressRegistry) snapshot(key string) ProgressSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	if entry := p.entries[key]; entry != nil {
		return entry.snapshot
	}
	return ProgressSnapshot{Version: 1, Key: key}
}

func (s *Server) handleProgress(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "progress is GET only")
		return
	}
	key := strings.TrimPrefix(r.URL.Path, "/v1/progress/")
	if !progressKeyPattern.MatchString(key) {
		writeJSONError(w, http.StatusBadRequest, "invalid_progress_key", "invalid progress key")
		return
	}
	writeJSON(w, http.StatusOK, s.progress.snapshot(key))
}

// progressFramesKey carries the frame observer of one request: the instance's
// scope (when this gateway is an agent-logging instance) and the caller's own
// scope (when the header names one) both receive every completed frame.
type progressFramesKey struct{}

func (s *Server) bindProgress(r *http.Request, role string) (*http.Request, func(), error) {
	key := r.Header.Get(ProgressKeyHeader)
	finish := func() {}
	var callbacks []func([]byte)
	var frames []func(FrameIdentity, DeltaCounts)
	if key != "" {
		observe, done, err := s.progress.begin(key, role)
		if err != nil {
			return nil, nil, err
		}
		finish = done
		callbacks = append(callbacks, func(data []byte) {
			if snapshot, changed := observe(data); changed && s.router.observe != nil {
				s.router.observe("progress", snapshot)
			}
		})
		frames = append(frames, func(identity FrameIdentity, counts DeltaCounts) {
			s.progress.admit(key, identity, counts)
		})
	}
	if s.agentProgress != nil {
		callbacks = append(callbacks, func(data []byte) { s.agentObserve(data) })
	}
	ctx := r.Context()
	if len(callbacks) > 0 {
		ctx = context.WithValue(ctx, progressCallbackKey{}, func(data []byte) {
			for _, callback := range callbacks {
				callback(data)
			}
		})
	}
	if len(frames) > 0 {
		ctx = context.WithValue(ctx, progressFramesKey{}, func(identity FrameIdentity, counts DeltaCounts) {
			for _, hook := range frames {
				hook(identity, counts)
			}
		})
	}
	return r.WithContext(ctx), finish, nil
}

// agentProgress is the instance's own scope: ONE per instance (D3), fed by every
// request this gateway serves, and read by the liveness rows.
type agentProgressScope struct {
	registry *progressRegistry
	key      string
}

func (a *agentProgressScope) admit(identity FrameIdentity, counts DeltaCounts) (ProgressSnapshot, bool) {
	return a.registry.admit(a.key, identity, counts)
}

// Snapshot is the instance's current counters.
func (a *agentProgressScope) Snapshot() ProgressSnapshot { return a.registry.snapshot(a.key) }

// SetAgentLogScope opens the instance's progress scope. Every request then feeds
// it, whether or not the caller named a scope of its own, so the liveness row
// and the content sequence read the SAME counters the provider actually produced.
func (s *Server) SetAgentLogScope(key, role string) error {
	observe, finish, err := s.progress.begin(key, role)
	if err != nil {
		return err
	}
	s.agentProgress = &agentProgressScope{registry: &s.progress, key: key}
	s.agentObserve = func(data []byte) { observe(data) }
	s.agentFinish = finish
	return nil
}

// AdmitFrame admits one completed frame to the instance's scope and reports
// whether it is NEW. The agent log asks this gate rather than keeping a second
// one, so a duplicate frame cannot count as work in one place and not the other.
func (s *Server) AdmitFrame(identity FrameIdentity, counts DeltaCounts) bool {
	if s.agentProgress == nil {
		return true
	}
	_, admitted := s.agentProgress.admit(identity, counts)
	return admitted
}

// AgentLogSnapshot is the instance's counters, zero when no scope is open.
func (s *Server) AgentLogSnapshot() ProgressSnapshot {
	if s.agentProgress == nil {
		return ProgressSnapshot{}
	}
	return s.agentProgress.Snapshot()
}

// CloseAgentLogScope releases the instance's scope.
func (s *Server) CloseAgentLogScope() {
	if s.agentFinish != nil {
		s.agentFinish()
		s.agentFinish = nil
	}
}
