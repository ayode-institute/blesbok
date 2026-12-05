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
type ProgressSnapshot struct {
	Version  int    `json:"version"`
	Key      string `json:"key"`
	Sequence uint64 `json:"sequence"`
	Active   int    `json:"active"`
}

type progressEntry struct {
	snapshot ProgressSnapshot
	role     string
	updated  time.Time
	seen     map[[32]byte]struct{}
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
		entry = &progressEntry{snapshot: ProgressSnapshot{Version: 1, Key: key}, role: role, seen: map[[32]byte]struct{}{}}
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

func (s *Server) bindProgress(r *http.Request, role string) (*http.Request, func(), error) {
	key := r.Header.Get(ProgressKeyHeader)
	if key == "" {
		return r, func() {}, nil
	}
	observe, finish, err := s.progress.begin(key, role)
	if err != nil {
		return nil, nil, err
	}
	callback := func(data []byte) {
		if snapshot, changed := observe(data); changed && s.router.observe != nil {
			s.router.observe("progress", snapshot)
		}
	}
	return r.WithContext(context.WithValue(r.Context(), progressCallbackKey{}, callback)), finish, nil
}
