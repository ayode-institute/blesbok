// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package records

import (
	"bytes"
	"reflect"
)

// Fact is the bounded projection of one entity's latest record: exactly what the
// next update and every cross-entity rule needs, and nothing else. The derived
// index stores facts, not records, because a run's lifetime is unbounded while
// the memory an index may hold is not.
type Fact struct {
	Kind        string      `json:"kind"`
	RecordID    string      `json:"recordId"`
	StreamID    string      `json:"streamId"`
	Sequence    int64       `json:"sequence"`
	Immutable   string      `json:"immutable"`
	State       string      `json:"state,omitempty"`
	Phase       string      `json:"phase,omitempty"`
	StartedAt   string      `json:"startedAt,omitempty"`
	UpdatedAt   string      `json:"updatedAt,omitempty"`
	Reason      string      `json:"reason,omitempty"`
	FinishedAt  string      `json:"finishedAt,omitempty"`
	AttemptIDs  []string    `json:"attemptIds,omitempty"`
	GatewayID   string      `json:"gatewayId,omitempty"`
	ModelCallID string      `json:"modelCallId,omitempty"`
	Ordinal     int64       `json:"ordinal,omitempty"`
	PreviousID  string      `json:"previousId,omitempty"`
	Correlation Correlation `json:"correlation"`
}

// NewFact derives an entity's fact from a validated record. A capture-event has
// no fact: nothing updates it, so it never needs one.
func NewFact(r Record) (Fact, error) {
	if r.Kind == string(KindCaptureEvent) {
		return Fact{}, invalid("fact.capture-event")
	}
	if err := r.validateContent(); err != nil {
		return Fact{}, err
	}
	immutable, err := immutableDigest(r)
	if err != nil {
		return Fact{}, err
	}
	f := Fact{Kind: r.Kind, RecordID: r.RecordID, StreamID: r.StreamID, Sequence: r.Sequence, Immutable: immutable}
	switch Kind(r.Kind) {
	case KindGateway:
		p := r.Gateway
		f.State = p.Lifecycle.State
		f.StartedAt, f.UpdatedAt = p.Lifecycle.StartedAt, p.Lifecycle.UpdatedAt
	case KindModelCall:
		p := r.ModelCall
		f.State = p.Lifecycle.State
		f.StartedAt, f.UpdatedAt = p.Lifecycle.StartedAt, p.Lifecycle.UpdatedAt
		f.AttemptIDs = append([]string(nil), p.ProviderAttemptIDs...)
		f.GatewayID = p.GatewayID
		f.Correlation = p.Correlation
	case KindProviderAttempt:
		p := r.ProviderAttempt
		f.State = p.Lifecycle.State
		f.StartedAt, f.UpdatedAt = p.Lifecycle.StartedAt, p.Lifecycle.UpdatedAt
		f.GatewayID, f.ModelCallID = p.GatewayID, p.ModelCallID
		f.Ordinal, f.Correlation = p.Ordinal, p.Correlation
	}
	return f, nil
}

// immutableDigest hashes the part of a record an update may never change. It is
// compared instead of the bytes to keep the fact small: an equal digest with a
// different mutable part is a legal update, and an unequal digest is a forged
// identity.
func immutableDigest(r Record) (string, error) {
	x := r
	x.EventID, x.Sequence, x.Timestamp, x.Digest = "", 0, "", ""
	if p := x.Gateway; p != nil {
		c := *p
		c.Lifecycle = Lifecycle{}
		x.Gateway = &c
	}
	if p := x.ModelCall; p != nil {
		c := *p
		c.Lifecycle, c.Transport, c.Usage, c.ProviderAttemptIDs = Lifecycle{}, Transport{}, Usage{}, nil
		x.ModelCall = &c
	}
	if p := x.ProviderAttempt; p != nil {
		c := *p
		// Cost is measured at finish, like the usage and transport fields; a
		// provider-reported charge must not change the attempt's identity.
		c.Lifecycle, c.Transport, c.Usage, c.CostUSD = Lifecycle{}, Transport{}, Usage{}, nil
		x.ProviderAttempt = &c
	}
	return DigestOf(x)
}

// The lifecycle edge table. Rows are the state an entity is in; columns are the
// states it may move to. A state may always repeat itself, which is how an
// in-flight update (a new attempt appended to a live call) is expressed.
//
//	from \ to     pending  active  completed  failed  cancelled
//	pending          y        y                  y        y
//		   active    -        y         y         y        y
//	  completed       -        -         -         -        -
//	     failed       -        -         -         -        -
//	  cancelled       -        -         -         -        -
//
// A terminal state admits nothing: a completed call cannot be reopened, which is
// what makes a replayed journal a proof rather than a claim. The shared module's
// review/segment states (paused, interrupted, incomplete, expired) have no
// counterpart here because this gateway has no such state.
var lifecycleEdges = map[string][]string{
	"pending": {"pending", "active", "failed", "cancelled"},
	"active":  {"active", "completed", "failed", "cancelled"},
}

// Transition validates next as an update of the entity prior describes.
func Transition(prior Fact, next Record) error {
	immutable, err := immutableDigest(next)
	if err != nil {
		return err
	}
	if !bytes.Equal([]byte(immutable), []byte(prior.Immutable)) {
		return conflict("immutable binding")
	}
	f, err := NewFact(next)
	if err != nil {
		return err
	}
	if terminalState(prior.State) {
		return conflict("terminal entity update")
	}
	at, err := utc(prior.UpdatedAt)
	if err != nil {
		return err
	}
	bt, err := utc(f.UpdatedAt)
	if err != nil {
		return err
	}
	if bt.Before(at) || prior.StartedAt != f.StartedAt {
		return conflict("lifecycle clock")
	}
	allowed := false
	for _, to := range lifecycleEdges[prior.State] {
		if to == f.State {
			allowed = true
			break
		}
	}
	if !allowed {
		return conflict("lifecycle edge")
	}
	// A call's attempt list identifies the attempts that happened. It may only
	// ever grow, and only by appending: rewriting it would hide an attempt.
	if prior.Kind == string(KindModelCall) {
		if len(f.AttemptIDs) < len(prior.AttemptIDs) {
			return conflict("attempt list regression")
		}
		for n, id := range prior.AttemptIDs {
			if f.AttemptIDs[n] != id {
				return conflict("attempt list regression")
			}
		}
	}
	return nil
}

// Lookup resolves an entity's latest fact.
type Lookup func(kind, id string) (Fact, bool, error)

// ValidateLinkage applies every cross-entity rule a new record must satisfy
// against the entities it names. It is a table, not a narrative: each case below
// is one rule, and a missing dependency is a refusal rather than a warning,
// because a typed record that names an entity this run never wrote is either a
// fabricated link or a lost write, and neither may be projected as history.
func ValidateLinkage(next Record, lookup Lookup) error {
	switch Kind(next.Kind) {
	case KindGateway:
		return nil
	case KindModelCall:
		p := next.ModelCall
		gateway, ok, err := lookup(string(KindGateway), p.GatewayID)
		if err != nil {
			return err
		}
		if !ok {
			return conflict("missing gateway")
		}
		if gateway.StreamID != next.StreamID {
			return conflict("gateway stream")
		}
		for n, id := range p.ProviderAttemptIDs {
			attempt, ok, err := lookup(string(KindProviderAttempt), id)
			if err != nil {
				return err
			}
			if !ok {
				return conflict("missing attempt")
			}
			if attempt.ModelCallID != next.RecordID || attempt.Ordinal != int64(n+1) {
				return conflict("attempt ordering")
			}
		}
		return nil
	case KindProviderAttempt:
		p := next.ProviderAttempt
		gateway, ok, err := lookup(string(KindGateway), p.GatewayID)
		if err != nil {
			return err
		}
		if !ok {
			return conflict("missing gateway")
		}
		if gateway.StreamID != next.StreamID {
			return conflict("gateway stream")
		}
		call, ok, err := lookup(string(KindModelCall), p.ModelCallID)
		if err != nil {
			return err
		}
		if !ok {
			return conflict("missing call")
		}
		if call.StreamID != next.StreamID || call.GatewayID != p.GatewayID || !reflect.DeepEqual(call.Correlation, p.Correlation) {
			return conflict("attempt correlation")
		}
		if p.Ordinal > 1 {
			previous, ok, err := lookup(string(KindProviderAttempt), p.PreviousAttemptID)
			if err != nil {
				return err
			}
			if !ok {
				return conflict("missing predecessor")
			}
			if previous.ModelCallID != p.ModelCallID || previous.Ordinal+1 != p.Ordinal {
				return conflict("attempt predecessor")
			}
		}
		return nil
	case KindCaptureEvent:
		return nil
	}
	return invalid("kind")
}

// Admit is the single gate every typed record passes: it must validate, it must
// be a legal update of its own prior state, and it must be consistent with the
// entities it names. Live writes and replay use the same gate, so a journal that
// replayed cleanly could only have been written through it.
func Admit(next Record, lookup Lookup) error {
	if err := next.Validate(); err != nil {
		return err
	}
	prior, ok, err := lookup(next.Kind, next.RecordID)
	if err != nil {
		return err
	}
	if ok {
		if err = Transition(prior, next); err != nil {
			return err
		}
	}
	return ValidateLinkage(next, lookup)
}
