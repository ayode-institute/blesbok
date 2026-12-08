// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package records

import (
	"math"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	idPattern    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)
	shaPattern   = regexp.MustCompile(`^[a-f0-9]{64}$`)
	mediaPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9!#$&^_.+-]{0,126}/[a-z0-9][a-z0-9!#$&^_.+-]{0,126}$`)
	timePattern  = regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,9})?Z$`)
	costPattern  = regexp.MustCompile(`^(0|[1-9][0-9]*)(\.[0-9]+)?$`)
	eventPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
)

func isID(s string) bool { return idPattern.MatchString(s) }

func reason(s string) bool {
	return strings.TrimSpace(s) != "" && utf8.ValidString(s) && utf8.RuneCountInString(s) <= maxReasonBytes
}

func utc(s string) (time.Time, error) {
	if !timePattern.MatchString(s) {
		return time.Time{}, invalid("timestamp")
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, invalid("timestamp")
	}
	return t, nil
}

func oneOf(s string, options ...string) bool {
	for _, x := range options {
		if s == x {
			return true
		}
	}
	return false
}

// lifecyclePhases is the complete phase vocabulary this gateway emits. It is
// deliberately not the shared module's list: a phase nobody writes is a claim
// the schema should not make.
var lifecyclePhases = []string{"preparing", "serving", "finished"}

// Kind names one payload's schema. The set is closed: a record carries exactly
// one payload and its Kind must name it.
type Kind string

const (
	KindGateway         Kind = "gateway"
	KindModelCall       Kind = "model-call"
	KindProviderAttempt Kind = "provider-attempt"
	KindCaptureEvent    Kind = "capture-event"
)

// Validate checks a Value.
func (v Value) Validate() error {
	if v.State == "known" {
		if v.Value == "" || !utf8.ValidString(v.Value) || len(v.Value) > maxStringBytes || v.Reason != "" {
			return invalid("value")
		}
		return nil
	}
	if !oneOf(v.State, "unknown", "not-applicable") || v.Value != "" || !reason(v.Reason) {
		return invalid("value")
	}
	return nil
}

// Validate checks a CountValue. A known count must carry a nonnegative value and
// no excuse; an unknown one must carry the excuse and no value.
func (c CountValue) Validate() error {
	if c.State == "known" {
		if c.Value == nil || *c.Value < 0 || c.Reason != "" {
			return invalid("count")
		}
		return nil
	}
	if !oneOf(c.State, "unknown", "not-applicable") || c.Value != nil || !reason(c.Reason) {
		return invalid("count")
	}
	return nil
}

// Validate checks a Correlation.
func (c Correlation) Validate() error {
	if c.Version < 1 {
		return invalid("correlation.version")
	}
	if c.Version != 1 {
		return ErrUnsupported
	}
	if c.Mode == "review" {
		if !isID(c.ReviewID) || !isID(c.SegmentID) || !isID(c.CallerRequestID) || c.Reason != "" {
			return invalid("correlation")
		}
		return nil
	}
	if c.Mode != "unattributed" || c.ReviewID != "" || c.SegmentID != "" || c.CallerRequestID != "" || !reason(c.Reason) {
		return invalid("correlation")
	}
	return nil
}

// Validate checks a Reference: an absolute, clean path with a bounded extent and
// a digest of exactly those bytes.
func (r Reference) Validate() error {
	if r.Version < 1 {
		return invalid("reference.version")
	}
	if !isID(r.Host) || !isID(r.ArtifactVersion) || !mediaPattern.MatchString(r.MediaType) || !shaPattern.MatchString(r.SHA256) {
		return invalid("reference.identity")
	}
	if len(r.Path) > maxStringBytes || strings.ContainsRune(r.Path, 0) || !filepath.IsAbs(r.Path) || filepath.Clean(r.Path) != r.Path {
		return invalid("reference.path")
	}
	if r.Offset < 0 || r.Length < 0 || r.Length > MaxReferenceBytes || r.Offset > math.MaxInt64-r.Length {
		return invalid("reference.range")
	}
	if r.Length == 0 && r.SHA256 != emptySHA256 {
		return invalid("reference.emptyRangeHash")
	}
	if r.Version != 1 {
		return ErrUnsupported
	}
	return nil
}

const emptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

func (t Transport) validate() error {
	if !oneOf(t.Outcome, "pending", "success", "refused", "cancelled", "timeout", "failed") {
		return invalid("transport")
	}
	if !oneOf(t.Outcome, "pending", "success") && !reason(t.Reason) {
		return invalid("transport.reason")
	}
	if len(t.Category) > 256 {
		return invalid("transport.category")
	}
	return nil
}

// lifecycleState is the rule table for a transport lifecycle. `review` and
// `segment` had their own tables in the shared module; this schema has one
// lifecycle and therefore one table.
func lifecycleState(l Lifecycle, stamp string) error {
	if !oneOf(l.State, "pending", "active", "completed", "failed", "cancelled") {
		return invalid("lifecycle")
	}
	if !oneOf(l.Phase, lifecyclePhases...) {
		return invalid("lifecycle.phase")
	}
	start, err := utc(l.StartedAt)
	if err != nil {
		return err
	}
	updated, err := utc(l.UpdatedAt)
	if err != nil {
		return err
	}
	if updated.Before(start) || stamp != l.UpdatedAt {
		return invalid("lifecycle.time")
	}
	if terminalState(l.State) {
		finished, err := utc(l.FinishedAt)
		if err != nil {
			return err
		}
		if finished.Before(start) || finished.After(updated) {
			return invalid("lifecycle.finishedAt")
		}
	} else if l.FinishedAt != "" {
		return invalid("lifecycle.finishedAt")
	}
	if !oneOf(l.State, "pending", "active", "completed") && !reason(l.Reason) {
		return invalid("lifecycle.reason")
	}
	return nil
}

// terminalState reports whether a lifecycle state admits no further update.
func terminalState(state string) bool { return !oneOf(state, "pending", "active") }

// validateContent checks everything except the envelope digest.
func (r Record) validateContent() error {
	if r.SchemaVersion < 1 {
		return invalid("schemaVersion")
	}
	if r.SchemaVersion != SchemaVersion {
		return ErrUnsupported
	}
	if !isID(r.RecordID) || !isID(r.EventID) || !isID(r.StreamID) || r.Sequence < 1 {
		return invalid("identity")
	}
	if _, err := utc(r.Timestamp); err != nil {
		return err
	}
	payloads := []struct {
		kind  Kind
		value any
	}{
		{KindGateway, r.Gateway},
		{KindModelCall, r.ModelCall},
		{KindProviderAttempt, r.ProviderAttempt},
		{KindCaptureEvent, r.CaptureEvent},
	}
	count := 0
	var payload any
	for _, p := range payloads {
		if !reflect.ValueOf(p.value).IsNil() {
			count++
			if string(p.kind) != r.Kind {
				return invalid("kind")
			}
			payload = p.value
		}
	}
	if count != 1 {
		return invalid("payload")
	}
	references, links := 0, 0
	var walk func(reflect.Value) error
	walk = func(v reflect.Value) error {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return nil
			}
			v = v.Elem()
		}
		if v.CanInterface() {
			switch x := v.Interface().(type) {
			case Value:
				return x.Validate()
			case CountValue:
				return x.Validate()
			case Reference:
				references++
				return x.Validate()
			case Correlation:
				links += 3
				return x.Validate()
			}
		}
		switch v.Kind() {
		case reflect.Struct:
			t := v.Type()
			for i := 0; i < v.NumField(); i++ {
				f := v.Field(i)
				// Any field named *ID is an identity link, so it is validated as
				// one wherever it appears rather than only where a rule remembers.
				if strings.HasSuffix(t.Field(i).Name, "ID") && f.Kind() == reflect.String && (f.String() != "" || !strings.Contains(t.Field(i).Tag.Get("json"), ",omitempty")) {
					links++
					if !isID(f.String()) {
						return invalid(t.Field(i).Name)
					}
				}
				if err := walk(f); err != nil {
					return err
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				if err := walk(v.Index(i)); err != nil {
					return err
				}
			}
		case reflect.String:
			if !utf8.ValidString(v.String()) || len(v.String()) > maxStringBytes {
				return invalid("string")
			}
		}
		return nil
	}
	if err := walk(reflect.ValueOf(payload)); err != nil {
		return err
	}
	if references > maxReferences || links > maxLinks {
		return ErrLimit
	}

	switch Kind(r.Kind) {
	case KindCaptureEvent:
		p := r.CaptureEvent
		if !eventPattern.MatchString(p.EventType) {
			return invalid("captureEvent.eventType")
		}
	case KindGateway:
		p := r.Gateway
		if !isID(p.Host) {
			return invalid("gateway.host")
		}
		return lifecycleState(p.Lifecycle, r.Timestamp)
	case KindModelCall:
		p := r.ModelCall
		if p.ProviderAttemptIDs == nil {
			return invalid("modelCall.providerAttemptIds")
		}
		if len(p.ProviderAttemptIDs) > 64 {
			return ErrLimit
		}
		seen := map[string]bool{}
		for _, id := range p.ProviderAttemptIDs {
			if !isID(id) || seen[id] {
				return invalid("modelCall.providerAttemptIds")
			}
			seen[id] = true
		}
		if err := p.Transport.validate(); err != nil {
			return err
		}
		return lifecycleState(p.Lifecycle, r.Timestamp)
	case KindProviderAttempt:
		p := r.ProviderAttempt
		if p.Ordinal < 1 {
			return invalid("providerAttempt.ordinal")
		}
		if p.Ordinal == 1 {
			if p.PreviousAttemptID != "" || p.FallbackReason != "" {
				return invalid("providerAttempt.initial")
			}
		} else if !isID(p.PreviousAttemptID) || !reason(p.FallbackReason) {
			return invalid("providerAttempt.fallback")
		}
		if p.CostUSD != "" && !costPattern.MatchString(p.CostUSD) {
			return invalid("providerAttempt.cost")
		}
		if err := p.Transport.validate(); err != nil {
			return err
		}
		return lifecycleState(p.Lifecycle, r.Timestamp)
	}
	return nil
}
