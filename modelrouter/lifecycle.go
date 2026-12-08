// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/ayode-institute/blesbok/records"
)

// LifecycleSink acknowledges only durable, validated and projected records.
// An error must stop new inference; it never authorizes replay of provider work.
type LifecycleSink interface{ RecordLifecycle(records.Record) error }

const lifecyclePublicationCode = "lifecycle_publication_incomplete"

// ErrLifecyclePublication reports that the typed model-call lifecycle could not be published; the work is refused rather than run unrecorded.
var ErrLifecyclePublication = errors.New("model lifecycle publication incomplete")

// LifecycleFailureDiagnostic identifies the first failed publication, including
// its original correlation when later requests encounter the poisoned gateway.
// Cause and Stage are classifications, never error messages or filesystem paths.
type LifecycleFailureDiagnostic struct {
	Stage       string            `json:"stage"`
	Cause       string            `json:"cause"`
	GatewayID   string            `json:"gateway_id"`
	RecordID    string            `json:"record_id"`
	Correlation ReviewCorrelation `json:"correlation"`
}

type lifecyclePublicationError struct {
	diagnostic LifecycleFailureDiagnostic
}

func (e *lifecyclePublicationError) Error() string { return ErrLifecyclePublication.Error() }
func (e *lifecyclePublicationError) Unwrap() error { return ErrLifecyclePublication }

// Classify before discarding the sink error. In particular, never render an
// unknown error: it can contain a credential or a private storage pathname.
func lifecycleCauseClass(err error) string {
	if class := records.ErrorClass(err); class != "unknown" {
		return "record_" + class
	}
	switch {
	case errors.Is(err, io.ErrShortWrite):
		return "short_write"
	case errors.Is(err, os.ErrPermission):
		return "permission_denied"
	case errors.Is(err, os.ErrNotExist):
		return "not_exist"
	case errors.Is(err, syscall.ENOSPC):
		return "no_space"
	}
	// Reuse the transport classifier's named cases, but not its fallback Go
	// type name. A custom sink's type name is not a public diagnostic taxonomy.
	switch class := ClassifyReadError(err); class {
	case readErrorContextCanceled, "deadline_exceeded", "unexpected_eof", "eof", "connection_closed", "connection_reset", "connection_aborted", "connection_refused", "broken_pipe", "dns_failure", "tls_failure", "net_timeout":
		return class
	}
	return "unknown"
}

// failure is called under g.mu. The first publication's identity is immutable;
// a later refused request gets its own request/correlation envelope in tracing.
func (g *GatewayLifecycle) failure() error {
	if g.firstFailure != nil {
		return g.firstFailure
	}
	return ErrLifecyclePublication
}

// GatewayLifecycle publishes the typed gateway, model-call and provider-attempt records for one gateway
// instance, and refuses further work once a publication has failed.
type GatewayLifecycle struct {
	mu             sync.Mutex
	sink           LifecycleSink
	id             string
	gateway        records.Gateway
	calls          int
	failed, closed bool
	firstFailure   *lifecyclePublicationError
	now            func() time.Time
	lastStamp      time.Time
}
type modelLifecycleKey struct{}
type modelLifecycle struct {
	gateway   *GatewayLifecycle
	id        string
	value     records.ModelCall
	attemptID string
	attempt   *records.ProviderAttempt
	failed    bool
}

func unknownLifecycleUsage() records.Usage {
	unknown := records.CountValue{State: "unknown", Reason: "provider usage not observed"}
	return records.Usage{Input: unknown, Output: unknown, Reasoning: unknown, Cached: unknown}
}

// stamp runs under g.mu (or before the gateway is published). A backward wall
// clock adjustment must not invalidate a previously admitted lifecycle.
func (g *GatewayLifecycle) stamp() string {
	now := g.now().UTC()
	if now.Before(g.lastStamp) {
		now = g.lastStamp
	}
	g.lastStamp = now
	return now.Format(time.RFC3339Nano)
}
func activeLifecycle(now string) records.Lifecycle {
	return records.Lifecycle{State: "active", Phase: "serving", StartedAt: now, UpdatedAt: now}
}

// StartGatewayLifecycle publishes ownership before any model request is admitted.
// The caller supplies a verified immutable raw-run reference, never credentials.
func StartGatewayLifecycle(sink LifecycleSink, raw records.Reference, role, revision records.Value) (*GatewayLifecycle, error) {
	if sink == nil {
		return nil, ErrLifecyclePublication
	}
	id := "gateway-" + NewRequestID()
	g := &GatewayLifecycle{sink: sink, id: id, now: time.Now}
	now := g.stamp()
	g.gateway = records.Gateway{InstanceID: id, RawRun: raw, Host: raw.Host, Role: role, RuntimeRevision: revision, Lifecycle: activeLifecycle(now)}
	if err := g.publish("gateway", id, &g.gateway, nil, nil); err != nil {
		return nil, err
	}
	return g, nil
}
func (g *GatewayLifecycle) publish(kind, id string, gateway *records.Gateway, call *records.ModelCall, attempt *records.ProviderAttempt) error {
	stamp, state := "", ""
	correlation := unattributedReviewCorrelation()
	if gateway != nil {
		stamp = gateway.Lifecycle.UpdatedAt
		state = gateway.Lifecycle.State
	}
	if call != nil {
		stamp = call.Lifecycle.UpdatedAt
		state = call.Lifecycle.State
		correlation = call.Correlation
	}
	if attempt != nil {
		stamp = attempt.Lifecycle.UpdatedAt
		state = attempt.Lifecycle.State
		correlation = attempt.Correlation
	}
	if g.failed || g.closed {
		return g.failure()
	}
	if err := g.sink.RecordLifecycle(records.Record{Kind: kind, RecordID: id, Timestamp: stamp, Gateway: gateway, ModelCall: call, ProviderAttempt: attempt}); err != nil {
		g.failed = true
		g.firstFailure = &lifecyclePublicationError{diagnostic: LifecycleFailureDiagnostic{
			Stage: kind + "." + state, Cause: lifecycleCauseClass(err),
			GatewayID: g.id, RecordID: id, Correlation: correlation,
		}}
		return g.failure()
	}
	return nil
}

// Close requires all calls to have settled. Uncertain child state cannot be
// published as successful gateway completion.
func (g *GatewayLifecycle) Close() error { return g.CloseWithError(nil) }

// CloseWithError preserves a startup or server failure as a failed gateway.
func (g *GatewayLifecycle) CloseWithError(cause error) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil
	}
	if g.failed || g.calls != 0 {
		return g.failure()
	}
	now := g.stamp()
	g.gateway.Lifecycle.State = "completed"
	g.gateway.Lifecycle.Phase = "finished"
	g.gateway.Lifecycle.UpdatedAt = now
	g.gateway.Lifecycle.FinishedAt = now
	if cause != nil {
		g.gateway.Lifecycle.State = "failed"
		g.gateway.Lifecycle.Reason = "gateway lifecycle ended with an error"
	}
	if err := g.publish("gateway", g.id, &g.gateway, nil, nil); err != nil {
		return err
	}
	g.closed = true
	return nil
}
func (g *GatewayLifecycle) begin(ctx context.Context) (context.Context, error) {
	if g == nil {
		return ctx, nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.failed || g.closed {
		return nil, g.failure()
	}
	now := g.stamp()
	call := &modelLifecycle{gateway: g, id: "call-" + NewRequestID(), value: records.ModelCall{GatewayID: g.id, Correlation: ReviewCorrelationFromContext(ctx), Lifecycle: activeLifecycle(now), Transport: records.Transport{Outcome: "pending"}, ProviderAttemptIDs: []string{}, Usage: unknownLifecycleUsage()}}
	if err := g.publish("model-call", call.id, nil, &call.value, nil); err != nil {
		return nil, err
	}
	g.calls++
	return context.WithValue(ctx, modelLifecycleKey{}, call), nil
}
func lifecycleCall(ctx context.Context) *modelLifecycle {
	if ctx == nil {
		return nil
	}
	call, _ := ctx.Value(modelLifecycleKey{}).(*modelLifecycle)
	return call
}
func beginLifecycleAttempt(ctx context.Context, profile ResolvedProfile) error {
	c := lifecycleCall(ctx)
	if c == nil {
		return nil
	}
	g := c.gateway
	g.mu.Lock()
	defer g.mu.Unlock()
	if c.failed || g.failed || c.attempt != nil {
		return g.failure()
	}
	if len(c.value.ProviderAttemptIDs) >= 64 {
		return ErrLifecyclePublication
	}
	now := g.stamp()
	id := "attempt-" + NewRequestID()
	a := &records.ProviderAttempt{GatewayID: g.id, ModelCallID: c.id, Correlation: c.value.Correlation, Ordinal: int64(len(c.value.ProviderAttemptIDs) + 1), Provider: records.Known(profile.Provider), Model: records.Known(profile.ModelID), Lifecycle: activeLifecycle(now), Transport: records.Transport{Outcome: "pending"}, Usage: unknownLifecycleUsage()}
	if a.Ordinal > 1 {
		a.PreviousAttemptID = c.value.ProviderAttemptIDs[len(c.value.ProviderAttemptIDs)-1]
		a.FallbackReason = "prior provider attempt did not complete the call"
	}
	if err := g.publish("provider-attempt", id, nil, nil, a); err != nil {
		return err
	}
	c.attemptID = id
	c.attempt = a
	c.value.ProviderAttemptIDs = append(c.value.ProviderAttemptIDs, id)
	c.value.Lifecycle.UpdatedAt = now
	return g.publish("model-call", c.id, nil, &c.value, nil)
}
func finishLifecycleAttempt(facts attemptFacts) {
	c := lifecycleCall(facts.Parent)
	if c == nil {
		return
	}
	g := c.gateway
	g.mu.Lock()
	defer g.mu.Unlock()
	if c.attempt == nil && facts.Attempt == 0 && facts.Outcome == "not_attempted" {
		return
	}
	if c.attempt == nil {
		c.failed = true
		g.failed = true
		return
	}
	now := g.stamp()
	a := c.attempt
	a.Lifecycle.UpdatedAt = now
	a.Lifecycle.FinishedAt = now
	a.Lifecycle.Phase = "finished"
	a.Lifecycle.State = "failed"
	a.Lifecycle.Reason = "provider attempt did not complete"
	a.Transport = records.Transport{Outcome: "failed", Reason: a.Lifecycle.Reason, Category: facts.Failure}
	if facts.Outcome == "success" {
		a.Lifecycle.State = "completed"
		a.Lifecycle.Reason = ""
		a.Transport = records.Transport{Outcome: "success"}
	} else if facts.Failure == FailurePromptOverContextBudget {
		a.Lifecycle.Reason = "local context guard refused before provider dispatch"
		a.Transport = records.Transport{Outcome: "refused", Reason: a.Lifecycle.Reason, Category: facts.Failure}
	} else if facts.Parent != nil && errors.Is(facts.Parent.Err(), context.Canceled) {
		a.Lifecycle.State = "cancelled"
		a.Transport.Outcome = "cancelled"
	} else if facts.Failure == FailureTimeout || errors.Is(facts.FailureCause, context.DeadlineExceeded) {
		a.Transport.Outcome = "timeout"
	}
	// Every count this schema's Usage type can carry is published, each gated on
	// its own presence flag so an unmeasured zero is never reported as a known
	// zero. The shared type has no cache-WRITE field, so that measurement stays on
	// the attempt record alone; the gap is the contract's and is named in the
	// README rather than dropped silently.
	if facts.Stats != nil {
		setUsageCount := func(target *records.CountValue, measured bool, value int) {
			if !measured {
				return
			}
			n := int64(value)
			*target = records.CountValue{State: "known", Value: &n}
		}
		setUsageCount(&a.Usage.Input, facts.Stats.PromptTokensReportedMeasured, facts.Stats.PromptTokensReported)
		setUsageCount(&a.Usage.Cached, facts.Stats.PromptTokensCachedReportedMeasured, facts.Stats.PromptTokensCachedReported)
		setUsageCount(&a.Usage.Output, facts.Stats.CompletionTokensReportedMeasured, facts.Stats.CompletionTokensReported)
		setUsageCount(&a.Usage.Reasoning, facts.Stats.ReasoningTokensReportedMeasured, facts.Stats.ReasoningTokensReported)
		if facts.Stats.CostUSDMeasured && !math.IsNaN(facts.Stats.CostUSD) && !math.IsInf(facts.Stats.CostUSD, 0) {
			// The schema carries money as canonical decimal text, never a float.
			a.CostUSD = strconv.FormatFloat(facts.Stats.CostUSD, 'f', -1, 64)
		}
	}
	if err := g.publish("provider-attempt", c.attemptID, nil, nil, a); err != nil {
		c.failed = true
	}
	c.attempt = nil
}
func finishLifecycleCall(ctx context.Context, callErr error) error {
	c := lifecycleCall(ctx)
	if c == nil {
		return nil
	}
	g := c.gateway
	g.mu.Lock()
	defer g.mu.Unlock()
	defer func() { g.calls-- }()
	if c.failed || g.failed || c.attempt != nil {
		g.failed = true
		return g.failure()
	}
	now := g.stamp()
	c.value.Lifecycle.UpdatedAt = now
	c.value.Lifecycle.FinishedAt = now
	c.value.Lifecycle.Phase = "finished"
	c.value.Lifecycle.State = "completed"
	c.value.Transport = records.Transport{Outcome: "success"}
	if callErr != nil {
		c.value.Lifecycle.State = "failed"
		c.value.Lifecycle.Reason = "model call did not complete"
		c.value.Transport = records.Transport{Outcome: "failed", Reason: c.value.Lifecycle.Reason}
		if errors.Is(ctx.Err(), context.Canceled) {
			c.value.Lifecycle.State = "cancelled"
			c.value.Transport.Outcome = "cancelled"
		} else if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(callErr, context.DeadlineExceeded) {
			c.value.Transport.Outcome = "timeout"
		}
	}
	return g.publish("model-call", c.id, nil, &c.value, nil)
}

// WithLifecycle attaches a lifecycle publisher, so typed records are published before provider work is
// admitted.
func WithLifecycle(gateway *GatewayLifecycle) RouterOption {
	return func(r *Router) { r.lifecycle = gateway }
}

// A failed provider-attempt publication must refuse client delivery as well as
// the eventual call record. This check runs before the HTTP callback.
func lifecycleReadyForDelivery(ctx context.Context) error {
	c := lifecycleCall(ctx)
	if c == nil {
		return nil
	}
	g := c.gateway
	g.mu.Lock()
	defer g.mu.Unlock()
	if c.failed || g.failed || g.closed || c.attempt != nil {
		return g.failure()
	}
	return nil
}
