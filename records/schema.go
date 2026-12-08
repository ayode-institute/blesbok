// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

// Package records is Blesbok's own record schema: the envelope and payloads a
// run emits, their canonical encoding, and the lifecycle rules that govern a
// gateway, its model calls and their provider attempts.
//
// It exists because the shared module that used to carry this schema also
// carried a second client's vocabulary — review, segment, checkpoint, findings,
// posting — and a hard-coded list of producers. A producer should own the rows
// it emits; a reader should own the meaning it gives them. Nothing here names
// another project, and no kind this package defines belongs to a client that
// does not run this gateway.
//
// The on-disk projection is versioned by its own marker file, so a change to
// this package's encoding is announced and old captures are refused rather than
// misread. The raw journal is deliberately NOT versioned here: its line shape is
// a separate contract that consumers already store, so the identity material it
// carries (the host digest below) keeps the domain string it was issued with.
package records

// SchemaVersion is the only record envelope version this build writes or reads.
const SchemaVersion = 1

// Owner is the producer name written into the projection marker. Record
// envelopes carry no producer field: every row in a run's projection is this
// gateway's, and a field that can only ever hold one value is not the schema's
// business.
const Owner = "blesbok"

const (
	// MaxRecordBytes bounds one canonical record, matching the per-row bound the
	// mount's collection contract enforces.
	MaxRecordBytes = 65536
	// MaxDepth bounds a decoded JSON tree so a hostile record cannot exhaust the
	// decoder.
	MaxDepth = 32
	// CollectionRecords and CollectionBytes are the per-collection limits that
	// make bounded buffering safe: a full collection is republished as a whole,
	// so its size is the unit of rewrite work.
	CollectionRecords = 64
	CollectionBytes   = 4 << 20
	// collectionReserve is the space a collection must leave for the mount's
	// metadata trailer.
	collectionReserve = 256
	// MaxReferenceBytes bounds one artifact extent a record may name.
	MaxReferenceBytes int64 = 64 << 20
	// MaxIndexRecords and MaxIndexBytes are the retained-history volume this
	// build's capacity is proven against: a run is expected to keep serving past
	// 100000 rows and 64 MiB of application bytes. They bound no live structure —
	// the derived index lives on disk under its own caps (IndexMaxEntries,
	// IndexMaxBytes) — they are the scale the proof is stated at.
	MaxIndexRecords = 100000
	MaxIndexBytes   = 64 << 20
	// maxStringBytes bounds any single string inside a payload.
	maxStringBytes = 4096
	// maxReasonBytes bounds an explanation string.
	maxReasonBytes = 512
	// maxLinks and maxReferences bound the graph a single record may name.
	maxLinks      = 64
	maxReferences = 16
)

// Lifecycle is the state machine a gateway, call or attempt passes through.
// StartedAt is immutable; UpdatedAt is the record's timestamp.
type Lifecycle struct {
	State      string `json:"state"`
	Phase      string `json:"phase"`
	StartedAt  string `json:"startedAt"`
	UpdatedAt  string `json:"updatedAt"`
	FinishedAt string `json:"finishedAt,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

// Transport records how an exchange ended, separately from the lifecycle state.
type Transport struct {
	Outcome  string `json:"outcome"`
	Reason   string `json:"reason,omitempty"`
	Category string `json:"category,omitempty"`
}

// Gateway is one gateway process's ownership of a run.
type Gateway struct {
	InstanceID      string    `json:"instanceId"`
	RawRun          Reference `json:"rawRun"`
	Host            string    `json:"host"`
	Role            Value     `json:"role"`
	RuntimeRevision Value     `json:"runtimeRevision"`
	Lifecycle       Lifecycle `json:"lifecycle"`
}

// ModelCall is one client request routed through the gateway.
type ModelCall struct {
	GatewayID          string      `json:"gatewayId"`
	Correlation        Correlation `json:"correlation"`
	Lifecycle          Lifecycle   `json:"lifecycle"`
	Transport          Transport   `json:"transport"`
	ProviderAttemptIDs []string    `json:"providerAttemptIds"`
	Usage              Usage       `json:"usage"`
}

// ProviderAttempt is one dispatch to one provider/model for a model call.
type ProviderAttempt struct {
	GatewayID         string      `json:"gatewayId"`
	ModelCallID       string      `json:"modelCallId"`
	Correlation       Correlation `json:"correlation"`
	Ordinal           int64       `json:"ordinal"`
	PreviousAttemptID string      `json:"previousAttemptId,omitempty"`
	FallbackReason    string      `json:"fallbackReason,omitempty"`
	Provider          Value       `json:"provider"`
	Model             Value       `json:"model"`
	Lifecycle         Lifecycle   `json:"lifecycle"`
	Transport         Transport   `json:"transport"`
	Usage             Usage       `json:"usage"`
	// CostUSD is the provider-reported charge for this attempt, when its usage
	// frame carried one, as a canonical non-negative decimal string ("0.001234").
	// Empty is unmeasured, never zero. The schema stores no float: a charge is
	// text here so its digits are the provider's, not a binary approximation.
	CostUSD string `json:"costUSD,omitempty"`
}

// CaptureEvent is the projection's index row for one raw journal line: it names
// the line by extent and digest instead of copying it, so a reader can reach the
// evidence without the projection duplicating it.
type CaptureEvent struct {
	EventType   string      `json:"eventType"`
	Artifact    Reference   `json:"artifact"`
	Correlation Correlation `json:"correlation"`
}

// Record is the envelope every projected row shares. Exactly one payload is set,
// and its kind must match Kind.
type Record struct {
	SchemaVersion int    `json:"schemaVersion"`
	Kind          string `json:"kind"`
	RecordID      string `json:"recordId"`
	EventID       string `json:"eventId"`
	StreamID      string `json:"streamId"`
	Sequence      int64  `json:"sequence"`
	Timestamp     string `json:"timestamp"`
	Digest        string `json:"digest,omitempty"`

	Gateway         *Gateway         `json:"gateway,omitempty"`
	ModelCall       *ModelCall       `json:"modelCall,omitempty"`
	ProviderAttempt *ProviderAttempt `json:"providerAttempt,omitempty"`
	CaptureEvent    *CaptureEvent    `json:"captureEvent,omitempty"`
}

// Usage carries token counts. Each count is independently known or unknown, so
// an unmeasured zero is never reported as a measured one. There is no cache-write
// field: this gateway does not measure one, and inventing a zero would be a lie.
type Usage struct {
	Input     CountValue `json:"input"`
	Output    CountValue `json:"output"`
	Reasoning CountValue `json:"reasoning"`
	Cached    CountValue `json:"cached"`
}

// Value distinguishes unknown evidence from an explicitly inapplicable field.
type Value struct {
	State  string `json:"state"`
	Value  string `json:"value,omitempty"`
	Reason string `json:"reason,omitempty"`
}

// Known returns a resolved value.
func Known(s string) Value { return Value{State: "known", Value: s} }

// Unknown returns an unresolved value and why it is unresolved.
func Unknown(why string) Value { return Value{State: "unknown", Reason: why} }

// CountValue preserves every nonnegative int64, including zero and values above
// 2^53 that a float64 round trip would lose.
type CountValue struct {
	State  string `json:"state"`
	Value  *int64 `json:"value,omitempty"`
	Reason string `json:"reason,omitempty"`
}

// Reference names the exact bytes of a raw artifact: path, extent and digest.
// It carries no producer field; the projection it appears in is this producer's,
// and the host below binds the artifact to the machine that wrote it.
type Reference struct {
	Version         int    `json:"version"`
	Host            string `json:"host"`
	Path            string `json:"path"`
	Offset          int64  `json:"offset"`
	Length          int64  `json:"length"`
	SHA256          string `json:"sha256"`
	MediaType       string `json:"mediaType"`
	ArtifactVersion string `json:"artifactVersion"`
}

// Correlation is the wire value a caller may attach to a request. The field
// names are the contract; this gateway neither interprets nor validates the
// review identifiers beyond their shape, and a correlation grants no authority.
type Correlation struct {
	Version         int    `json:"version"`
	Mode            string `json:"mode"`
	ReviewID        string `json:"reviewId,omitempty"`
	SegmentID       string `json:"segmentId,omitempty"`
	CallerRequestID string `json:"callerRequestId,omitempty"`
	Reason          string `json:"reason,omitempty"`
}
