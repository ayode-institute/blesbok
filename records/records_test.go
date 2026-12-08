// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package records

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const testStamp = "2026-01-01T00:00:00Z"

func countOf(n int64) *int64 { return &n }

func testReference() Reference {
	return Reference{Version: 1, Host: strings.Repeat("a", 64), Path: "/synthetic/raw/journal/s0000000000000.jsonl",
		Length: 42, SHA256: strings.Repeat("b", 64), MediaType: "application/json", ArtifactVersion: "blesbok-journal-v1"}
}

func testGateway() Record {
	return Record{SchemaVersion: SchemaVersion, Kind: string(KindGateway), RecordID: "gateway-1",
		EventID: "run-" + strings.Repeat("c", 64) + "-1", StreamID: "run-" + strings.Repeat("c", 64), Sequence: 1, Timestamp: testStamp,
		Gateway: &Gateway{InstanceID: "gateway-1", Host: strings.Repeat("a", 64), Role: Known("reviewer"),
			RuntimeRevision: Unknown("test"), RawRun: testReference(),
			Lifecycle: Lifecycle{State: "active", Phase: "serving", StartedAt: testStamp, UpdatedAt: testStamp}}}
}

func testCall(sequence int64, attemptIDs []string) Record {
	g := testGateway()
	return Record{SchemaVersion: SchemaVersion, Kind: string(KindModelCall), RecordID: "call-1",
		EventID: g.StreamID + "-" + itoa(sequence), StreamID: g.StreamID, Sequence: sequence, Timestamp: testStamp,
		ModelCall: &ModelCall{GatewayID: "gateway-1", Correlation: Correlation{Version: 1, Mode: "unattributed", Reason: "not-supplied"},
			Lifecycle: Lifecycle{State: "active", Phase: "serving", StartedAt: testStamp, UpdatedAt: testStamp},
			Transport: Transport{Outcome: "pending"}, ProviderAttemptIDs: attemptIDs,
			Usage: Usage{Input: CountValue{State: "unknown", Reason: "unobserved"}, Output: CountValue{State: "unknown", Reason: "unobserved"},
				Reasoning: CountValue{State: "unknown", Reason: "unobserved"}, Cached: CountValue{State: "unknown", Reason: "unobserved"}}}}
}

func testAttempt(sequence int64, id string, ordinal int64, previous string) Record {
	g := testGateway()
	return Record{SchemaVersion: SchemaVersion, Kind: string(KindProviderAttempt), RecordID: id,
		EventID: g.StreamID + "-" + itoa(sequence), StreamID: g.StreamID, Sequence: sequence, Timestamp: testStamp,
		ProviderAttempt: &ProviderAttempt{GatewayID: "gateway-1", ModelCallID: "call-1",
			Correlation: Correlation{Version: 1, Mode: "unattributed", Reason: "not-supplied"}, Ordinal: ordinal, PreviousAttemptID: previous,
			FallbackReason: func() string {
				if previous == "" {
					return ""
				}
				return "prior attempt did not complete the call"
			}(),
			Provider: Known("vercel"), Model: Known("model"),
			Lifecycle: Lifecycle{State: "active", Phase: "serving", StartedAt: testStamp, UpdatedAt: testStamp},
			Transport: Transport{Outcome: "pending"},
			Usage: Usage{Input: CountValue{State: "unknown", Reason: "unobserved"}, Output: CountValue{State: "unknown", Reason: "unobserved"},
				Reasoning: CountValue{State: "unknown", Reason: "unobserved"}, Cached: CountValue{State: "unknown", Reason: "unobserved"}}}}
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

func TestEncodeIsCanonicalAndDigestBound(t *testing.T) {
	wire, err := Encode(testGateway())
	if err != nil {
		t.Fatal(err)
	}
	if !json.Valid(wire) {
		t.Fatal("encoded record is not JSON")
	}
	// Sorted keys: "captureEvent" would sort before "digest", and a field order
	// taken from the struct would put schemaVersion first.
	if first := bytes.Index(wire, []byte(`"`)); first < 0 || !bytes.HasPrefix(wire[first:], []byte(`"digest"`)) {
		t.Fatalf("record is not key-sorted: %s", wire)
	}
	again, err := Encode(testGateway())
	if err != nil || !bytes.Equal(wire, again) {
		t.Fatal("encoding is not deterministic", err)
	}
	decoded, err := Decode(wire)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Digest == "" || decoded.Gateway == nil {
		t.Fatal("round trip lost the envelope", decoded)
	}
	forged := decoded
	forged.Gateway.Role = Known("changed")
	if err := forged.Validate(); err == nil {
		t.Fatal("digest did not cover the payload")
	}
}

func TestDecodeRefusesAmbiguousOrNoncanonicalInput(t *testing.T) {
	wire, err := Encode(testGateway())
	if err != nil {
		t.Fatal(err)
	}
	for name, mutation := range map[string][]byte{
		"duplicate-key":  bytes.Replace(wire, []byte(`"kind":"gateway"`), []byte(`"kind":"gateway","kind":"gateway"`), 1),
		"null":           bytes.Replace(wire, []byte(`"sequence":1`), []byte(`"sequence":null`), 1),
		"non-integer":    bytes.Replace(wire, []byte(`"sequence":1`), []byte(`"sequence":1.0`), 1),
		"unknown-key":    bytes.Replace(wire, []byte(`"kind"`), []byte(`"unexpected":true,"kind"`), 1),
		"trailing":       append(append([]byte(nil), wire...), []byte("{}")...),
		"reserved-key":   bytes.Replace(wire, []byte(`"kind"`), []byte(`"_metadata":1,"kind"`), 1),
		"unsorted":       []byte(`{"streamId":"x","kind":"gateway"}`),
		"empty":          {},
		"unpaired-utf16": []byte(`{"kind":"gateway","recordId":"\ud800"}`),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(mutation); err == nil {
				t.Fatalf("%s accepted: %s", name, mutation)
			}
		})
	}
}

func TestRecordRequiresExactlyOnePayloadMatchingItsKind(t *testing.T) {
	r := testGateway()
	r.Kind = string(KindModelCall)
	if _, err := Encode(r); err == nil {
		t.Fatal("payload/kind mismatch accepted")
	}
	r = testGateway()
	r.ModelCall = testCall(1, []string{}).ModelCall
	if _, err := Encode(r); err == nil {
		t.Fatal("two payloads accepted")
	}
	r = testGateway()
	r.Gateway = nil
	if _, err := Encode(r); err == nil {
		t.Fatal("no payload accepted")
	}
}

func TestLifecyclePhaseVocabularyIsThisGateways(t *testing.T) {
	r := testGateway()
	r.Gateway.Lifecycle.Phase = "reviewing"
	if _, err := Encode(r); err == nil {
		t.Fatal("phase this gateway never writes was accepted")
	}
	r = testGateway()
	r.Gateway.Lifecycle.State = "paused"
	if _, err := Encode(r); err == nil {
		t.Fatal("state this gateway never writes was accepted")
	}
	r = testGateway()
	r.Gateway.Lifecycle.State = "completed"
	r.Gateway.Lifecycle.Phase = "finished"
	r.Gateway.Lifecycle.FinishedAt = testStamp
	if _, err := Encode(r); err != nil {
		t.Fatalf("terminal lifecycle refused: %v", err)
	}
}

func TestReferenceValidationBoundsTheExtent(t *testing.T) {
	if err := testReference().Validate(); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*Reference){
		"relative-path": func(r *Reference) { r.Path = "journal/s.jsonl" },
		"unclean-path":  func(r *Reference) { r.Path = "/synthetic/raw/../raw/journal/s.jsonl" },
		"nul":           func(r *Reference) { r.Path = "/synthetic/raw\x00/journal/s.jsonl" },
		"over-bound":    func(r *Reference) { r.Length = MaxReferenceBytes + 1 },
		"negative":      func(r *Reference) { r.Offset = -1 },
		"empty-digest": func(r *Reference) {
			r.Length = 0
		},
		"bad-digest":    func(r *Reference) { r.SHA256 = "not-a-digest" },
		"future-format": func(r *Reference) { r.Version = 2 },
	} {
		t.Run(name, func(t *testing.T) {
			ref := testReference()
			mutate(&ref)
			if err := ref.Validate(); err == nil {
				t.Fatalf("%s accepted: %+v", name, ref)
			}
		})
	}
	empty := testReference()
	empty.Length, empty.Offset, empty.SHA256 = 0, 0, emptySHA256
	if err := empty.Validate(); err != nil {
		t.Fatalf("empty extent refused: %v", err)
	}
}

func TestCorrelationModesAreClosed(t *testing.T) {
	valid := []Correlation{
		{Version: 1, Mode: "review", ReviewID: "review-a", SegmentID: "segment-a", CallerRequestID: "call-a"},
		{Version: 1, Mode: "unattributed", Reason: "ordinary non-review client"},
	}
	for _, c := range valid {
		if err := c.Validate(); err != nil {
			t.Fatalf("valid correlation refused: %+v %v", c, err)
		}
	}
	invalid := []Correlation{
		{Version: 1, Mode: "review", SegmentID: "s", CallerRequestID: "c"},
		{Version: 1, Mode: "review", ReviewID: "r", SegmentID: "s"},
		{Version: 1, Mode: "unattributed"},
		{Version: 1, Mode: "unattributed", Reason: "why", ReviewID: "r"},
		{Version: 2, Mode: "review", ReviewID: "r", SegmentID: "s", CallerRequestID: "c"},
		{Version: 1, Mode: "review", ReviewID: "../r", SegmentID: "s", CallerRequestID: "c"},
	}
	for _, c := range invalid {
		if err := c.Validate(); err == nil {
			t.Fatalf("invalid correlation accepted: %+v", c)
		}
	}
	if _, err := DecodeCorrelation([]byte(`{"version":1,"mode":"review","reviewId":"r","segmentId":"s","callerRequestId":"c","unexpected":1}`)); err == nil {
		t.Fatal("unknown correlation field accepted")
	}
}

func TestTransitionTableAndImmutableBinding(t *testing.T) {
	entry, err := NewFact(mustRecord(t, testGateway()))
	if err != nil {
		t.Fatal(err)
	}
	next := testGateway()
	next.EventID, next.Sequence, next.Timestamp = "later", 2, "2026-01-01T00:00:01Z"
	next.Gateway.Lifecycle.UpdatedAt = "2026-01-01T00:00:01Z"
	next.Gateway.Lifecycle.State = "completed"
	next.Gateway.Lifecycle.Phase = "finished"
	next.Gateway.Lifecycle.FinishedAt = "2026-01-01T00:00:01Z"
	if err = Transition(entry, mustRecord(t, next)); err != nil {
		t.Fatalf("legal completion refused: %v", err)
	}

	for name, mutate := range map[string]func(*Record){
		"immutable-payload": func(r *Record) { r.Gateway.Role = Known("changed") },
		"started-at":        func(r *Record) { r.Gateway.Lifecycle.StartedAt = "2026-01-01T00:00:00.5Z" },
	} {
		t.Run(name, func(t *testing.T) {
			changed := next
			mutate(&changed)
			if err := Transition(entry, mustRecord(t, changed)); err == nil {
				t.Fatalf("%s accepted", name)
			}
		})
	}

	// A clock that moves backwards between two individually valid updates is a
	// conflict: the gateway cannot have been updated more recently then than now.
	later := entry
	later.UpdatedAt = "2026-01-01T00:00:02Z"
	behind := next
	behind.Gateway.Lifecycle.UpdatedAt = "2026-01-01T00:00:01Z"
	behind.Gateway.Lifecycle.FinishedAt = "2026-01-01T00:00:01Z"
	behind.Timestamp = "2026-01-01T00:00:01Z"
	if err = Transition(later, mustRecord(t, behind)); err == nil {
		t.Fatal("clock regression accepted")
	}

	terminal := entry
	terminal.State = "completed"
	r := mustRecord(t, next)
	r.Gateway.Lifecycle.State, r.Gateway.Lifecycle.Phase = "active", "serving"
	r.Gateway.Lifecycle.FinishedAt = ""
	if err := Transition(terminal, r); err == nil {
		t.Fatal("terminal entity reopened")
	}
}

func TestAttemptListMayOnlyGrowByAppending(t *testing.T) {
	prior, err := NewFact(mustRecord(t, testCall(2, []string{"attempt-a"})))
	if err != nil {
		t.Fatal(err)
	}
	grown := testCall(3, []string{"attempt-a", "attempt-b"})
	grown.ModelCall.Lifecycle.UpdatedAt = "2026-01-01T00:00:01Z"
	grown.Timestamp = "2026-01-01T00:00:01Z"
	if err = Transition(prior, mustRecord(t, grown)); err != nil {
		t.Fatalf("append refused: %v", err)
	}
	rewritten := testCall(3, []string{"attempt-b", "attempt-a"})
	rewritten.ModelCall.Lifecycle.UpdatedAt = "2026-01-01T00:00:01Z"
	rewritten.Timestamp = "2026-01-01T00:00:01Z"
	if err = Transition(prior, mustRecord(t, rewritten)); err == nil {
		t.Fatal("rewritten attempt list accepted")
	}
	shrunk := testCall(3, []string{})
	shrunk.ModelCall.Lifecycle.UpdatedAt = "2026-01-01T00:00:01Z"
	shrunk.Timestamp = "2026-01-01T00:00:01Z"
	if err = Transition(prior, mustRecord(t, shrunk)); err == nil {
		t.Fatal("shrunk attempt list accepted")
	}
}

func TestLinkageRefusesFabricatedOrLostDependencies(t *testing.T) {
	gateway := mustRecord(t, testGateway())
	call := mustRecord(t, testCall(2, []string{"attempt-1"}))
	first := mustRecord(t, testAttempt(3, "attempt-1", 1, ""))
	facts := map[string]Fact{}
	remember := func(t *testing.T, r Record) {
		t.Helper()
		fact, err := NewFact(r)
		if err != nil {
			t.Fatal(err)
		}
		facts[r.Kind+"/"+r.RecordID] = fact
	}
	lookup := func(kind, id string) (Fact, bool, error) {
		fact, ok := facts[kind+"/"+id]
		return fact, ok, nil
	}
	if err := ValidateLinkage(call, lookup); err == nil {
		t.Fatal("call without its gateway accepted")
	}
	remember(t, gateway)
	if err := ValidateLinkage(call, lookup); err == nil {
		t.Fatal("call naming an attempt that was never written accepted")
	}
	remember(t, first)
	remember(t, call)
	if err := ValidateLinkage(call, lookup); err != nil {
		t.Fatalf("complete closure refused: %v", err)
	}

	// A second attempt must name its predecessor, and that predecessor must be
	// the one immediately before it in the same call.
	second := mustRecord(t, testAttempt(4, "attempt-2", 2, "attempt-1"))
	if err := ValidateLinkage(second, lookup); err != nil {
		t.Fatalf("declared predecessor refused: %v", err)
	}
	orphan := mustRecord(t, testAttempt(5, "attempt-3", 2, "attempt-missing"))
	if err := ValidateLinkage(orphan, lookup); err == nil {
		t.Fatal("unnamed predecessor accepted")
	}

	// A call must not borrow another entity's stream.
	foreign := mustRecord(t, testCall(6, []string{}))
	foreign.StreamID = "run-" + strings.Repeat("d", 64)
	foreign.RecordID, foreign.EventID = "call-2", foreign.StreamID+"-6"
	if err := ValidateLinkage(foreign, lookup); err == nil {
		t.Fatal("foreign stream accepted")
	}

	// A call and its attempt that disagree about correlation are a forged join.
	mismatched := mustRecord(t, testAttempt(7, "attempt-4", 1, ""))
	mismatched.ProviderAttempt.Correlation = Correlation{Version: 1, Mode: "review", ReviewID: "r", SegmentID: "s", CallerRequestID: "c"}
	if err := ValidateLinkage(mismatched, lookup); err == nil {
		t.Fatal("forged correlation accepted")
	}
}

func TestValidateHistoryOrdersAndDeduplicates(t *testing.T) {
	gateway := mustRecord(t, testGateway())
	call := mustRecord(t, testCall(2, []string{}))
	// A reader that gathered rows from several collection files has no reason to
	// keep them in order; the history is judged in sequence order regardless.
	if err := ValidateHistory([]Record{call, gateway}); err != nil {
		t.Fatalf("out-of-order history refused: %v", err)
	}
	if err := ValidateHistory([]Record{call, gateway, gateway}); err != nil {
		t.Fatalf("duplicate identical event refused: %v", err)
	}
	conflicting := gateway
	conflicting.Gateway.Role = Known("changed")
	conflicting.Digest = ""
	wire, err := Encode(conflicting)
	if err != nil {
		t.Fatal(err)
	}
	conflicting, err = Decode(wire)
	if err != nil {
		t.Fatal(err)
	}
	if err = ValidateHistory([]Record{gateway, conflicting}); err == nil {
		t.Fatal("one event identity with two contents accepted")
	}
}

func TestCollectionLimitsAndPath(t *testing.T) {
	if !CollectionFits(0, 0, 128) {
		t.Fatal("a first small row does not fit")
	}
	if CollectionFits(CollectionRecords, 0, 128) {
		t.Fatal("row past the record bound accepted")
	}
	if CollectionFits(0, CollectionBytes, 128) {
		t.Fatal("row past the byte bound accepted")
	}
	if CollectionFits(0, 0, MaxRecordBytes+1) {
		t.Fatal("oversized record accepted")
	}
	path, err := CollectionPath(1)
	if err != nil {
		t.Fatal(err)
	}
	if path != filepath.Join(ProjectionRoot, "s00000000000000000001", "@events") {
		t.Fatalf("unexpected collection path: %s", path)
	}
	if _, err = CollectionPath(0); err == nil {
		t.Fatal("zero first sequence accepted")
	}
}

func TestReadCollectionVerifiesTheMountsTrailer(t *testing.T) {
	row, err := Encode(testGateway())
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "@events")
	body := append(append([]byte(nil), row...), '\n')
	// The mount appends this trailer; it is the only record of what it accepted,
	// so a reader that ignored it would accept a silently rewritten file.
	sum := sha256.Sum256(body)
	trailer := `{"_metadata":{"fileVersion":"` + hex.EncodeToString(sum[:]) + `"}}` + "\n"
	if err = os.WriteFile(path, append(append([]byte(nil), body...), trailer...), 0600); err != nil {
		t.Fatal(err)
	}
	count := 0
	if err = ReadCollection(t.Context(), path, func(got []byte) error {
		count++
		if !bytes.Equal(got, row) {
			return errors.New("row changed")
		}
		return nil
	}); err != nil || count != 1 {
		t.Fatalf("valid collection refused: %v rows=%d", err, count)
	}
	if err = os.WriteFile(path, append(append([]byte(nil), body...), `{"_metadata":{"fileVersion":"`+strings.Repeat("0", 64)+`"}}`+"\n"...), 0600); err != nil {
		t.Fatal(err)
	}
	if err = ReadCollection(t.Context(), path, func([]byte) error { return nil }); err == nil {
		t.Fatal("rewritten collection accepted")
	}
	if err = os.WriteFile(filepath.Join(dir, "broken"), []byte("not json\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = ReadCollection(t.Context(), filepath.Join(dir, "broken"), func([]byte) error { return nil }); err == nil {
		t.Fatal("unreadable collection accepted")
	}
}

func TestHostIDIsDomainSeparatedAndUnforgiving(t *testing.T) {
	const machine = "0123456789abcdef0123456789abcdef"
	first, err := HostID(machine)
	if err != nil {
		t.Fatal(err)
	}
	second, _ := HostID(machine)
	if first != second || len(first) != 64 {
		t.Fatal("host identity is not stable", first, second)
	}
	other, _ := HostID("fedcba9876543210fedcba9876543210")
	if other == first {
		t.Fatal("two machines share one identity")
	}
	for _, bad := range []string{"", "too-short", strings.Repeat("g", 32), strings.Repeat("a", 31)} {
		if _, err = HostID(bad); err == nil {
			t.Fatalf("invalid machine id accepted: %q", bad)
		}
	}
}

func mustRecord(t *testing.T, r Record) Record {
	t.Helper()
	wire, err := Encode(r)
	if err != nil {
		t.Fatalf("fixture does not encode: %v", err)
	}
	out, err := Decode(wire)
	if err != nil {
		t.Fatalf("fixture does not decode: %v", err)
	}
	return out
}

// The provider cost arrives on the finish update, so it is mutable evidence,
// not part of the attempt's immutable identity.
func TestProviderCostIsMutableIdentity(t *testing.T) {
	attempt := func(cost string) Record {
		return Record{SchemaVersion: SchemaVersion, Kind: string(KindProviderAttempt), RecordID: "attempt-1",
			StreamID: "stream-1", Sequence: 1, Timestamp: "2026-12-08T00:00:00Z",
			ProviderAttempt: &ProviderAttempt{GatewayID: "gateway-1", ModelCallID: "call-1",
				Correlation: Correlation{Version: 1, Mode: "unattributed", Reason: "test"}, Ordinal: 1,
				Provider: Known("vercel"), Model: Known("model"),
				Lifecycle: Lifecycle{State: "active", Phase: "serving", StartedAt: "2026-12-08T00:00:00Z", UpdatedAt: "2026-12-08T00:00:00Z"},
				Transport: Transport{Outcome: "pending"}, Usage: Usage{},
				CostUSD: cost}}
	}
	first, err := immutableDigest(attempt(""))
	if err != nil {
		t.Fatal(err)
	}
	second, err := immutableDigest(attempt("0"))
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("a measured cost changed the immutable identity: %s -> %s", first, second)
	}
}

// A provider charge has no integer representation, and this schema encodes no
// float, so the cost is canonical decimal text. The completed attempt must
// encode, decode and keep the provider's digits.
func TestACompletedAttemptCarriesItsCostAsDecimalText(t *testing.T) {
	record := Record{SchemaVersion: SchemaVersion, Kind: string(KindProviderAttempt), RecordID: "attempt-1",
		EventID: "event-2", StreamID: "stream-1", Sequence: 2, Timestamp: "2026-12-08T00:00:01Z",
		ProviderAttempt: &ProviderAttempt{GatewayID: "gateway-1", ModelCallID: "call-1",
			Correlation: Correlation{Version: 1, Mode: "unattributed", Reason: "test"}, Ordinal: 1,
			Provider: Known("vercel"), Model: Known("model"),
			Lifecycle: Lifecycle{State: "completed", Phase: "finished", StartedAt: "2026-12-08T00:00:00Z",
				UpdatedAt: "2026-12-08T00:00:01Z", FinishedAt: "2026-12-08T00:00:01Z"},
			Transport: Transport{Outcome: "success"},
			Usage: Usage{Input: CountValue{State: "known", Value: countOf(1200)}, Output: CountValue{State: "known", Value: countOf(30)},
				Reasoning: CountValue{State: "unknown", Reason: "not reported"}, Cached: CountValue{State: "unknown", Reason: "not reported"}},
			CostUSD: "0.001234567"}}
	wire, err := Encode(record)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	decoded, err := Decode(wire)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if decoded.ProviderAttempt.CostUSD != "0.001234567" {
		t.Fatalf("cost = %q", decoded.ProviderAttempt.CostUSD)
	}
	for _, bad := range []string{"-1", "1e-6", "01.5", ".5", "0."} {
		record.ProviderAttempt.CostUSD = bad
		if _, err := Encode(record); !errors.Is(err, ErrInvalid) {
			t.Fatalf("cost %q was admitted: %v", bad, err)
		}
	}
}
