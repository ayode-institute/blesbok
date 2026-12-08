// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/ayode-institute/blesbok/records"
)

// requireProjectionFormat refuses a run captured under another projection
// format. The marker is compared byte for byte, so a different format is refused
// by name instead of being decoded into plausible-looking rows.
func requireProjectionFormat(dir string) error {
	f, err := os.OpenFile(filepath.Join(dir, records.FormatMarker), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return errors.New("run is not a capture in this build's projection format; historical replay is unsupported")
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != int64(len(records.FormatMarkerContents)) {
		return errors.New("invalid projection format marker")
	}
	wire := make([]byte, len(records.FormatMarkerContents))
	if _, err = f.ReadAt(wire, 0); err != nil || string(wire) != records.FormatMarkerContents {
		return errors.New("unsupported projection format marker")
	}
	return nil
}

// correlationCollections are the diagnostic rows that may declare a review
// relationship. Payload and arbitrary metadata collections cannot turn their
// contents into identity.
var correlationCollections = map[string]bool{
	// "modelrouter" carries one row per provider attempt, which is Blesbok's own
	// diagnostic row and therefore may declare its relationship like the others.
	"requests": true, "providers": true, "calls": true, "errors": true, "events": true, "modelrouter": true,
}

// rowCorrelation extracts the correlation a diagnostic row may carry.
func rowCorrelation(collection string, data []byte) (records.Correlation, error) {
	empty := records.Correlation{Version: 1, Mode: "unattributed", Reason: "not-supplied"}
	if !correlationCollections[collection] {
		return empty, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return empty, nil
	}
	var value json.RawMessage
	found := false
	for key, wire := range fields {
		if strings.EqualFold(key, "correlation") {
			if found {
				return records.Correlation{}, errors.New("ambiguous correlation metadata")
			}
			found = true
			value = wire
		}
	}
	if !found {
		return empty, nil
	}
	return records.DecodeCorrelation(value)
}

// runStream is the single stream identity a run's records share. It is derived
// from the run name, so a row cannot claim a stream its run does not own.
func runStream(run string) string { return "run-" + digest([]byte(run)) }

// captureRow renders one committed journal event as the projection's index row:
// it names the line by extent and digest instead of copying it, so the
// projection cannot diverge from the journal it describes.
func captureRow(event Event) ([]byte, error) {
	if event.source == nil {
		return nil, errors.New("record has no raw source")
	}
	correlation, err := rowCorrelation(event.Collection, event.Data)
	if err != nil {
		return nil, err
	}
	if event.HostID == "" {
		return nil, errors.New("record has no opaque host identity")
	}
	stream := runStream(event.Run)
	id := fmt.Sprintf("%s-%d", stream, event.Sequence)
	source := event.source
	return records.Encode(records.Record{
		SchemaVersion: records.SchemaVersion,
		Kind:          string(records.KindCaptureEvent),
		RecordID:      id,
		EventID:       id,
		StreamID:      stream,
		Sequence:      int64(event.Sequence),
		Timestamp:     event.Time,
		CaptureEvent: &records.CaptureEvent{
			EventType:   event.Collection,
			Correlation: correlation,
			Artifact: records.Reference{Version: 1, Host: event.HostID, Path: source.Path, Offset: source.Offset,
				Length: int64(source.Bytes), SHA256: source.SHA256, MediaType: "application/json", ArtifactVersion: "blesbok-journal-v1"},
		},
	})
}

// projectionRow is the row a journal event contributes to its collection. A
// typed lifecycle event already is its row; every other collection contributes a
// capture-event that points at the line.
func projectionRow(event Event) ([]byte, error) {
	if event.Collection == "lifecycle" {
		record, err := records.Decode(event.Data)
		if err != nil {
			return nil, err
		}
		if record.StreamID != runStream(event.Run) {
			return nil, errors.New("lifecycle stream mismatch")
		}
		switch records.Kind(record.Kind) {
		case records.KindGateway, records.KindModelCall, records.KindProviderAttempt:
		default:
			return nil, errors.New("lifecycle kind is not this gateway's")
		}
		return event.Data, nil
	}
	return captureRow(event)
}

// RecordLifecycle commits a typed record this gateway owns into the raw journal
// before projecting it. The envelope identities belong to this writer. A run
// opened without a projector (a journal-only run) needs no projection
// acknowledgement: the raw journal is the authority and admission is derived
// from it. When a projector IS configured, an unacknowledged projection returns
// an error: callers must not admit new inference on uncertain lifecycle
// publication. The journal stays available to an explicit replay, and an
// uncertain write is never retried as a new event on this handle.
func (s *Store) RecordLifecycle(record records.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if s.lock == nil {
		return errors.New("run is closed")
	}
	if s.projectionError != nil {
		return fmt.Errorf("lifecycle projection requires replay: %w", s.projectionError)
	}
	if record.StreamID != "" || record.Sequence != 0 || record.EventID != "" || record.Digest != "" || record.SchemaVersion != 0 {
		return errors.New("caller supplied lifecycle envelope")
	}
	switch records.Kind(record.Kind) {
	case records.KindGateway, records.KindModelCall, records.KindProviderAttempt:
	default:
		return errors.New("blesbok does not own this lifecycle kind")
	}
	if s.seq >= math.MaxInt64 {
		return records.ErrLimit
	}
	record.SchemaVersion = records.SchemaVersion
	record.StreamID = runStream(s.Run)
	record.Sequence = int64(s.seq + 1)
	record.EventID = fmt.Sprintf("%s-%d", record.StreamID, record.Sequence)
	wire, err := records.Encode(record)
	if err != nil {
		return err
	}
	clean, err := s.sanitize(wire)
	if err != nil {
		return err
	}
	// Rewriting opaque identities or bindings during redaction could forge a join.
	// Refuse instead of persisting a changed record or disclosing raw input.
	if !bytes.Equal(clean, wire) {
		return errors.New("lifecycle metadata requires sanitization before submission")
	}
	checked, err := records.Decode(wire)
	if err != nil {
		return err
	}
	if err = records.Admit(checked, s.lookupFact); err != nil {
		return err
	}
	if err = s.recordLocked("lifecycle", wire); err != nil {
		return err
	}
	if s.projectionError != nil {
		return fmt.Errorf("lifecycle committed but projection unacknowledged: %w", s.projectionError)
	}
	return nil
}

// RunReference identifies the immutable startup manifest in this run, rather
// than embedding the manifest or any model payload in the projection.
func (s *Store) RunReference() (records.Reference, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lock == nil || s.failed != nil {
		return records.Reference{}, errors.New("run unavailable")
	}
	path := filepath.Join(s.Dir, "manifest.json")
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return records.Reference{}, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return records.Reference{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > records.MaxReferenceBytes {
		return records.Reference{}, errors.New("invalid run manifest")
	}
	b, err := io.ReadAll(io.LimitReader(f, records.MaxReferenceBytes+1))
	if err != nil {
		return records.Reference{}, err
	}
	if int64(len(b)) != info.Size() {
		return records.Reference{}, errors.New("run manifest changed")
	}
	host := s.hostID
	if host == "" {
		return records.Reference{}, errors.New("run has no opaque host identity")
	}
	ref := records.Reference{Version: 1, Host: host, Path: path, Length: int64(len(b)), SHA256: digest(b),
		MediaType: "application/json", ArtifactVersion: "blesbok-run-v1"}
	return ref, ref.Validate()
}

// latestFactName is the index key for an entity's latest fact.
func latestFactName(kind, recordID string) string { return "latest/" + kind + "/" + recordID }

// lookupFact resolves an entity's latest fact from the derived index. The index
// holds facts, not records: a fact is everything an update and every linkage rule
// needs, which keeps the index's growth proportional to the entities a run
// touched rather than to the bytes it wrote.
func (s *Store) lookupFact(kind, id string) (records.Fact, bool, error) {
	wire, ok, err := s.derivedIndex.Get(context.Background(), latestFactName(kind, id))
	if err != nil || !ok {
		return records.Fact{}, false, err
	}
	var fact records.Fact
	if err = json.Unmarshal(wire, &fact); err != nil {
		return records.Fact{}, false, errors.New("derived index fact is unreadable")
	}
	return fact, true, nil
}

// prepareIndex reserves the derived state a record implies, before any raw
// mutation. Candidate state is invisible until Commit, so a rollback leaves the
// index exactly as it was.
func (s *Store) prepareIndex(record records.Record, _ []byte) (*records.Update, error) {
	if record.Kind == string(records.KindCaptureEvent) {
		// Nothing updates a capture row, so nothing about it needs remembering.
		return nil, nil
	}
	fact, err := records.NewFact(record)
	if err != nil {
		return nil, err
	}
	stored, err := json.Marshal(fact)
	if err != nil {
		return nil, err
	}
	return s.derivedIndex.Prepare([]records.Entry{{Key: latestFactName(record.Kind, record.RecordID), Value: stored}})
}
