// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package records

import (
	"bytes"
	"sort"
)

// ValidateHistory admits a complete, bounded history from scratch and reports the
// first record that would not have been accepted when it was written.
//
// It exists as an independent oracle for the incremental gate: the live store
// validates one record against the facts it has accumulated, and this validates
// the same records against facts rebuilt from the whole slice. Agreement between
// the two is what makes the incremental gate trustworthy, so a test can assert it
// directly instead of inferring it from a successful run.
//
// The order the rows arrive in is not evidence — a reader that gathered them from
// several collection files has no reason to preserve it — so the history is
// ordered by stream and sequence before it is judged, exactly as a replay orders
// it. Two rows that claim one event identity must agree, and a stream's sequence
// must strictly increase once the order is established.
func ValidateHistory(rows []Record) error {
	if len(rows) > MaxIndexRecords {
		return ErrLimit
	}
	ordered := append([]Record(nil), rows...)
	sort.SliceStable(ordered, func(a, b int) bool {
		if ordered[a].StreamID != ordered[b].StreamID {
			return ordered[a].StreamID < ordered[b].StreamID
		}
		return ordered[a].Sequence < ordered[b].Sequence
	})
	facts := map[string]Fact{}
	lookup := func(kind, id string) (Fact, bool, error) {
		fact, ok := facts[kind+"/"+id]
		return fact, ok, nil
	}
	events := map[string][]byte{}
	last := map[string]int64{}
	for _, row := range ordered {
		wire, err := canonical(row)
		if err != nil {
			return err
		}
		if prior, ok := events[row.EventID]; ok {
			if !bytes.Equal(prior, wire) {
				return conflict("event identity")
			}
			continue
		}
		if row.Sequence <= last[row.StreamID] {
			return conflict("stream sequence")
		}
		last[row.StreamID] = row.Sequence
		events[row.EventID] = wire
		if row.Kind == string(KindCaptureEvent) {
			if err = row.Validate(); err != nil {
				return err
			}
			continue
		}
		if err = Admit(row, lookup); err != nil {
			return err
		}
		fact, err := NewFact(row)
		if err != nil {
			return err
		}
		facts[row.Kind+"/"+row.RecordID] = fact
	}
	return nil
}
