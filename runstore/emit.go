// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"encoding/json"
	"fmt"
)

// EventStreamVersion is the version of blesbok's OWN record stream: the journal
// rows this gateway committed, unmodified. Nothing in it names another project —
// a receiver learns what a row means from the collection it carries, and the
// interpretation belongs to whoever consumes it.
const EventStreamVersion = 1

// EventBatch is one posting of the event stream: the run identity and the
// exact journal line, with a digest so a receiver can verify it.
//
// A line MAY carry the optional top-level member "unprojected":true — an
// agent-log row. Such a row has NO projection target: nothing in it addresses a
// collection file (no <run>/<collection>, no <leaf>/@<collection>), and a
// receiver must not write or project a path from one. Its `data` is the leaf
// payload (counters, ids, state), never a projection row. The only path-shaped
// members a marked line may carry are the declared `leaf` and `sassabyRoot` of an
// `@session` ready row, which state where THIS gateway wrote the leaf and are not
// projection targets.
//
// The change is additive and the envelope version stays 1: a receiver must not
// reject a line for an unknown top-level member, and keeps keying a row's meaning
// on `collection` + `data`. Nothing about posting, retry, `bytes` or `sha256`
// changes, and `sequence` stays contiguous across marked and unmarked rows.
type EventBatch struct {
	Version int    `json:"version"`
	Run     string `json:"run"`
	HostID  string `json:"hostId"`
	Events  string `json:"events"`
	Bytes   int    `json:"bytes"`
	SHA256  string `json:"sha256"`
}

// EventEmitter delivers one committed journal line. run and hostID identify the
// run the line belongs to; the line itself is blesbok's own record.
type EventEmitter func(run, hostID string, line []byte) error

// SinkEventEmitter posts every committed journal line to the configured sink.
// It returns the configuration error immediately rather than on the first
// request: a sink that silently never fires is a run whose evidence quietly
// stops arriving.
func SinkEventEmitter(config SinkConfig) (EventEmitter, error) {
	post, endpoint, err := newPoster(config)
	if err != nil {
		return nil, err
	}
	return func(run, hostID string, line []byte) error {
		encoded, e := json.Marshal(EventBatch{
			Version: EventStreamVersion,
			Run:     run,
			HostID:  hostID,
			Events:  string(line),
			Bytes:   len(line),
			SHA256:  sha256Hex(line),
		})
		if e != nil {
			return fmt.Errorf("record sink %s encode: %w", endpoint, e)
		}
		return post(encoded)
	}, nil
}
