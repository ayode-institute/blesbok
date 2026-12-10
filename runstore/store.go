// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

// Package runstore preserves run evidence before publishing structured views.
package runstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ayode-institute/blesbok/records"
)

const segmentBytes = 4 << 20

// Bound replacement work for small, frequent events as well as large records.
const segmentRecordsLimit = 64

var namePattern = regexp.MustCompile(`^[a-z]+$`)

// ownedTableCollections are the collections published as an OWNED TABLE: one
// run-level Sassaby table whose rows are the records themselves, not
// capture-event references. They exist so a reader can address a field directly
// — `cat '@modelrouter[_last].deadlines.context_budget_fraction'` — which a
// reference cannot support without following a pointer back into the journal.
//
// An owned table is NOT a projection collection: it is exempt from the
// canonical encoding (which accepts only integer JSON numbers) and from the
// decode-on-verify that a collection write performs. Its rows are still written
// to the journal and still indexed in @events with their offset and digest, so
// the raw capture and its integrity chain are unchanged.
var ownedTableCollections = map[string]bool{
	"modelrouter": true,
}

// ownedTableBytesLimit bounds one run's owned-table buffer. The table is a
// diagnostic VIEW; past this bound further rows stay in the journal (where they
// are durable) and the table stops growing, so a long run cannot turn a reading
// aid into unbounded memory or a per-append rewrite that grows quadratically
// . It sits well inside Sassaby's per-file bound.
//
// It is a VARIABLE only so a test can lower it and drive the live projection and
// replay through the bound end to end on a real mount. Nothing in the program
// assigns it, and a test that lowers it must restore it. A constant would make the
// bound's WIRING untestable, and a test of appendOwnedTableRow alone cannot catch
// replay reverting to an unbounded append — which is the defect that was found
var ownedTableBytesLimit = 8 << 20

// ownedTable reports whether collection is published as an owned table.
func ownedTable(collection string) bool { return ownedTableCollections[collection] }

// appendOwnedRow republishes an owned table after one append. It is deliberately
// NON-FATAL: the journal row and its @events capture-event are already committed
// when this runs, so a view that cannot be published is a diagnostic gap to be
// repaired by replay, never a reason to stop the projection and refuse
// lifecycle admission.
func (s *Store) appendOwnedRow(event Event) {
	if s.project == nil {
		return
	}
	if s.ownedRows == nil {
		s.ownedRows = map[string][]byte{}
	}
	if s.ownedTruncated == nil {
		s.ownedTruncated = map[string]bool{}
	}
	kept, err := appendOwnedTableRow(s.ownedRows, event, ownedTableBytesLimit)
	if err != nil {
		fmt.Fprintf(os.Stderr, "blesbok: owned table row not canonicalised: %v\n", err)
		return
	}
	if !kept {
		if !s.ownedTruncated[event.Collection] {
			s.ownedTruncated[event.Collection] = true
			fmt.Fprintf(os.Stderr, "blesbok: owned table %s reached %d bytes; later rows remain in the journal only\n",
				event.Collection, ownedTableBytesLimit)
		}
		return
	}
	if err := s.project(filepath.Join(s.Run, "@"+event.Collection), s.ownedRows[event.Collection]); err != nil {
		fmt.Fprintf(os.Stderr, "blesbok: owned table %s not published: %v\n", event.Collection, err)
	}
}

// appendOwnedTableRow canonicalises one row and appends it to the collection's
// buffer, refusing the append that would push the buffer past limit. It reports
// whether the row was kept, and never treats the bound as an error: the journal
// row is already committed, so the table is a view that stops growing.
//
// BOTH the live projection and replay call this. Replay accumulating without the
// bound would publish a table the live path would have truncated, so a replayed
// digest could never equal the live file.
func appendOwnedTableRow(buffer map[string][]byte, event Event, limit int) (bool, error) {
	canonical, err := canonicalTableRow(event.Data)
	if err != nil {
		return false, err
	}
	existing := buffer[event.Collection]
	if len(existing)+len(canonical)+1 > limit {
		return false, nil
	}
	buffer[event.Collection] = append(existing, append(canonical, '\n')...)
	return true, nil
}

// canonicalTableRow re-encodes a row the way Sassaby stores it: object keys
// sorted lexically, numbers preserved verbatim. An owned table is compared by
// digest on write, and the mount canonicalises what it accepts, so a struct row
// written in field order would read back in a different order and look like a
// mismatch. json.Number keeps the literal (0.8 stays 0.8) instead of round-
// tripping through float64.
func canonicalTableRow(data []byte) ([]byte, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return json.Marshal(value)
}

// Sanitizer must remove secrets without discarding non-secret data.
type Sanitizer func([]byte) ([]byte, error)

// Projector writes a complete collection, replacing it atomically through Sassaby.
type Projector func(relative string, records []byte) error

// Event is one journal row: host and run identity, stream position, collection and the recorded data.
// Unprojected marks a row the journal keeps but the run tree must not receive
// (the agent log). It is additive: a row without the marker is exactly the row
// this build and every earlier build wrote, and replay refuses a marked row it
// cannot classify rather than projecting it.
type Event struct {
	HostID      string          `json:"hostId"`
	Version     int             `json:"version"`
	Router      string          `json:"router"`
	Run         string          `json:"run"`
	Sequence    uint64          `json:"sequence"`
	Time        string          `json:"time"`
	Collection  string          `json:"collection"`
	Data        json.RawMessage `json:"data"`
	Unprojected bool            `json:"unprojected,omitempty"`
	source      *Artifact
	projected   []byte
}

// Artifact names the exact bytes of a raw record: path, offset, length and digest.
type Artifact struct {
	Path   string `json:"path"`
	Offset int64  `json:"offset"`
	Bytes  int    `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// PayloadRange names one byte range of a payload segment file.
type PayloadRange struct {
	File   string `json:"file"`
	Offset int64  `json:"offset"`
	Bytes  int    `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// Payload references a captured payload by its extents, with the aggregate length and digest that verify it.
type Payload struct {
	Version      int            `json:"version,omitempty"`
	Ranges       []PayloadRange `json:"ranges,omitempty"`
	Files        []string       `json:"files"`
	SassabyFiles []string       `json:"sassabyFiles,omitempty"`
	Bytes        int            `json:"bytes"`
	SHA256       string         `json:"sha256"`
	Redacted     bool           `json:"redacted"`
}

// Store is an open run: its raw journal, its checked structured projection and the lock that keeps a
// second process out.
type Store struct {
	hostID            string
	host              string
	Root              string
	Router            string
	Run               string
	Dir               string
	sanitize          Sanitizer
	project           Projector
	eventSink         EventEmitter
	sinkError         error
	mu                sync.Mutex
	seq               uint64
	segment           uint64
	size              int
	lock              *os.File
	failed            error
	projectionError   error
	derivedIndex      *records.Index
	derivedRoot       *os.Root
	rawRoot           *os.Root
	derivedScratch    string
	projectedBytes    int64
	projectionRecords []Event
	projectionBytes   int
	projectionFirst   int64
	// ownedRows accumulates the raw JSONL of each owned table so the run-level
	// file can be republished whole on every append.
	ownedRows      map[string][]byte
	ownedTruncated map[string]bool
	rawRecords     int
	payloadSegment uint64
	payloadSize    int
}

func segmentName(n uint64) string {
	b := make([]byte, 14)
	b[0] = 's'
	for i := 13; i > 0; i-- {
		b[i] = 'a' + byte(n%26)
		n /= 26
	}
	return string(b)
}
func digest(data []byte) string { s := sha256.Sum256(data); return hex.EncodeToString(s[:]) }

// SyncWrite publishes a private file only after syncing its contents and directory.
func SyncWrite(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".pending-")
	if err != nil {
		return err
	}
	temp := f.Name()
	defer os.Remove(temp)
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(temp, path); err != nil {
		return err
	}
	// Only the directory the file was renamed into has a changed entry: the
	// ancestors' entries are untouched by a rename within an existing directory,
	// and syncing each of them turns every published row into several metadata
	// writes.
	return syncDir(filepath.Dir(path))
}
func syncDir(path string) error {
	f, e := os.Open(path)
	if e != nil {
		return e
	}
	defer f.Close()
	return f.Sync()
}
func lockRun(dir string) (*os.File, error) {
	f, e := os.OpenFile(filepath.Join(dir, ".lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if e != nil {
		return nil, e
	}
	if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() {
		f.Close()
		return nil, errors.New("invalid run lock")
	}
	if e = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		f.Close()
		return nil, fmt.Errorf("run is active or being replayed: %w", e)
	}
	return f, nil
}

// runPath captures date and time from one UTC instant; microseconds have fixed width.
func runPath(host, role string, pid int, started time.Time) (string, error) {
	component := regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)
	if !component.MatchString(host) || !component.MatchString(role) || pid <= 0 {
		return "", errors.New("hostname and agent role must use letters, digits, hyphens or underscores, start with a letter or digit, and contain no dots; PID must be positive")
	}
	utc := started.UTC()
	leaf := fmt.Sprintf("%ss%06dZ-%d-%s", utc.Format("150405"), utc.Nanosecond()/1000, pid, role)
	return filepath.Join(host, utc.Format("20060102"), leaf), nil
}

// New opens a run's store under an absolute root, taking the run lock and writing the manifest before any
// event is accepted.
func New(root, router string, sanitize Sanitizer, project Projector) (*Store, error) {
	if !filepath.IsAbs(root) || sanitize == nil {
		return nil, errors.New("absolute state root and sanitizer are required")
	}
	machineID, e := os.ReadFile("/etc/machine-id")
	if e != nil {
		return nil, e
	}
	hostID, e := records.HostID(string(machineID))
	if e != nil {
		return nil, e
	}
	host, e := os.Hostname()
	if e != nil {
		return nil, e
	}
	run, e := runPath(host, router, os.Getpid(), time.Now())
	if e != nil {
		return nil, e
	}
	dir := filepath.Join(root, "raw", run)
	if e = os.MkdirAll(filepath.Dir(dir), 0700); e != nil {
		return nil, e
	}
	if e = os.Mkdir(dir, 0700); e != nil {
		return nil, e
	}
	if e = syncDir(filepath.Dir(dir)); e != nil {
		return nil, e
	}
	lock, e := lockRun(dir)
	if e != nil {
		return nil, e
	}
	if err := SyncWrite(filepath.Join(dir, records.FormatMarker), []byte(records.FormatMarkerContents)); err != nil {
		lock.Close()
		return nil, err
	}
	store := &Store{hostID: hostID, host: host, Root: root, Router: router, Run: run, Dir: dir, sanitize: sanitize, project: project, lock: lock}
	store.rawRoot, e = os.OpenRoot(dir)
	if e != nil {
		lock.Close()
		return nil, e
	}
	if e = store.openDerivedIndex(); e != nil {
		store.rawRoot.Close()
		lock.Close()
		return nil, e
	}
	return store, nil
}

// Close releases the run lock and every open file, and marks the run closed.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lock == nil {
		return nil
	}
	e := errors.Join(s.closeDerivedIndex(), s.rawRoot.Close(), s.lock.Close())
	s.lock = nil
	if s.failed == nil {
		s.failed = errors.New("run is closed")
	}
	return e
}

// Err reports the first failure that stopped the run, if any.
func (s *Store) Err() error { s.mu.Lock(); defer s.mu.Unlock(); return s.failed }

// Host is the machine name this run was created on. Every row carries it so a
// leaf collected from several hosts can name the writer.
func (s *Store) Host() string { return s.host }

// ProjectionError reports a projection failure, which is recorded without stopping raw capture.
func (s *Store) ProjectionError() error { s.mu.Lock(); defer s.mu.Unlock(); return s.projectionError }

// SetEventSink attaches a receiver for the committed journal lines. It is
// optional: with none attached the gateway is exactly as it was, and nothing
// is sent anywhere.
func (s *Store) SetEventSink(emit EventEmitter) { s.mu.Lock(); defer s.mu.Unlock(); s.eventSink = emit }

// SinkError reports the first failure of the event sink, if any. A sink
// failure never stops the run: the raw journal is authoritative and replay
// can deliver the same lines later.
func (s *Store) SinkError() error { s.mu.Lock(); defer s.mu.Unlock(); return s.sinkError }

// Fail records the first cause that stops the run; later causes do not replace it, and the supplied error
// is returned unchanged.
func (s *Store) Fail(err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed == nil {
		s.failed = err
	}
	return err
}

// Record returns success only after the complete redacted event is durable.
// A projection outage is recoverable: all data remains in the raw journal.
func (s *Store) Record(collection string, value any) error {
	if collection == "lifecycle" {
		return errors.New("typed lifecycle requires RecordLifecycle")
	}
	if agentLogCollection(collection) {
		// The four agent-log collections are journaled MARKED and never projected
		// (RecordRaw). A projected row under one of those names would break the
		// {collection} ⟺ {marked} rule replay enforces, so it is refused here.
		return fmt.Errorf("%w: collection %q requires RecordRaw", ErrAgentLogRow, collection)
	}
	data, e := json.Marshal(value)
	if e != nil {
		return s.Fail(e)
	}
	data, e = s.sanitize(data)
	if e != nil {
		return s.Fail(e)
	}
	if !json.Valid(data) {
		return s.Fail(errors.New("redacted event is not JSON"))
	}
	correlation, e := rowCorrelation(collection, data)
	if e != nil {
		return s.Fail(e)
	}
	// Large events are retained in full as payloads, keeping Sassaby files bounded.
	if len(data) > segmentBytes/2 {
		ref, err := s.Payload(data)
		if err != nil {
			return err
		}
		data, _ = json.Marshal(map[string]any{"large_record": ref, "encoding": "json", "correlation": correlation})
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recordLocked(collection, data)
}

// journalEntry is one prepared, not-yet-durable journal row. prepareJournalLocked
// computes everything the append needs and CHANGES NO STORE STATE; only
// commitJournalLocked mutates the store, and only after the bytes are durable.
// The split exists because two kinds of row share the append path and must not
// each grow their own copy of it: a projected row (Record) and a marked,
// unprojected one (RecordRaw).
type journalEntry struct {
	event   Event
	line    []byte
	segment uint64
	offset  int
	count   int
	path    string
}

// prepareJournalLocked is the non-mutating first half of a journal append: every
// identity, name, limit and rotation decision, plus the exact line and its
// recorded extent.
func (s *Store) prepareJournalLocked(collection string, data []byte, unprojected bool) (journalEntry, error) {
	if s.failed != nil {
		return journalEntry{}, s.failed
	}
	if s.lock == nil {
		return journalEntry{}, errors.New("run is closed")
	}
	if err := s.checkRunIdentity(); err != nil {
		s.failed = err
		return journalEntry{}, err
	}
	if !namePattern.MatchString(collection) {
		return journalEntry{}, errors.New("invalid collection name")
	}
	if unprojected && !agentLogCollection(collection) {
		return journalEntry{}, fmt.Errorf("%w: collection %q is not an agent-log collection", ErrAgentLogRow, collection)
	}
	if s.seq >= math.MaxInt64 {
		return journalEntry{}, records.ErrLimit
	}
	event := Event{HostID: s.hostID, Version: 1, Router: s.Router, Run: s.Run, Sequence: s.seq + 1,
		Time: time.Now().UTC().Format(time.RFC3339Nano), Collection: collection, Data: data,
		Unprojected: unprojected}
	line, err := json.Marshal(event)
	if err != nil {
		return journalEntry{}, err
	}
	line = append(line, '\n')
	segment, offset, count := s.segment, s.size, s.rawRecords
	if offset > 0 && (offset+len(line) > segmentBytes || count >= segmentRecordsLimit) {
		segment++
		offset = 0
		count = 0
	}
	path := filepath.Join(s.Dir, "journal", segmentName(segment)+".jsonl")
	event.source = &Artifact{Path: path, Offset: int64(offset), Bytes: len(line), SHA256: digest(line)}
	return journalEntry{event: event, line: line, segment: segment, offset: offset, count: count, path: path}, nil
}

// streamCollections are the rows a running generation produces: one per frame,
// a few hundred bytes each, tens a second. Syncing each one turns every frame
// into a journal transaction and makes the disk write many times the bytes the
// record holds, so they are written through the page cache instead: a reader
// sees them at once, and a machine that loses power loses at most the frames of
// the last instant. Turns, lifecycle, configuration and every record a decision
// rests on keep the synced append.
func syncedCollection(collection string) bool {
	switch collection {
	case "payloads", "streams":
		return false
	}
	return true
}

// commitJournalLocked is the durable second half: the journal directory checks,
// the append-position check, the write, the two syncs — and only then the
// in-memory advance and the record sink. On failure it mutates nothing.
func (s *Store) commitJournalLocked(entry journalEntry) error {
	err := s.rawRoot.Mkdir("journal", 0700)
	if errors.Is(err, os.ErrExist) {
		err = nil
	}
	if err == nil {
		info, e := s.rawRoot.Lstat("journal")
		if e != nil {
			err = e
		} else if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			err = errors.New("journal directory replaced")
		}
	}
	if err == nil {
		var f *os.File
		name := filepath.Join("journal", segmentName(entry.segment)+".jsonl")
		created := false
		f, err = s.rawRoot.OpenFile(name, os.O_CREATE|os.O_APPEND|os.O_WRONLY|syscall.O_EXCL|syscall.O_NOFOLLOW, 0600)
		if os.IsExist(err) {
			created, err = false, nil
			f, err = s.rawRoot.OpenFile(name, os.O_APPEND|os.O_WRONLY|syscall.O_NOFOLLOW, 0600)
		} else if err == nil {
			created = true
		}
		if err == nil {
			info, statErr := f.Stat()
			err = statErr
			if err == nil && (!info.Mode().IsRegular() || info.Size() != int64(entry.offset)) {
				err = errors.New("journal append position changed")
			}
			if err == nil {
				var n int
				n, err = f.Write(entry.line)
				if err == nil && n != len(entry.line) {
					err = io.ErrShortWrite
				}
			}
			if err == nil && syncedCollection(entry.event.Collection) {
				err = f.Sync()
			}
			err = errors.Join(err, f.Close())
		}
		if err == nil && created {
			// The directory entry changed only when this append created the
			// segment; syncing it on every row makes each frame a metadata write.
			err = syncDir(filepath.Dir(entry.path))
		}
		if err == nil {
			err = syncDir(s.Dir)
		}
	}
	if err != nil {
		return err
	}
	s.seq++
	s.segment = entry.segment
	s.size = entry.offset + len(entry.line)
	s.rawRecords = entry.count + 1
	if s.eventSink != nil {
		if sinkErr := s.eventSink(s.Run, s.hostID, entry.line); sinkErr != nil && s.sinkError == nil {
			s.sinkError = sinkErr
			fmt.Fprintf(os.Stderr, "blesbok: record sink is not receiving events: %v\n", sinkErr)
		}
	}
	return nil
}

func (s *Store) recordLocked(collection string, data []byte) error {
	entry, err := s.prepareJournalLocked(collection, data, false)
	if err != nil {
		return err
	}
	event := entry.event
	// A journal-only run (no projector) derives no collection body. The one row
	// that still needs its encoded record is a typed lifecycle row, because it
	// updates the derived admission index; a capture row carries no fact and is
	// left exactly as the journal wrote it.
	needsRow := s.project != nil || collection == "lifecycle"
	if needsRow {
		event.projected, err = projectionRow(event)
		if err != nil {
			return err
		}
	}
	// Reserve derived identities before any raw mutation. Candidate state stays
	// invisible until the raw commit (and any checked projection) succeeds.
	var row records.Record
	var update *records.Update
	if needsRow {
		row, err = records.Decode(event.projected)
		if err != nil {
			return err
		}
		if s.projectionError == nil {
			update, err = s.prepareIndex(row, event.projected)
			if err != nil {
				return err
			}
		}
	}
	if s.project != nil && s.projectedBytes > math.MaxInt64-int64(len(event.projected)+1) {
		return records.ErrLimit
	}
	abort := func(cause error) error {
		if update == nil {
			return cause
		}
		if cleanup := update.Abort(); cleanup != nil {
			s.failed = errors.Join(cause, cleanup)
			return s.failed
		}
		return cause
	}
	if err = s.commitJournalLocked(entry); err != nil {
		s.failed = abort(fmt.Errorf("durable journal failed: %w", err))
		return s.failed
	}
	if s.project != nil {
		s.projectedBytes += int64(len(event.projected) + 1)
		if !records.CollectionFits(len(s.projectionRecords), s.projectionBytes, len(event.projected)) {
			s.projectionRecords = nil
			s.projectionBytes = 0
		}
		if len(s.projectionRecords) == 0 {
			s.projectionFirst = int64(event.Sequence)
		}
		s.projectionRecords = append(s.projectionRecords, Event{Sequence: event.Sequence, Collection: event.Collection, projected: event.projected})
		s.projectionBytes += len(event.projected) + 1
		if s.projectionError == nil {
			relative, pathErr := records.CollectionPath(s.projectionFirst)
			if pathErr != nil {
				err = pathErr
			} else {
				err = projectRecordsForCollection(s.project, filepath.Join(s.Run, filepath.Dir(relative)), s.projectionRecords, collection)
				if err == nil && ownedTable(event.Collection) {
					s.appendOwnedRow(event)
				}
			}
			if err != nil {
				s.projectionError = err
				if cleanup := abort(nil); cleanup != nil {
					return cleanup
				}
				// Raw diagnostics remain appendable. Lifecycle admission separately
				// refuses this sticky publication gap, and derived state stays frozen.
				return nil
			}
		}
	}
	if update == nil {
		return nil
	}
	if err = update.Commit(); err != nil {
		s.failed = fmt.Errorf("derived state adoption failed: %w", err)
		return s.failed
	}
	return nil
}

// Live writes change only the aggregate and the new event's collection. Replay
// selects every collection, including ones missed during a projection outage.
func projectRecordsForCollection(project Projector, base string, events []Event, changed string) error {
	bodies, err := projectionBodies(base, events, changed)
	if err != nil {
		return err
	}
	paths := make([]string, 0, len(bodies))
	for path := range bodies {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	for _, path := range paths {
		if e := project(path, bodies[path]); e != nil {
			return e
		}
	}
	return nil
}

// projectionBodies renders one projection group, keyed by destination-relative
// path. A single function produces both the bodies the live store writes and the
// digests replay expects, so the two can never disagree about what a group
// contains.
func projectionBodies(base string, events []Event, changed string) (map[string][]byte, error) {
	groups := map[string][]byte{}
	for _, event := range events {
		// A marked row is journal evidence with NO projection target: the leaf file
		// is written in-process (RecordRaw's caller), and no run-tree collection and
		// no @events capture row may be derived from it. Its absence here is the
		// exclusion, so it must be stated here rather than at every call site.
		if event.Unprojected {
			continue
		}
		line := event.projected
		if line == nil {
			rendered, e := projectionRow(event)
			if e != nil {
				return nil, e
			}
			line = rendered
		}
		line = append(append([]byte(nil), line...), '\n')
		groups["events"] = append(groups["events"], line...)
		if event.Collection != "events" {
			groups[event.Collection] = append(groups[event.Collection], line...)
		}
	}
	bodies := map[string][]byte{}
	for k, body := range groups {
		if changed != "" && k != "events" && k != changed {
			continue
		}
		if k == "manifest" || k == "instructions" {
			bodies[filepath.Join(filepath.Dir(filepath.Dir(base)), "@"+k)] = body
		}
		bodies[filepath.Join(base, "@"+k)] = body
	}
	return bodies, nil
}

// Payload preserves all redacted bytes; segmentation never truncates content.
func (s *Store) Payload(data []byte) (Payload, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fail := func(e error) error {
		if s.failed == nil {
			s.failed = e
		}
		return e
	}
	if s.failed != nil {
		return Payload{}, s.failed
	}
	if s.lock == nil {
		return Payload{}, errors.New("run is closed")
	}
	clean, e := s.sanitize(data)
	if e != nil {
		return Payload{}, fail(e)
	}
	ref := Payload{Version: 2, Bytes: len(clean), SHA256: digest(clean), Redacted: !bytes.Equal(data, clean)}
	for offset := 0; offset < len(clean) || len(ref.Ranges) == 0; {
		if s.payloadSize == segmentBytes {
			s.payloadSegment++
			s.payloadSize = 0
		}
		end := offset + segmentBytes - s.payloadSize
		if end > len(clean) {
			end = len(clean)
		}
		name := filepath.Join("payload", "psegments", segmentName(s.payloadSegment)+".bin")
		path := filepath.Join(s.Dir, name)
		if e = os.MkdirAll(filepath.Dir(path), 0700); e != nil {
			return ref, fail(e)
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND|syscall.O_NOFOLLOW, 0600)
		if err != nil {
			return ref, fail(err)
		}
		info, err := f.Stat()
		if err == nil && info.Size() != int64(s.payloadSize) {
			err = errors.New("payload append position changed")
		}
		if err == nil {
			var n int
			n, err = f.Write(clean[offset:end])
			if err == nil && n != end-offset {
				err = io.ErrShortWrite
			}
		}
		if err == nil {
			err = f.Sync()
		}
		ce := f.Close()
		if err == nil {
			err = ce
		}
		if err == nil {
			err = syncDir(filepath.Dir(path))
		}
		if err == nil {
			err = syncDir(filepath.Join(s.Dir, "payload"))
		}
		if err == nil {
			err = syncDir(s.Dir)
		}
		if err != nil {
			return ref, fail(err)
		}
		ref.Files = append(ref.Files, name)
		ref.Ranges = append(ref.Ranges, PayloadRange{File: name, Offset: int64(s.payloadSize), Bytes: end - offset, SHA256: digest(clean[offset:end])})
		s.payloadSize += end - offset
		offset = end
		if offset == len(clean) {
			break
		}
	}

	return ref, nil
}

// SassabyProjector refuses ordinary directories, preventing accidental writes
// beneath an unmounted mountpoint. It never writes the backing store directly.
func SassabyProjector(mount string) Projector {
	destination := SassabyReplayDestination(mount)
	return destination.Write
}
func unescapeMount(s string) string {
	return strings.NewReplacer(`\040`, " ", `\011`, "\t", `\134`, `\`).Replace(s)
}

// validatePayloads checks every structured payload descriptor before publishing
// replayed evidence. Large JSON records are checked recursively as well.
func validatePayloads(dir string, data json.RawMessage) error {
	return visitPayloads(dir, data, nil)
}

func visitPayloads(dir string, data json.RawMessage, accept func(Payload) error) error {
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return err
	}
	dir, err = filepath.Abs(resolved)
	if err != nil {
		return err
	}
	var value any
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	var visit func(any) error
	visit = func(value any) error {
		switch v := value.(type) {
		case []any:
			for _, child := range v {
				if err := visit(child); err != nil {
					return err
				}
			}
		case map[string]any:
			for key, child := range v {
				if key != "payload" && key != "large_record" {
					if err := visit(child); err != nil {
						return err
					}
					continue
				}
				object, ok := child.(map[string]any)
				if !ok {
					if key == "payload" {
						continue
					}
					return errors.New("invalid payload descriptor")
				}
				if _, ok := object["files"]; !ok {
					_, hasHash := object["sha256"]
					_, hasBytes := object["bytes"]
					if key == "payload" && !hasHash && !hasBytes {
						if err := visit(child); err != nil {
							return err
						}
						continue
					}
					return errors.New("payload descriptor has no files")
				}
				raw, _ := json.Marshal(object)
				var ref Payload
				if err := json.Unmarshal(raw, &ref); err != nil {
					return err
				}
				content, err := ReadPayload(dir, ref)
				if err != nil {
					return err
				}

				if accept != nil {
					if err := accept(ref); err != nil {
						return err
					}
				}
				if key == "large_record" {
					if err := visitPayloads(dir, content, accept); err != nil {
						return err
					}
				}
			}
		}
		return nil
	}
	return visit(value)
}
