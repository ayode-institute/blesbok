// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"syscall"
	"time"

	"github.com/ayode-institute/blesbok/records"
)

// ReplayDestination supplies checked, complete destination observation.
// Inventory must enumerate every existing projection in the run, including
// unexpected ones; Read returns validated application JSONL without the mount's
// metadata trailer. Implementations must refuse changed mount/parent/file
// identities.
type ReplayDestination interface {
	Inventory(run string, visit func(relative string) error) error
	Read(relative string) ([]byte, error)
	Write(relative string, application []byte) error
}

// Replay validates the complete raw history and every existing destination
// before repairing missing collections. Conflicting or extra data is never
// overwritten. A write-only sink cannot establish verified recovery.
func Replay(dir string, destination ReplayDestination) error {
	if destination == nil {
		return errors.New("checked replay destination required")
	}
	return ReplayContext(context.Background(), dir, destination)
}

// ReplayContext is Replay with cancellation checked throughout bounded replay
// and before every destination operation. Cancellation never clears a failure.
func ReplayContext(ctx context.Context, dir string, destination ReplayDestination) error {
	if ctx == nil || destination == nil {
		return errors.New("context and checked destination required")
	}
	return replay(ctx, dir, destination, nil)
}

// ReplayToUnverifiedSink validates the raw journal and exports its projections to
// a write-only sink. Success says nothing about existing destination completeness
// or integrity. It is not recovery and cannot clear a failed lifecycle handle.
func ReplayToUnverifiedSink(dir string, sink Projector) error {
	if sink == nil {
		return errors.New("export sink required")
	}
	return replay(context.Background(), dir, nil, sink)
}

// replay walks the journal twice: once to validate every line and every derived
// rule, and once to publish. The first pass is what makes a checked repair safe —
// nothing is written until the whole history and the whole destination agree —
// and the second pass is how the projection is produced without holding it in
// memory. Reading the journal twice is cheaper than an external sort and cannot
// disagree with itself: the journal is immutable while the run is locked.
func replay(ctx context.Context, dir string, destination ReplayDestination, sink Projector) (err error) {
	if e := ctx.Err(); e != nil {
		return e
	}
	absolute, e := filepath.Abs(dir)
	if e != nil {
		return e
	}
	resolved, e := filepath.EvalSymlinks(absolute)
	if e != nil {
		return e
	}
	if resolved != absolute {
		return errors.New("replay root symlink refused")
	}
	dir = absolute
	runInfo, e := os.Stat(dir)
	if e != nil {
		return e
	}
	checkRoot := func() error {
		resolved, e := filepath.EvalSymlinks(dir)
		if e != nil {
			return e
		}
		current, e := os.Stat(dir)
		if e != nil {
			return e
		}
		if resolved != dir || !os.SameFile(runInfo, current) {
			return errors.New("raw run identity changed during replay")
		}
		return nil
	}
	if e = requireProjectionFormat(dir); e != nil {
		return e
	}
	lock, e := lockRun(dir)
	if e != nil {
		return e
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	router, run, e := replayRun(dir)
	if e != nil {
		return e
	}
	scratch, e := os.MkdirTemp(dir, ".replay-")
	if e != nil {
		return e
	}
	defer func() {
		if e := checkRoot(); e != nil {
			err = errors.Join(err, e)
			return
		}
		err = errors.Join(err, os.RemoveAll(scratch), syncDir(dir))
	}()
	root, e := os.OpenRoot(scratch)
	if e != nil {
		return e
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	facts, e := records.OpenIndex(root, "facts")
	if e != nil {
		return e
	}
	defer func() { err = errors.Join(err, facts.Close()) }()
	journalPath := filepath.Join(dir, "journal")
	journalInfo, e := os.Lstat(journalPath)
	if e != nil {
		return e
	}
	if !journalInfo.IsDir() || journalInfo.Mode()&os.ModeSymlink != 0 {
		return errors.New("journal directory symlink refused")
	}
	checkSources := func() error {
		if e := checkRoot(); e != nil {
			return e
		}
		current, e := os.Lstat(journalPath)
		if e != nil {
			return e
		}
		if current.Mode()&os.ModeSymlink != 0 || !os.SameFile(journalInfo, current) {
			return errors.New("raw journal identity changed during replay")
		}
		return nil
	}
	segments, e := journalSegments(journalPath)
	if e != nil {
		return e
	}

	// Pass one: validate every row and every rule, and learn exactly what the
	// destination must contain.
	expected := map[string]string{}
	owned := map[string][]byte{}
	ownedTruncated := map[string]bool{}
	lookup := func(kind, id string) (records.Fact, bool, error) {
		wire, ok, err := facts.Get(ctx, "latest/"+kind+"/"+id)
		if err != nil || !ok {
			return records.Fact{}, false, err
		}
		var fact records.Fact
		if err = json.Unmarshal(wire, &fact); err != nil {
			return records.Fact{}, false, errors.New("derived index fact is unreadable")
		}
		return fact, true, nil
	}
	seenEvents := 0
	collector := &groupCollector{run: run, expected: expected}
	e = visitJournal(ctx, dir, journalPath, segments, router, run, checkSources, func(event Event) error {
		// A marked row keeps its place in the contiguous sequence, its run identity,
		// its version and its payload walk (all done by readReplaySegment), and
		// contributes NOTHING to the run tree: it is not a records.Record, so it has
		// no capture row to validate and no collection to project into. Skipping it
		// here is what keeps replay from failing on (or publishing) the agent log.
		if event.Unprojected {
			seenEvents++
			return nil
		}
		row, projectionErr := projectionRow(event)
		if projectionErr != nil {
			return projectionErr
		}
		if event.Collection == "lifecycle" {
			record, decodeErr := records.Decode(row)
			if decodeErr != nil {
				return decodeErr
			}
			if admitErr := records.Admit(record, lookup); admitErr != nil {
				return admitErr
			}
			fact, factErr := records.NewFact(record)
			if factErr != nil {
				return factErr
			}
			stored, marshalErr := json.Marshal(fact)
			if marshalErr != nil {
				return marshalErr
			}
			update, prepareErr := facts.Prepare([]records.Entry{{Key: "latest/" + record.Kind + "/" + record.RecordID, Value: stored}})
			if prepareErr != nil {
				return prepareErr
			}
			if commitErr := update.Commit(); commitErr != nil {
				return commitErr
			}
		}
		if ownedTable(event.Collection) {
			// The SAME bound the live projection applies: replay accumulating
			// without it would publish a table the live path truncated, so the
			// replayed digest could never equal the live file.
			kept, canonErr := appendOwnedTableRow(owned, event, ownedTableBytesLimit)
			if canonErr != nil {
				return canonErr
			}
			if !kept && !ownedTruncated[event.Collection] {
				ownedTruncated[event.Collection] = true
				fmt.Fprintf(os.Stderr, "blesbok: owned table %s reached %d bytes during replay; later rows remain in the journal only\n",
					event.Collection, ownedTableBytesLimit)
			}
		}
		seenEvents++
		return collector.add(event.Sequence, event.Collection, row)
	})
	if e != nil {
		return e
	}
	if e = collector.flush(); e != nil {
		return e
	}
	if seenEvents == 0 {
		return errors.New("run has no journal records")
	}
	if destination != nil {
		// Inventory and content comparison finish before the first repair write.
		if e = destination.Inventory(run, func(path string) error {
			if e := ctx.Err(); e != nil {
				return e
			}
			// An owned table has its own repair pass below: it is republished from
			// the journal rows, so a stale file is expected to differ here. An owned
			// table the journal cannot derive is an EXTRA projection and is refused
			// before any repair.
			if ownedTablePath(path) {
				if _, derivable := owned[ownedTableCollection(path)]; !derivable {
					return errors.New("unexpected owned table")
				}
				return nil
			}
			want, ok := expected[path]
			if !ok {
				return errors.New("unexpected projection")
			}
			wire, e := destination.Read(path)
			if e != nil {
				return e
			}
			if digest(wire) != want {
				return errors.New("conflicting projection")
			}
			return nil
		}); e != nil {
			return e
		}
	}

	// Pass two: publish. Every group is rebuilt from the journal, so what is
	// written is derived from the evidence rather than from an in-memory copy of
	// it, and a group that already matches is left untouched.
	publish := func(path string, body []byte) error {
		if e := checkSources(); e != nil {
			return e
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if destination == nil {
			return sink(path, body)
		}
		current, readErr := destination.Read(path)
		if readErr == nil {
			if digest(current) != digest(body) {
				return errors.New("projection changed during replay")
			}
			return checkSources()
		}
		if !errors.Is(readErr, os.ErrNotExist) {
			return readErr
		}
		if e = destination.Write(path, body); e != nil {
			return e
		}
		checked, e := destination.Read(path)
		if e != nil {
			return e
		}
		if digest(checked) != digest(body) {
			return errors.New("repaired projection readback mismatch")
		}
		return checkSources()
	}
	// An owned table is written from the rows seen in the journal, not through the
	// group stream, and it is the ONE artifact replay repairs in place: its content
	// is derived entirely from those rows, so a table that differs is stale rather
	// than conflicting. REACHABILITY IS PART OF THE CONTRACT: this loop must stay
	// outside every early exit above, because a checked replay is the only kind
	// that repairs anything.
	for collection, data := range owned {
		if e = repairOwned(filepath.Join(run, "@"+collection), data, destination, sink); e != nil {
			return e
		}
	}
	emitter := &groupCollector{run: run, publish: publish}
	if e = visitJournal(ctx, dir, journalPath, segments, router, run, checkSources, func(event Event) error {
		if event.Unprojected {
			return nil
		}
		row, projectionErr := projectionRow(event)
		if projectionErr != nil {
			return projectionErr
		}
		return emitter.add(event.Sequence, event.Collection, row)
	}); e != nil {
		return e
	}
	return emitter.flush()
}

// repairOwned republishes one owned table. A checked destination is repaired when
// the file differs from what the journal derives, and a write-only sink simply
// receives it. A readback mismatch is an error: a repair that cannot be observed
// has not happened.
func repairOwned(path string, data []byte, destination ReplayDestination, sink Projector) error {
	if destination == nil {
		return sink(path, data)
	}
	current, err := destination.Read(path)
	if err == nil && digest(current) == digest(data) {
		return nil
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err = destination.Write(path, data); err != nil {
		return err
	}
	checked, err := destination.Read(path)
	if err != nil {
		return err
	}
	if digest(checked) != digest(data) {
		return errors.New("repaired owned table readback mismatch")
	}
	return nil
}

// journalSegments lists the journal's segments in order and refuses a gap: a
// missing segment is a missing range of evidence, and replay must not present
// the remainder as a complete history.
func journalSegments(journalPath string) ([]string, error) {
	f, err := os.OpenFile(journalPath, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var names []string
	for {
		entries, readErr := f.ReadDir(64)
		for _, entry := range entries {
			if !regexp.MustCompile(`^s[a-z]{13}\.jsonl$`).MatchString(entry.Name()) || !entry.Type().IsRegular() {
				return nil, errors.New("invalid journal entry")
			}
			names = append(names, entry.Name())
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, readErr
		}
	}
	sort.Strings(names)
	for n, name := range names {
		if name != segmentName(uint64(n))+".jsonl" {
			return nil, errors.New("journal segment gap")
		}
	}
	return names, nil
}

// visitJournal reads the journal in segment and record order and hands each
// validated event to visit.
func visitJournal(ctx context.Context, dir, journalPath string, segments []string, router, run string, checkSources func() error, visit func(Event) error) error {
	var sequence uint64
	var hostID string
	for _, name := range segments {
		if e := checkSources(); e != nil {
			return e
		}
		if e := ctx.Err(); e != nil {
			return e
		}
		if e := readReplaySegment(dir, filepath.Join(journalPath, name), router, run, &sequence, &hostID, visit); e != nil {
			return e
		}
	}
	return nil
}

// groupCollector groups consecutive rows into collections using the same limits
// the live projection applies, so a replayed file is byte-identical to the one
// the live path wrote.
type groupCollector struct {
	run      string
	expected map[string]string
	publish  func(path string, body []byte) error
	first    int64
	rows     []Event
	bytes    int
}

func (c *groupCollector) add(sequence uint64, collection string, row []byte) error {
	if !records.CollectionFits(len(c.rows), c.bytes, len(row)) {
		if err := c.flush(); err != nil {
			return err
		}
	}
	if len(c.rows) == 0 {
		c.first = int64(sequence)
	}
	c.rows = append(c.rows, Event{Sequence: sequence, Collection: collection, projected: append([]byte(nil), row...)})
	c.bytes += len(row) + 1
	return nil
}

func (c *groupCollector) flush() error {
	if len(c.rows) == 0 {
		return nil
	}
	relative, err := records.CollectionPath(c.first)
	if err != nil {
		return err
	}
	base := filepath.Join(c.run, filepath.Dir(relative))
	bodies, err := projectionBodies(base, c.rows, "")
	if err != nil {
		return err
	}
	paths := make([]string, 0, len(bodies))
	for path := range bodies {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	for _, path := range paths {
		if c.expected != nil {
			c.expected[path] = digest(bodies[path])
		}
		if c.publish != nil {
			if err := c.publish(path, bodies[path]); err != nil {
				return err
			}
		}
	}
	c.rows = nil
	c.bytes = 0
	return nil
}

func replayRun(dir string) (string, string, error) {
	leaf := filepath.Base(dir)
	date := filepath.Base(filepath.Dir(dir))
	host := filepath.Base(filepath.Dir(filepath.Dir(dir)))
	match := regexp.MustCompile(`^([0-9]{6})s([0-9]{6})Z-([1-9][0-9]*)-([A-Za-z0-9][A-Za-z0-9_-]*)$`).FindStringSubmatch(leaf)
	if match == nil {
		return "", "", errors.New("invalid run path")
	}
	if _, e := time.Parse("20060102/150405", date+"/"+match[1]); e != nil {
		return "", "", errors.New("invalid run date/time")
	}
	if !regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`).MatchString(host) {
		return "", "", errors.New("invalid host name")
	}
	return match[4], filepath.Join(host, date, leaf), nil
}

func readReplaySegment(dir, path, router, run string, sequence *uint64, hostID *string, visit func(Event) error) (err error) {
	canonical, e := filepath.EvalSymlinks(path)
	if e != nil {
		return e
	}
	if canonical != path {
		return errors.New("journal parent symlink refused")
	}
	f, e := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if e != nil {
		return e
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	before, e := f.Stat()
	if e != nil {
		return e
	}
	if !before.Mode().IsRegular() || before.Size() > segmentBytes {
		return errors.New("invalid journal segment")
	}
	reader := bufio.NewReaderSize(f, 64<<10)
	var offset int64
	count := 0
	for {
		// ReadSlice fragments cap allocation even for a corrupt unterminated line.
		var line []byte
		for {
			part, readErr := reader.ReadSlice('\n')
			if len(line)+len(part) > segmentBytes {
				return errors.New("journal record exceeds bound")
			}
			line = append(line, part...)
			if readErr == bufio.ErrBufferFull {
				continue
			}
			if readErr == io.EOF && len(line) == 0 {
				break
			}
			if readErr != nil {
				return fmt.Errorf("incomplete/corrupt journal: %w", readErr)
			}
			break
		}
		if len(line) == 0 {
			break
		}
		count++
		if count > segmentRecordsLimit {
			return errors.New("journal segment row bound")
		}
		var event Event
		if e = json.Unmarshal(line, &event); e != nil {
			return e
		}
		canonicalLine, e := json.Marshal(event)
		if e != nil {
			return e
		}
		canonicalLine = append(canonicalLine, '\n')
		if !bytes.Equal(line, canonicalLine) {
			return errors.New("noncanonical journal envelope")
		}
		if *hostID == "" {
			*hostID = event.HostID
		}
		if event.HostID == "" || event.HostID != *hostID {
			return errors.New("journal host identity changed")
		}
		if *sequence >= math.MaxInt64 {
			return records.ErrLimit
		}
		*sequence++
		if event.Version != 1 || event.Sequence != *sequence || event.Router != router || event.Run != run || !namePattern.MatchString(event.Collection) {
			return errors.New("journal identity or sequence mismatch")
		}
		event.source = &Artifact{Path: path, Offset: offset, Bytes: len(line), SHA256: digest(line)}
		offset += int64(len(line))
		if e = validatePayloads(dir, event.Data); e != nil {
			return e
		}
		if event.Collection == "lifecycle" {
			record, decodeErr := records.Decode(event.Data)
			if decodeErr != nil {
				return decodeErr
			}
			if record.StreamID != runStream(event.Run) || record.Sequence != int64(event.Sequence) ||
				record.EventID != fmt.Sprintf("%s-%d", record.StreamID, record.Sequence) {
				return errors.New("lifecycle journal sequence mismatch")
			}
		} else if event.Unprojected {
			if !agentLogCollection(event.Collection) {
				// The marker is only meaningful for the agent log's own four
				// collections. A marked row anywhere else would be a row the run tree
				// silently lost, so it is refused rather than skipped.
				return errors.New("unprojected row outside the agent log")
			}
			// A marked row is deliberately not a records.Record: it carries the leaf
			// payload (counters, ids, state), so there is no capture-row identity to
			// derive from it. Its sequence contiguity, run identity, version and
			// payload walk are all validated above and below, exactly as for any other
			// row, so the exclusion is of the DERIVED identity only.
		} else {
			if agentLogCollection(event.Collection) {
				// The exclusion is structural, not incidental: the four agent-log
				// collections are journaled marked and nothing else may be, so a marked
				// row that lost its marker is REFUSED here instead of being quietly
				// projected into the run tree. F11's mutation test drives exactly this.
				return errors.New("agent-log collection row is not marked unprojected")
			}
			// A capture row's identity is derived from the line it points at, so a
			// journal whose sequence moved underneath it cannot produce one.
			row, buildErr := captureRow(event)
			if buildErr != nil {
				return buildErr
			}
			record, decodeErr := records.Decode(row)
			if decodeErr != nil {
				return decodeErr
			}
			if record.Sequence != int64(event.Sequence) {
				return errors.New("capture journal sequence mismatch")
			}
		}
		if e = visit(event); e != nil {
			return e
		}
	}
	if count == 0 {
		return errors.New("empty journal segment")
	}
	after, e := f.Stat()
	if e != nil {
		return e
	}
	current, pathErr := os.Lstat(path)
	if pathErr != nil {
		return pathErr
	}
	beforeStat, beforeOK := before.Sys().(*syscall.Stat_t)
	afterStat, afterOK := after.Sys().(*syscall.Stat_t)
	if !beforeOK || !afterOK || beforeStat.Ctim != afterStat.Ctim || !os.SameFile(after, current) {
		return errors.New("journal identity changed during replay")
	}
	if !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) || offset != before.Size() {
		return errors.New("journal changed during replay")
	}
	return nil
}
