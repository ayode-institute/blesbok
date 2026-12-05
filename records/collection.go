// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package records

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
)

// ProjectionVersion is the on-disk projection format this build writes and
// reads. It is recorded in the run's marker file, which is compared byte for
// byte, so a capture written under another format is refused rather than
// misread. It is bumped only when the encoding of a projected row changes.
const ProjectionVersion = 1

// FormatMarker names the per-run file that states which projection format the
// run was captured under.
const FormatMarker = "projection-format.json"

// FormatMarkerContents is the exact marker this build accepts.
const FormatMarkerContents = `{"schemaVersion":1,"owner":"blesbok","projectionVersion":1}` + "\n"

// ProjectionRoot is the directory, under a run, that holds projected
// collections. It names the artifact — a projection — rather than the module a
// previous build happened to use.
const ProjectionRoot = "projection-v1"

// CollectionFits reports whether one more record of nextRecordBytes still fits
// in a collection already holding records rows and bytesSoFar bytes. The reserve
// is the space the mount needs for its metadata trailer.
func CollectionFits(records, bytesSoFar, nextRecordBytes int) bool {
	return records >= 0 && bytesSoFar >= 0 &&
		records < CollectionRecords && nextRecordBytes >= 0 && nextRecordBytes <= MaxRecordBytes &&
		bytesSoFar <= CollectionBytes-collectionReserve-nextRecordBytes-1
}

// CollectionPath is the collection file whose first row is firstSequence. Group
// names are the absolute journal sequence at which the group starts, so a group
// name alone locates its rows in the journal.
func CollectionPath(firstSequence int64) (string, error) {
	if firstSequence < 1 {
		return "", invalid("first sequence")
	}
	return filepath.Join(ProjectionRoot, "s"+pad20(firstSequence), "@events"), nil
}

func pad20(n int64) string {
	s := strconv.FormatInt(n, 10)
	for len(s) < 20 {
		s = "0" + s
	}
	return s
}

// ReadCollection validates one complete bounded collection file and yields each
// row only after the whole file has been validated. It verifies the mount's
// metadata trailer, which is the only record of what the mount accepted, and it
// re-checks the file's identity after reading so a swap during the read cannot
// pass a row from a different file as this one's.
func ReadCollection(ctx context.Context, path string, add func(row []byte) error) (err error) {
	if add == nil || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return invalid("collection reader")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	canonicalPath, err := filepath.EvalSymlinks(path)
	if err != nil {
		return err
	}
	if canonicalPath != path {
		return invalid("collection path symlink")
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	before, err := f.Stat()
	if err != nil || !before.Mode().IsRegular() {
		return invalid("collection file")
	}
	b, err := io.ReadAll(io.LimitReader(f, CollectionBytes+1))
	if err != nil {
		return err
	}
	if len(b) == 0 || len(b) > CollectionBytes || b[len(b)-1] != '\n' {
		return ErrLimit
	}
	after, err := f.Stat()
	current, pathErr := os.Lstat(path)
	if err != nil || pathErr != nil || !os.SameFile(before, after) || !os.SameFile(after, current) ||
		!current.Mode().IsRegular() || before.Size() != after.Size() || before.ModTime() != after.ModTime() {
		return invalid("collection identity changed")
	}
	a, aok := before.Sys().(*syscall.Stat_t)
	z, zok := after.Sys().(*syscall.Stat_t)
	if !aok || !zok || a.Ctim != z.Ctim {
		return invalid("collection identity changed")
	}
	lines := bytes.Split(b[:len(b)-1], []byte{'\n'})
	if len(lines) > CollectionRecords+1 {
		return ErrLimit
	}
	metaLine := lines[len(lines)-1]
	if len(metaLine)+1 > collectionReserve {
		return ErrLimit
	}
	dataBytes := len(b) - len(metaLine) - 1
	sum := sha256.Sum256(b[:dataBytes])
	if !bytes.Equal(metaLine, []byte(`{"_metadata":{"fileVersion":"`+hex.EncodeToString(sum[:])+`"}}`)) {
		return invalid("collection metadata")
	}
	rows := lines[:len(lines)-1]
	size := 0
	for n, line := range rows {
		if err = ctx.Err(); err != nil {
			return err
		}
		if !CollectionFits(n, size, len(line)) {
			return ErrLimit
		}
		size += len(line) + 1
		if _, err = Decode(line); err != nil {
			return err
		}
	}
	for _, line := range rows {
		if err = ctx.Err(); err != nil {
			return err
		}
		row := make([]byte, len(line))
		copy(row, line)
		if err = add(row); err != nil {
			return err
		}
	}
	final, err := f.Stat()
	finalPath, pathErr := os.Lstat(path)
	if err != nil || pathErr != nil || !os.SameFile(before, finalPath) || !os.SameFile(before, final) || before.Size() != final.Size() || before.ModTime() != final.ModTime() {
		return invalid("collection identity changed")
	}
	end, ok := final.Sys().(*syscall.Stat_t)
	if !ok || a.Ctim != end.Ctim {
		return invalid("collection identity changed")
	}
	return nil
}
