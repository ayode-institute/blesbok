// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package records

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

// IndexMaxEntries and IndexMaxBytes are the hard bounds of one run's derived
// index. Past either, Prepare returns ErrLimit rather than growing: the journal
// stays the complete record of the run, and a gateway that cannot index its own
// derived state must stop rather than silently forget it.
//
// They are VARIABLES only so a test can lower them and drive the live and replay
// paths through the bound end to end. Nothing in the program assigns them, and a
// test that lowers them must restore them: a constant would leave the bound's
// WIRING untestable.
var (
	IndexMaxEntries       = 1 << 20
	IndexMaxBytes   int64 = 1 << 30
)

const (
	indexMaxKeyBytes   = 1024
	indexMaxValueBytes = MaxRecordBytes
	indexMaxBatchBytes = 8 << 20
	indexMaxBatchKeys  = 256
	indexFrameHeader   = 16
)

// Entry is one candidate key and value.
type Entry struct {
	Key   string
	Value []byte
}

// IndexStats reports the bounds a caller can check without reaching inside.
type IndexStats struct {
	Entries int
	Bytes   int64
}

// Index is a run's derived entity index: an append-only value log overlaid by a
// hash table of offsets. Values live on disk and only the offsets are resident,
// so a run's lifetime memory does not scale with the rows it has written, and a
// multi-million-row run keeps a working set bounded by a constant per entity
// rather than by the row size.
//
// It deliberately exposes no iteration. Ordering belongs to the journal, which
// is already in sequence order; deriving order from a hash table would make the
// projection's order an artifact of the index rather than of the evidence.
type Index struct {
	root   *os.Root
	dir    string
	data   *os.File
	info   os.FileInfo
	size   int64
	count  int
	slots  map[uint64][]int64
	closed bool
}

// OpenIndex creates a fresh derived index beneath root. The directory must not
// already exist: a derived index describes exactly the writes this process
// makes, and inheriting one it did not build would make "absent" and "already
// applied" indistinguishable.
func OpenIndex(root *os.Root, name string) (*Index, error) {
	if root == nil || name == "" || filepath.Base(name) != name {
		return nil, invalid("index root")
	}
	if err := root.Mkdir(name, 0700); err != nil {
		return nil, err
	}
	f, err := root.OpenFile(filepath.Join(name, "data"), os.O_CREATE|os.O_EXCL|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return &Index{root: root, dir: name, data: f, info: info, slots: map[uint64][]int64{}}, nil
}

// Stats reports the index's current bounds usage.
func (i *Index) Stats() IndexStats {
	if i == nil {
		return IndexStats{}
	}
	return IndexStats{Entries: i.count, Bytes: i.size}
}

// checkIdentity refuses a log that is no longer the file this index opened. A
// derived index that has been replaced or removed underneath the process cannot
// answer "what did this run already write", and answering "nothing" would admit
// a duplicate identity.
func (i *Index) checkIdentity() error {
	if i.closed {
		return ErrUnavailable
	}
	current, err := os.Lstat(filepath.Join(i.root.Name(), i.dir, "data"))
	if err != nil {
		return err
	}
	if current.Mode()&os.ModeSymlink != 0 || !os.SameFile(i.info, current) {
		return errors.New("derived index identity changed")
	}
	return nil
}

// Get returns the latest committed value for key.
func (i *Index) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := i.checkIdentity(); err != nil {
		return nil, false, err
	}
	if len(key) == 0 || len(key) > indexMaxKeyBytes {
		return nil, false, ErrLimit
	}
	for _, offset := range i.slots[hashKey(key)] {
		k, v, err := i.readFrame(offset)
		if err != nil {
			return nil, false, err
		}
		if k == key {
			return v, true, nil
		}
	}
	return nil, false, nil
}

func (i *Index) readFrame(offset int64) (string, []byte, error) {
	var header [indexFrameHeader]byte
	if _, err := i.data.ReadAt(header[:], offset); err != nil {
		return "", nil, err
	}
	keyLen := int64(binary.BigEndian.Uint32(header[0:4]))
	valLen := int64(binary.BigEndian.Uint32(header[4:8]))
	if keyLen <= 0 || keyLen > indexMaxKeyBytes || valLen < 0 || valLen > indexMaxValueBytes {
		return "", nil, errors.New("derived index frame corrupted")
	}
	body := make([]byte, keyLen+valLen)
	if _, err := i.data.ReadAt(body, offset+indexFrameHeader); err != nil {
		return "", nil, err
	}
	if binary.BigEndian.Uint32(header[8:12]) != crc32.ChecksumIEEE(body) {
		return "", nil, errors.New("derived index frame corrupted")
	}
	return string(body[:keyLen]), body[keyLen:], nil
}

// Update is a prepared set of candidate entries. Nothing it holds is visible to
// another reader until Commit succeeds, and Abort discards it, so a caller can
// reserve derived state before a durable write and abandon it when that write
// fails.
type Update struct {
	index   *Index
	entries []Entry
	done    bool
}

// Prepare validates and stages entries without publishing them.
func (i *Index) Prepare(entries []Entry) (*Update, error) {
	if err := i.checkIdentity(); err != nil {
		return nil, err
	}
	if len(entries) == 0 || len(entries) > indexMaxBatchKeys {
		return nil, ErrLimit
	}
	bytes := 0
	seen := map[string]bool{}
	for _, e := range entries {
		if len(e.Key) == 0 || len(e.Key) > indexMaxKeyBytes || len(e.Value) > indexMaxValueBytes {
			return nil, ErrLimit
		}
		if seen[e.Key] {
			return nil, invalid("duplicate index key")
		}
		seen[e.Key] = true
		bytes += len(e.Key) + len(e.Value) + indexFrameHeader
	}
	if bytes > indexMaxBatchBytes {
		return nil, ErrLimit
	}
	if i.count+len(entries) > IndexMaxEntries {
		return nil, ErrLimit
	}
	staged := make([]Entry, len(entries))
	for n, e := range entries {
		staged[n] = Entry{Key: e.Key, Value: append([]byte(nil), e.Value...)}
	}
	return &Update{index: i, entries: staged}, nil
}

// Commit appends the candidates and publishes them. The write happens before any
// in-memory publication, so a failed write leaves both the log and the table
// exactly as they were.
func (u *Update) Commit() error {
	if u.done {
		return errors.New("index update already settled")
	}
	u.done = true
	i := u.index
	if err := i.checkIdentity(); err != nil {
		return err
	}
	if i.count+len(u.entries) > IndexMaxEntries {
		return ErrLimit
	}
	var frame bytes.Buffer
	offsets := make([]int64, len(u.entries))
	offset := i.size
	for n, e := range u.entries {
		body := append([]byte(e.Key), e.Value...)
		width := int64(indexFrameHeader + len(body))
		if offset+width > IndexMaxBytes {
			return ErrLimit
		}
		var header [indexFrameHeader]byte
		binary.BigEndian.PutUint32(header[0:4], uint32(len(e.Key)))
		binary.BigEndian.PutUint32(header[4:8], uint32(len(e.Value)))
		binary.BigEndian.PutUint32(header[8:12], crc32.ChecksumIEEE(body))
		frame.Write(header[:])
		frame.Write(body)
		offsets[n] = offset
		offset += width
	}
	if _, err := i.data.WriteAt(frame.Bytes(), i.size); err != nil {
		return err
	}
	for n, e := range u.entries {
		hash := hashKey(e.Key)
		i.slots[hash] = append(i.slots[hash], offsets[n])
	}
	i.count += len(u.entries)
	i.size = offset
	return nil
}

// Abort discards the candidates. Candidate state was never published, so there
// is nothing to undo beyond forgetting it.
func (u *Update) Abort() error {
	if u.done {
		return nil
	}
	u.done = true
	u.entries = nil
	return nil
}

// Close releases the log. A closed index answers no further reads.
func (i *Index) Close() error {
	if i.closed {
		return nil
	}
	i.closed = true
	return i.data.Close()
}

func hashKey(key string) uint64 {
	h := fnv.New64a()
	_, _ = io.WriteString(h, key)
	return h.Sum64()
}
