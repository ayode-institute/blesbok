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
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"

	"github.com/ayode-institute/blesbok/records"
)

const fuseSuperMagic = 0x65735546

type sassabyDestination struct {
	mount      string
	mu         sync.Mutex
	identity   os.FileInfo
	filesystem syscall.Fsid
	run        string
	parents    map[string]os.FileInfo
}

// SassabyReplayDestination observes only the validated FUSE namespace of a
// Sassaby mount, never its backing directory. It pins the mount identity on first
// use and re-checks it around every read and write. The mount-identity and
// read-after-write checks are the security of the destination, not an artifact of
// the row format, so they survive every change to the schema.
func SassabyReplayDestination(mount string) ReplayDestination {
	return &sassabyDestination{mount: mount}
}

// ownedTablePath reports whether a destination-relative path names an owned
// table. Those files are plain JSONL whose rows are application records, so they
// are written and read back as raw bytes: passing them through the collection
// reader would decode each row as a record and refuse it.
func ownedTablePath(relative string) bool {
	// Scoped to the RUN-LEVEL table. A sharded projection collection can share the
	// basename (<projection>/<shard>/@modelrouter), and exempting that one would
	// disable the decode-on-verify the collection contract depends on — the
	// exemption would silently weaken verification for the very rows it is meant
	// to leave alone.
	for _, component := range strings.Split(filepath.ToSlash(relative), "/") {
		if component == records.ProjectionRoot {
			return false
		}
	}
	base := filepath.Base(relative)
	return strings.HasPrefix(base, "@") && ownedTable(strings.TrimPrefix(base, "@"))
}

// ownedTableCollection names the collection an owned-table path belongs to, so a
// caller can ask whether the journal can derive that table at all.
func ownedTableCollection(relative string) string {
	return strings.TrimPrefix(filepath.Base(relative), "@")
}

// mountedSassaby reports the mount's statfs and stat when path is a live Sassaby
// FUSE mount, and says WHY it is not one otherwise. One implementation answers
// "am I writing through Sassaby", so the projection destination, the agent-log
// append and any caller that has to choose mount semantics cannot disagree.
func mountedSassaby(mount string) (syscall.Statfs_t, os.FileInfo, error) {
	canonical, err := filepath.EvalSymlinks(mount)
	if err != nil || canonical != mount {
		return syscall.Statfs_t{}, nil, errors.New("Sassaby mount symlink refused")
	}
	var fs syscall.Statfs_t
	if err = syscall.Statfs(mount, &fs); err != nil {
		return fs, nil, err
	}
	if uint64(fs.Type) != fuseSuperMagic {
		return fs, nil, errors.New("Sassaby path is not mounted FUSE")
	}
	info, err := os.Stat(mount)
	if err != nil {
		return fs, nil, err
	}
	mountInfo, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return fs, nil, err
	}
	found := false
	for _, line := range strings.Split(string(mountInfo), "\n") {
		parts := strings.Split(line, " - ")
		if len(parts) != 2 {
			continue
		}
		left, right := strings.Fields(parts[0]), strings.Fields(parts[1])
		if len(left) > 4 && len(right) > 1 && unescapeMount(left[4]) == mount && (strings.Contains(right[0], "sassaby") || right[1] == "sassaby") {
			found = true
		}
	}
	if !found {
		return fs, nil, errors.New("mount is not identified as Sassaby")
	}
	return fs, info, nil
}

func (d *sassabyDestination) check(relative string) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !filepath.IsAbs(d.mount) || filepath.Clean(d.mount) != d.mount {
		return "", errors.New("Sassaby mount must be clean and absolute")
	}
	if relative == "" || filepath.IsAbs(relative) || filepath.Clean(relative) != relative || relative == ".." || strings.HasPrefix(relative, "../") {
		return "", errors.New("invalid projection path")
	}
	fs, info, err := mountedSassaby(d.mount)
	if err != nil {
		return "", err
	}
	if d.identity == nil {
		d.identity = info
		d.filesystem = fs.Fsid
	} else if !os.SameFile(d.identity, info) || d.filesystem != fs.Fsid {
		return "", errors.New("Sassaby mount identity changed")
	}
	parts := strings.Split(relative, string(filepath.Separator))
	if len(parts) < 3 {
		return "", errors.New("projection path lacks owned run")
	}
	run := filepath.Join(parts[:3]...)
	if d.run == "" {
		d.run = run
		d.parents = map[string]os.FileInfo{}
	} else if d.run != run {
		return "", errors.New("projection destination is bound to another run")
	}
	current := d.mount
	for index, part := range parts {
		current = filepath.Join(current, part)
		entry, e := os.Lstat(current)
		if errors.Is(e, os.ErrNotExist) {
			continue
		}
		if e != nil {
			return "", e
		}
		if entry.Mode()&os.ModeSymlink != 0 {
			return "", errors.New("projection symlink refused")
		}
		if index < 3 || (index == 3 && part == records.ProjectionRoot) {
			if !entry.IsDir() {
				return "", errors.New("projection parent is not directory")
			}
			if previous, ok := d.parents[current]; ok && !os.SameFile(previous, entry) {
				return "", errors.New("projection parent identity changed")
			}
			d.parents[current] = entry
		}
	}
	return filepath.Join(d.mount, relative), nil
}

// stripTableMetadata removes the mount's trailing {"_metadata":...} line from an
// owned table read-back. The mount appends it to the physical file, so comparing
// the raw bytes against what was written would always differ. A user key may not
// begin with "_", so a final object carrying that key is unambiguously the
// trailer and never application data.
func stripTableMetadata(raw []byte) []byte {
	trimmed := bytes.TrimRight(raw, "\n")
	last := bytes.LastIndexByte(trimmed, '\n') + 1
	line := trimmed[last:]
	var probe map[string]json.RawMessage
	if json.Unmarshal(line, &probe) != nil || len(probe) != 1 {
		return raw
	}
	if _, isMetadata := probe["_metadata"]; !isMetadata {
		return raw
	}
	return trimmed[:last]
}

func (d *sassabyDestination) Read(relative string) ([]byte, error) {
	path, err := d.check(relative)
	if err != nil {
		return nil, err
	}
	parent, e := os.Stat(filepath.Dir(path))
	if e != nil {
		return nil, e
	}
	if ownedTablePath(relative) {
		// Opened O_NOFOLLOW and re-validated AFTER the read, exactly like the
		// collection branch: a plain os.ReadFile would follow a symlink swapped in
		// after check() and would not notice the parent being replaced underneath
		// it, so the bytes returned might belong to a different table than the
		// path validated.
		f, openErr := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
		if openErr != nil {
			return nil, openErr
		}
		raw, readErr := io.ReadAll(f)
		readErr = errors.Join(readErr, f.Close())
		if readErr != nil {
			return nil, readErr
		}
		if _, e = d.check(relative); e != nil {
			return nil, e
		}
		current, e := os.Stat(filepath.Dir(path))
		if e != nil {
			return nil, e
		}
		if !os.SameFile(parent, current) {
			return nil, errors.New("owned table parent changed")
		}
		return stripTableMetadata(raw), nil
	}
	var application []byte
	err = records.ReadCollection(context.Background(), path, func(row []byte) error {
		application = append(application, row...)
		application = append(application, '\n')
		return nil
	})
	if err != nil {
		return nil, err
	}
	if _, err = d.check(relative); err != nil {
		return nil, err
	}
	current, e := os.Stat(filepath.Dir(path))
	if e != nil {
		return nil, e
	}
	if !os.SameFile(parent, current) {
		return nil, errors.New("projection collection parent changed")
	}
	return application, nil
}

func (d *sassabyDestination) Inventory(run string, visit func(string) error) error {
	path, err := d.check(run)
	if err != nil {
		return err
	}
	var walk func(string, int) error
	walk = func(dir string, depth int) (err error) {
		relative, e := filepath.Rel(d.mount, dir)
		if e != nil {
			return e
		}
		if _, e = d.check(relative); e != nil {
			return e
		}
		f, e := os.OpenFile(dir, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
		if errors.Is(e, os.ErrNotExist) && dir == path {
			return nil
		}
		if e != nil {
			return e
		}
		defer func() { err = errors.Join(err, f.Close()) }()
		for {
			entries, readErr := f.ReadDir(64)
			for _, entry := range entries {
				child := filepath.Join(dir, entry.Name())
				rel, e := filepath.Rel(d.mount, child)
				if e != nil {
					return e
				}
				if entry.Type()&os.ModeSymlink != 0 {
					return errors.New("projection inventory symlink refused")
				}
				if entry.IsDir() {
					if depth > 1 || (depth == 0 && entry.Name() != records.ProjectionRoot) || (depth == 1 && !regexp.MustCompile(`^s[0-9]{20}$`).MatchString(entry.Name())) {
						return errors.New("unexpected projection directory")
					}
					if e = walk(child, depth+1); e != nil {
						return e
					}
					continue
				}
				if !entry.Type().IsRegular() || !strings.HasPrefix(entry.Name(), "@") {
					return errors.New("unexpected projection inventory entry")
				}
				if e = visit(rel); e != nil {
					return e
				}
			}
			if readErr == io.EOF {
				return nil
			}
			if readErr != nil {
				return readErr
			}
		}
	}
	return walk(path, 0)
}

func (d *sassabyDestination) Write(relative string, application []byte) error {
	path, err := d.check(relative)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	if _, err = d.check(relative); err != nil {
		return err
	}
	parent, err := os.Stat(filepath.Dir(path))
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	n, err := f.Write(application)
	if err == nil && n != len(application) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if _, err = d.check(relative); err != nil {
		return err
	}
	current, err := os.Stat(filepath.Dir(path))
	if err != nil {
		return err
	}
	if !os.SameFile(parent, current) {
		return errors.New("projection collection parent changed")
	}
	checked, err := d.Read(relative)
	if err != nil {
		return err
	}
	if digest(checked) != digest(application) {
		return errors.New("Sassaby write readback mismatch")
	}
	return nil
}
