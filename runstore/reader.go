// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// TraceDirectories discovers legacy immediate-child traces and durable journal
// runs. It never follows directory symlinks or traverses payload/instruction data.
func TraceDirectories(root string) ([]string, error) {
	var result []string
	seen := map[string]bool{}
	add := func(path string) {
		if !seen[path] {
			seen[path] = true
			result = append(result, path)
		}
	}
	info, err := os.Stat(root)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("trace root is not a directory: %s", root)
	}
	err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() {
			return nil
		}
		if path != root && filepath.Dir(path) == root {
			add(path)
		}
		if entry.Name() == "journal" {
			add(filepath.Dir(path))
			return filepath.SkipDir
		}
		if entry.Name() == "payload" || entry.Name() == "instructions" {
			return filepath.SkipDir
		}
		return nil
	})
	return result, err
}

type collectionReader struct {
	dir, collection string
	run, router     string
	paths           []string
	file            *os.File
	decoder         *json.Decoder
	pending         *bytes.Reader
	sequence        uint64
	closed          bool
}

// OpenCollection reads a legacy flat JSONL collection or projects that collection
// from the immutable journal in order. No derived files are created. Corrupt
// journals and payloads return errors rather than appearing to contain no rows.
func OpenCollection(dir, name string) (io.ReadCloser, error) {
	if filepath.Base(name) != name || !strings.HasSuffix(name, ".jsonl") {
		return nil, errors.New("invalid collection filename")
	}
	file, err := os.Open(filepath.Join(dir, name))
	if err == nil {
		return file, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	collection := strings.ReplaceAll(strings.TrimSuffix(name, ".jsonl"), "-", "")
	if !namePattern.MatchString(collection) {
		return nil, errors.New("invalid collection name")
	}
	paths, err := filepath.Glob(filepath.Join(dir, "journal", "*.jsonl"))
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return nil, os.ErrNotExist
	}
	return &collectionReader{dir: dir, collection: collection, paths: paths}, nil
}

func (r *collectionReader) Read(out []byte) (int, error) {
	if r.closed {
		return 0, os.ErrClosed
	}
	if len(out) == 0 {
		return 0, nil
	}
	for {
		if r.pending != nil && r.pending.Len() > 0 {
			return r.pending.Read(out)
		}
		if r.decoder == nil {
			if len(r.paths) == 0 {
				return 0, io.EOF
			}
			file, err := os.Open(r.paths[0])
			if err != nil {
				return 0, err
			}
			r.paths = r.paths[1:]
			r.file = file
			r.decoder = json.NewDecoder(file)
		}
		var event Event
		err := r.decoder.Decode(&event)
		if err == io.EOF {
			r.file.Close()
			r.file = nil
			r.decoder = nil
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("read journal: %w", err)
		}
		r.sequence++
		if r.sequence == 1 {
			r.run, r.router = event.Run, event.Router
		}
		if event.Version != 1 || event.Sequence != r.sequence || event.Run == "" || event.Router == "" || event.Run != r.run || event.Router != r.router || !strings.HasSuffix(filepath.ToSlash(filepath.Clean(r.dir)), "/"+event.Run) {
			return 0, errors.New("journal identity, version or sequence mismatch")
		}
		if event.Collection != r.collection {
			continue
		}
		var wrapped struct {
			Large *Payload `json:"large_record"`
		}
		if err := json.Unmarshal(event.Data, &wrapped); err != nil {
			return 0, err
		}
		data := []byte(event.Data)
		if wrapped.Large != nil {
			if err := validatePayloads(r.dir, event.Data); err != nil {
				return 0, err
			}
			data, err = ReadPayload(r.dir, *wrapped.Large)
			if err != nil {
				return 0, err
			}
		}
		r.pending = bytes.NewReader(append(data, '\n'))
	}
}
func (r *collectionReader) Close() error {
	r.closed = true
	if r.file != nil {
		return r.file.Close()
	}
	return nil
}
