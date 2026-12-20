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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Source is one instruction source: an identifier, its root, and the revision it must match.
type Source struct {
	ID       string `json:"id"`
	Root     string `json:"root"`
	Revision string `json:"revision,omitempty"`
	Dirty    bool   `json:"dirty"`
}

// InstructionFile is one snapshotted instruction: its source and path, the hash it must have, and the
// hash of the bytes actually stored after redaction.
type InstructionFile struct {
	ID           string `json:"id"`
	Source       string `json:"source"`
	Path         string `json:"path"`
	SHA256       string `json:"sha256"`
	StoredSHA256 string `json:"stored_sha256,omitempty"`
	Redacted     bool   `json:"redacted,omitempty"`
}

// Reference is one declared load edge from one instruction file to another.
type Reference struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// Instructions is a run's instruction manifest: its role, sources, files, declared edges and the order
// they are meant to be loaded in.
type Instructions struct {
	Version     int               `json:"version"`
	Role        string            `json:"role"`
	Sources     []Source          `json:"sources"`
	Entrypoints []string          `json:"entrypoints"`
	Order       []string          `json:"order"`
	Files       []InstructionFile `json:"files"`
	References  []Reference       `json:"references"`
}

// gitOutput runs one git query in dir, carrying the child's stderr into the
// error. Output() keeps stderr on the ExitError; returning the bare exit status
// erased the repository's own reason from the run's instruction manifest and
// its permanent ledger.
func gitOutput(dir string, args ...string) ([]byte, error) {
	command := exec.Command("git", append([]string{"-C", dir}, args...)...)
	output, err := command.Output()
	if err == nil {
		return output, nil
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		if text := strings.TrimSpace(string(exit.Stderr)); text != "" {
			const limit = 2000
			if len(text) > limit {
				text = "…" + text[len(text)-limit:]
			}
			text = strings.ReplaceAll(text, "\r", "")
			return nil, fmt.Errorf("%w: %s", err, strings.ReplaceAll(text, "\n", " | "))
		}
	}
	return nil, err
}

// Snapshot validates the explicitly declared transitive closure and hashes the
// actual bytes read. It does not infer reading order or follow arbitrary links.
func (s *Store) Snapshot(manifestPath string) (*Instructions, error) {
	data, e := os.ReadFile(manifestPath)
	if e != nil {
		return nil, e
	}
	var manifest Instructions
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if e = dec.Decode(&manifest); e != nil {
		return nil, e
	}
	if e = dec.Decode(new(any)); e != io.EOF {
		return nil, errors.New("manifest must contain one JSON object")
	}
	if manifest.Version != 1 || strings.TrimSpace(manifest.Role) == "" || len(manifest.Files) == 0 || len(manifest.Entrypoints) == 0 {
		return nil, errors.New("instructions require version 1, role, files and entrypoints")
	}
	base, e := filepath.Abs(filepath.Dir(manifestPath))
	if e != nil {
		return nil, e
	}
	sources := map[string]string{}
	for i, source := range manifest.Sources {
		if !namePattern.MatchString(source.ID) || sources[source.ID] != "" {
			return nil, errors.New("source IDs must be unique lowercase letters")
		}
		root := source.Root
		if !filepath.IsAbs(root) {
			root = filepath.Join(base, root)
		}
		root, e = filepath.EvalSymlinks(root)
		if e != nil {
			return nil, e
		}
		info, err := os.Stat(root)
		if err != nil || !info.IsDir() {
			return nil, fmt.Errorf("invalid source root %q", source.ID)
		}
		sources[source.ID] = root
		// Capture actual Git provenance when available, and check a supplied pin.
		rev, err := gitOutput(root, "rev-parse", "HEAD")
		if err != nil && source.Revision != "" {
			return nil, fmt.Errorf("cannot verify revision for source %s: %w", source.ID, err)
		}
		if err == nil {
			actual := strings.TrimSpace(string(rev))
			if source.Revision != "" && source.Revision != actual {
				return nil, fmt.Errorf("source %s revision mismatch", source.ID)
			}
			manifest.Sources[i].Revision = actual
			status, err := gitOutput(root, "status", "--porcelain", "--untracked-files=normal")
			if err != nil {
				return nil, fmt.Errorf("read worktree state for source %s: %w", source.ID, err)
			}
			manifest.Sources[i].Dirty = len(status) > 0
		}
		// Keep the supplied relative root as provenance; paths are not used at replay.
	}
	files := map[string]bool{}
	destinations := map[string]bool{}
	contents := map[string][]byte{}
	for i, file := range manifest.Files {
		if file.ID == "" || files[file.ID] {
			return nil, errors.New("instruction file IDs must be nonempty and unique")
		}
		files[file.ID] = true
		root := sources[file.Source]
		if root == "" {
			return nil, fmt.Errorf("unknown source %q", file.Source)
		}
		if file.Path == "" || filepath.IsAbs(file.Path) || filepath.Clean(file.Path) != file.Path || file.Path == ".." || strings.HasPrefix(file.Path, "../") {
			return nil, fmt.Errorf("unsafe instruction path %q", file.Path)
		}
		physical, err := filepath.EvalSymlinks(filepath.Join(root, file.Path))
		if err != nil {
			return nil, err
		}
		rel, err := filepath.Rel(root, physical)
		if err != nil || rel == ".." || strings.HasPrefix(rel, "../") {
			return nil, fmt.Errorf("instruction escapes source root: %s", file.ID)
		}
		info, err := os.Stat(physical)
		if err != nil || !info.Mode().IsRegular() {
			return nil, fmt.Errorf("instruction is not a regular file: %s", file.ID)
		}
		content, err := os.ReadFile(physical)
		if err != nil {
			return nil, err
		}
		if len(file.SHA256) != 64 || digest(content) != file.SHA256 {
			return nil, fmt.Errorf("instruction hash mismatch: %s", file.ID)
		}
		clean, err := s.sanitize(content)
		if err != nil {
			return nil, err
		}
		destination := filepath.Join("files", file.Source, file.Path)
		if destinations[destination] {
			return nil, fmt.Errorf("duplicate snapshot path %s", destination)
		}
		destinations[destination] = true
		contents[destination] = clean
		manifest.Files[i].StoredSHA256 = digest(clean)
		manifest.Files[i].Redacted = !bytes.Equal(content, clean)
	}
	edges := map[string][]string{}
	for _, ref := range manifest.References {
		if !files[ref.From] || !files[ref.To] {
			return nil, fmt.Errorf("unresolved instruction reference %s -> %s", ref.From, ref.To)
		}
		edges[ref.From] = append(edges[ref.From], ref.To)
	}
	reached := map[string]bool{}
	var visit func(string)
	visit = func(id string) {
		if reached[id] {
			return
		}
		reached[id] = true
		for _, to := range edges[id] {
			visit(to)
		}
	}
	for _, id := range manifest.Entrypoints {
		if !files[id] {
			return nil, fmt.Errorf("unknown entrypoint %s", id)
		}
		visit(id)
	}
	for id := range files {
		if !reached[id] {
			return nil, fmt.Errorf("instruction %s is not reachable from an entrypoint", id)
		}
	}
	ordered := map[string]bool{}
	for _, id := range manifest.Order {
		if !files[id] || ordered[id] {
			return nil, fmt.Errorf("unknown or duplicate load-order entry %s", id)
		}
		ordered[id] = true
	}
	if len(ordered) != len(files) {
		return nil, errors.New("order must list every file exactly once")
	}
	destination := filepath.Join(s.Dir, "instructions")
	if _, err := os.Stat(destination); !os.IsNotExist(err) {
		return nil, errors.New("instruction snapshot already exists")
	}
	stage, err := os.MkdirTemp(s.Dir, ".instructions-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(stage)
	for path, content := range contents {
		if err = SyncWrite(filepath.Join(stage, path), content); err != nil {
			return nil, err
		}
	}
	encoded, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	clean, err := s.sanitize(encoded)
	if err != nil {
		return nil, err
	}
	if err = SyncWrite(filepath.Join(stage, "manifest.json"), clean); err != nil {
		return nil, err
	}
	if err = os.Rename(stage, destination); err != nil {
		return nil, err
	}
	if err = syncDir(s.Dir); err != nil {
		return nil, err
	}
	// The complete sanitized manifest is also in the journal for replay.
	if err = s.Record("instructions", map[string]any{"kind": "snapshot", "manifest": manifest, "path": "instructions/manifest.json"}); err != nil {
		return nil, err
	}
	return &manifest, nil
}
