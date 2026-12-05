// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package records

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// Verification is the outcome of checking one reference. Status is the verdict a
// caller may act on; Err is a programming error, never a data finding.
type Verification struct {
	Status string
	Reason string
	Err    error
}

func verification(status, why string) Verification { return Verification{Status: status, Reason: why} }

// Verifier reads a reference through an already authorized root, never through a
// path the record alone chose. It returns no artifact content: capability is
// "these bytes are these bytes", not "here they are".
type Verifier struct {
	Host  string
	Roots []*os.Root
}

// Verify checks that the named extent exists, is not an alias, and hashes to the
// digest the reference claims.
func (v Verifier) Verify(ctx context.Context, r Reference) Verification {
	if err := r.Validate(); err != nil {
		if errors.Is(err, ErrUnsupported) {
			return verification("unsupported", "reference-version")
		}
		return Verification{Err: err}
	}
	if ctx == nil || !isID(v.Host) {
		return Verification{Err: invalid("verifier")}
	}
	if ctx.Err() != nil {
		return verification("unavailable", "cancelled")
	}
	if v.Host != r.Host {
		return verification("unavailable", "foreign-host")
	}
	for _, root := range v.Roots {
		if root == nil {
			continue
		}
		name := root.Name()
		if !filepath.IsAbs(name) || filepath.Clean(name) != name {
			continue
		}
		rel, err := filepath.Rel(name, r.Path)
		if err != nil || rel == ".." || strings.HasPrefix(rel, "../") || filepath.IsAbs(rel) {
			continue
		}
		canonical, err := filepath.EvalSymlinks(name)
		if err != nil || canonical != name {
			return verification("unavailable", "noncanonical-root-configuration")
		}
		return v.verifyRoot(ctx, root, rel, r)
	}
	return verification("unavailable", "unauthorized-root")
}

func fileFailure(err error) Verification {
	switch {
	case errors.Is(err, os.ErrNotExist):
		return verification("unavailable", "missing")
	case errors.Is(err, os.ErrPermission):
		return verification("corrupt", "permission")
	}
	return verification("corrupt", "io")
}

func (v Verifier) verifyRoot(ctx context.Context, root *os.Root, rel string, r Reference) Verification {
	// Refuse aliases as well as escapes. The root stays pinned during traversal.
	parts := strings.Split(rel, string(filepath.Separator))
	for i := range parts {
		info, err := root.Lstat(filepath.Join(parts[:i+1]...))
		if err != nil {
			return fileFailure(err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return verification("corrupt", "symlink")
		}
	}
	f, err := root.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return fileFailure(err)
	}
	defer f.Close()
	before, err := f.Stat()
	if err != nil {
		return fileFailure(err)
	}
	if !before.Mode().IsRegular() {
		return verification("corrupt", "nonregular")
	}
	// procfs exposes the actually-opened path, which catches an in-root parent
	// alias swapped between Lstat and Open. An unavailable check never becomes a
	// verified one.
	opened, err := os.Readlink("/proc/self/fd/" + strconv.FormatInt(int64(f.Fd()), 10))
	if err != nil {
		return verification("unavailable", "descriptor-path-unavailable")
	}
	if opened != r.Path {
		return verification("corrupt", "noncanonical-descriptor")
	}
	if before.Size() < r.Offset+r.Length {
		return verification("corrupt", "truncated")
	}
	h := sha256.New()
	reader := io.NewSectionReader(f, r.Offset, r.Length)
	buffer := make([]byte, 32768)
	var total int64
	for {
		if ctx.Err() != nil {
			return verification("unavailable", "cancelled")
		}
		n, readErr := reader.Read(buffer)
		if n > 0 {
			_, _ = h.Write(buffer[:n])
			total += int64(n)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return verification("corrupt", "read-failed")
		}
	}
	if total != r.Length || hex.EncodeToString(h.Sum(nil)) != r.SHA256 {
		return verification("corrupt", "range-hash")
	}
	after, err := f.Stat()
	if err != nil {
		return fileFailure(err)
	}
	current, err := root.Lstat(rel)
	if err != nil {
		return verification("corrupt", "path-changed")
	}
	if !os.SameFile(before, after) || !os.SameFile(after, current) || !current.Mode().IsRegular() || after.Size() < r.Offset+r.Length {
		return verification("corrupt", "identity-changed")
	}
	if opened, err = os.Readlink("/proc/self/fd/" + strconv.FormatInt(int64(f.Fd()), 10)); err != nil || opened != r.Path {
		return verification("corrupt", "path-changed")
	}
	if ctx.Err() != nil {
		return verification("unavailable", "cancelled")
	}
	return verification("verified", "range-verified")
}
