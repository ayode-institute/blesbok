// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var payloadPathPattern = regexp.MustCompile(`^payload/p[a-z]+/s[a-z]+\.bin$`)

func payloadProjectionPath(name string) string {
	return strings.TrimSuffix(name, ".bin") + "/@data"
}

// ReadPayload reconstructs exact redacted bytes from version 2 ranges or legacy
// whole-file descriptors. Appends after a committed range do not alter its hash.
func ReadPayload(dir string, ref Payload) ([]byte, error) {
	if len(ref.Files) == 0 || ref.Bytes < 0 || (ref.Version != 0 && ref.Version != 1 && ref.Version != 2) {
		return nil, errors.New("invalid payload descriptor")
	}
	if ref.Version == 2 && (len(ref.Ranges) != len(ref.Files) || len(ref.SassabyFiles) != 0) {
		return nil, errors.New("invalid ranged payload descriptor")
	}
	if ref.Version != 2 && len(ref.Ranges) != 0 {
		return nil, errors.New("ranges require payload version 2")
	}
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, err
	}
	dir, err = filepath.Abs(resolved)
	if err != nil {
		return nil, err
	}
	var output bytes.Buffer
	for i, name := range ref.Files {
		if !payloadPathPattern.MatchString(name) {
			return nil, errors.New("invalid payload path")
		}
		if len(ref.SassabyFiles) > 0 && (len(ref.SassabyFiles) != len(ref.Files) || ref.SassabyFiles[i] != payloadProjectionPath(name)) {
			return nil, errors.New("payload projection descriptor mismatch")
		}
		path, err := filepath.EvalSymlinks(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		if path != filepath.Join(dir, name) {
			return nil, errors.New("payload symlink refused")
		}
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		info, err := f.Stat()
		if err != nil {
			f.Close()
			return nil, err
		}
		if !info.Mode().IsRegular() || info.Size() > segmentBytes {
			f.Close()
			return nil, errors.New("invalid payload segment")
		}
		offset, length := int64(0), info.Size()
		expected := ""
		if ref.Version == 2 {
			r := ref.Ranges[i]
			if r.File != name || r.Offset < 0 || r.Bytes < 0 || r.Bytes > segmentBytes || r.Offset > segmentBytes-int64(r.Bytes) {
				f.Close()
				return nil, errors.New("invalid payload range")
			}
			offset, length, expected = r.Offset, int64(r.Bytes), r.SHA256
		}
		if length > int64(ref.Bytes)-int64(output.Len()) || offset > info.Size()-length {
			f.Close()
			return nil, errors.New("payload range or size mismatch")
		}
		part, err := io.ReadAll(io.NewSectionReader(f, offset, length))
		ce := f.Close()
		if err == nil {
			err = ce
		}
		if err != nil {
			return nil, err
		}
		if int64(len(part)) != length || (ref.Version == 2 && digest(part) != expected) {
			return nil, errors.New("payload range checksum mismatch")
		}
		output.Write(part)
	}
	if output.Len() != ref.Bytes || digest(output.Bytes()) != ref.SHA256 {
		return nil, errors.New("payload checksum mismatch")
	}
	return output.Bytes(), nil
}
