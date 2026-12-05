// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"errors"
	"os"
	"path/filepath"

	"github.com/ayode-institute/blesbok/records"
)

// openDerivedIndex gives this run a private, on-disk derived index. It lives in
// a fresh scratch directory inside the run so it can never be mistaken for the
// run's evidence, and it is removed when the run closes: a derived index
// describes the writes one process made, and a later process that reused it
// could not tell "already applied" from "never applied".
func (s *Store) openDerivedIndex() error {
	scratch, err := os.MkdirTemp(s.Dir, ".derived-")
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(scratch)
	if err != nil {
		return errors.Join(err, os.RemoveAll(scratch))
	}
	index, err := records.OpenIndex(root, "facts")
	if err != nil {
		return errors.Join(err, root.Close(), os.RemoveAll(scratch))
	}
	s.derivedIndex = index
	s.derivedRoot = root
	s.derivedScratch = scratch
	return nil
}

func (s *Store) closeDerivedIndex() error {
	var err error
	if s.derivedIndex != nil {
		err = errors.Join(err, s.derivedIndex.Close())
		s.derivedIndex = nil
	}
	if s.derivedRoot != nil {
		err = errors.Join(err, s.derivedRoot.Close())
		s.derivedRoot = nil
	}
	if err == nil && s.derivedScratch != "" {
		if err = s.checkRunIdentity(); err != nil {
			return err
		}
		err = os.RemoveAll(s.derivedScratch)
		if err == nil {
			err = syncDir(filepath.Dir(s.derivedScratch))
		}
	}
	return err
}

// checkRunIdentity refuses to append to a run whose directory was replaced
// underneath the process, which would otherwise attribute new evidence to a tree
// the caller never opened.
func (s *Store) checkRunIdentity() error {
	if s.rawRoot == nil {
		return errors.New("raw root unavailable")
	}
	pinned, err := s.rawRoot.Stat(".")
	if err != nil {
		return err
	}
	current, err := os.Lstat(s.Dir)
	if err != nil {
		return err
	}
	canonical, err := filepath.EvalSymlinks(s.Dir)
	if err != nil {
		return err
	}
	if canonical != s.Dir || !current.IsDir() || !os.SameFile(pinned, current) {
		return errors.New("raw run identity changed")
	}
	return nil
}
