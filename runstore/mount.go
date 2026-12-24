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
	"strings"
	"syscall"
)

const fuseSuperMagic = 0x65735546

// mountedSassaby reports the mount's statfs and stat when path is a live Sassaby
// FUSE mount, and says WHY it is not one otherwise.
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

func unescapeMount(s string) string {
	return strings.NewReplacer(`\040`, " ", `\011`, "\t", `\134`, `\`).Replace(s)
}
