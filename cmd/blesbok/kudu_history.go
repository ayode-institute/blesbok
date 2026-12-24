// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import "path/filepath"

// kuduHistoryDir places Kudu's flat audit history beside the Sassaby mount,
// keyed by the mount and store directory names. Every fleet consumer derives
// the same directory for one Kudu store, while the FUSE mount keeps only the
// live lease document.
func kuduHistoryDir(storeRoot string) string {
	storeRoot = filepath.Clean(storeRoot)
	mountRoot := filepath.Dir(storeRoot)
	return filepath.Join(filepath.Dir(mountRoot), ".kudu-history", filepath.Base(mountRoot), filepath.Base(storeRoot))
}
