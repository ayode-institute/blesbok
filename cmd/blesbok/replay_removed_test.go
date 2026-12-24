// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"strings"
	"testing"
)

func TestReplayCommandRemoved(t *testing.T) {
	err := run([]string{"replay", "--run-dir", "/fixture/run", "--sassaby-root", "/fixture/mount"})
	if err == nil || !strings.Contains(err.Error(), "unexpected argument") {
		t.Fatalf("replay command still accepted: %v", err)
	}
}
