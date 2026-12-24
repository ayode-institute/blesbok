// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import "testing"

func TestKuduHistoryDirLivesBesideSassabyMount(t *testing.T) {
	for _, root := range []string{"/home/eland/registry/agentlog-fleet", "/home/eland/registry/agentlog-fleet/"} {
		if got, want := kuduHistoryDir(root), "/home/eland/.kudu-history/registry/agentlog-fleet"; got != want {
			t.Fatalf("kuduHistoryDir(%q) = %q, want %q", root, got, want)
		}
	}
}
