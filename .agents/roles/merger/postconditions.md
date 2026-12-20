<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# Postconditions

Work is complete only when every condition below holds.

- C1 Exactly one trunk write, or a refusal that names the condition that
  prevented it.
- C2 `change.merged` carries `status` `merged` or `refused` and, when merged, the
  commit `main` now contains.
- C3 The commit read back from `main` equals the commit that was approved.
- C4 The merged branch is deleted.
