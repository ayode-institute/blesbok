<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# Preconditions

If any condition below is unmet, stop and name the unmet condition.

- P1 An approved plan is supplied, with the commit it was written against.
- P2 The checkout is at that commit, or at a recorded rebase of it, and the
  files the plan names exist.
- P3 `.agents/repository.md` is available, so the check command and the
  environment prerequisites are the repository's own.
- P4 The toolchain the repository declares is available. If it is not, refuse
  and name what is missing; do not substitute a weaker check.
