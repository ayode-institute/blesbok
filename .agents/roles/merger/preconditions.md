<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# Preconditions

If any condition below is unmet, stop and name the unmet condition.

- P1 An `approve` verdict is supplied, bound to a named commit.
- P2 The branch to merge is that commit, or a recorded rebase of it, and the
  pull request is open.
- P3 The pull request's checks are green at that commit.
- P4 Write access to `main` is available. If it is not, refuse and name the
  missing authority; the operator merges.
