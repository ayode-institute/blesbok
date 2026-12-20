<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# Postconditions

Work is complete only when every condition below holds.

- C1 The change implements the plan and nothing outside it without a stated
  reason.
- C2 The repository's check command ran, and its exact command and result are
  recorded.
- C3 The promised test exists, fails without the change, and passes with it; or
  the plan said why no such test is possible.
- C4 Documentation the change makes untrue is updated.
- C5 One checkpoint commit exists, and `change.checkpointed` carries `status`
  `complete` with the commit and the check result.
