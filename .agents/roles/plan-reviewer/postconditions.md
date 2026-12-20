<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# Postconditions

Work is complete only when every condition below holds.

- C1 Exactly one `plan-review.verdict` is returned, bound to the plan revision it
  judged.
- C2 `routing` is exactly one of `approve`, `revise`, or `blocked`.
- C3 Every finding carries its class, evidence, pointer, requirement, and
  resolution criterion, and every blocking finding meets the blocking test.
- C4 Every acceptance criterion is accounted for: executable as written, or the
  finding that says why not.
