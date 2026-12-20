<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# Postconditions

Work is complete only when every condition below holds.

- C1 Exactly one verdict is returned: `approve`, `request_changes`, or `blocked`,
  bound to the reviewed commit.
- C2 Every acceptance criterion is covered: `PASS`, or `DEFERRED` with an owner
  and a trigger. `DEFERRED` is never `PASS`.
- C3 Every finding carries its class, evidence, scope, failure, pointer,
  requirement, and resolution criterion.
- C4 Every blocking finding meets the blocking test, and no non-blocking finding
  is presented as blocking.
