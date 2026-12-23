<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# Postconditions

Work is complete only when every condition below holds.

- C1 Every step names an agent that both its state admits and `.agents/agents.json`
  defines.
- C2 Every state, edge and evidence item in the route comes from
  `.agents/machine.json`; nothing is invented or weakened.
- C3 No step names the route planner.
- C4 The route starts at the machine's `start` state and every path ends at
  `closed`; a blocked path enters `disposition`, never a terminal.
- C5 A request that cannot be planned is refused, naming the unmet condition;
  it is never widened to make it executable.
- C6 The response is one route document, with no surrounding prose.
