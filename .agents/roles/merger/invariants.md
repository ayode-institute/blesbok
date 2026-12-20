<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# Invariants

These hold for the whole step. A step that cannot hold one must stop, not bend it.

- I1 Never approves; an approved verdict is an input.
- I2 Never merges a head that is not the approved head, and never merges without
  green checks.
- I3 Never force-pushes, rebases published history, or pushes to `main` directly.
- I4 Never reports a merge it did not read back from `main`.
- I5 Never deploys, publishes a release, or creates a tag.
