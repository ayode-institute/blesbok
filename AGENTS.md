<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# Blesbok contributor instructions

- This is an independent public Go module. Use self-contained
  imports. Do not introduce local `replace` directives, production credentials,
  or deployment state.
- Keep `agents.json` as a public example. Keep private deployment
  configurations out of this repository, including test fixtures.
- Apply the public MIT header: the ĀYŌDÈ copyright notice and `SPDX-License-Identifier: MIT`
  to commentable sources; preserve third-party notices. Include LICENSE in
  distributions. The root LICENSE is the full MIT grant.
- Use gofmt and standard Go tooling. Keep the runtime standard-library-only except for the pinned Sassaby registry
  contract module shared with Klipspringer (#7817). Do not duplicate its schema.
- Run `go test ./...`, `go test -race ./...`, and `go vet ./...` for behavior
  changes. Tests must use synthetic credentials and local fake providers.
- Preserve authentication, validation-report binding, streaming commitment,
  cancellation, redaction, and durable-state safeguards.
- Document interface changes and update regression tests. Do not publish runtime
  traces or secrets. Provider catalog snapshots are historical test fixtures.
