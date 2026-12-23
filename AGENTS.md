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
- Keep `examples/agents.json` as a public example. Keep private deployment
  configurations out of this repository, including test fixtures.
- Apply the public MIT header: the ĀYŌDÈ copyright notice and `SPDX-License-Identifier: MIT`
  to commentable sources; preserve third-party notices. Include LICENSE in
  distributions. The root LICENSE is the full MIT grant.
- Use gofmt and standard Go tooling. Keep the runtime standard-library-only except for the pinned Sassaby registry
  contract module shared with Klipspringer. Do not duplicate its schema.
- Run `go test ./...`, `go test -race ./...`, and `go vet ./...` for behavior
  changes. Tests must use synthetic credentials and local fake providers.
- Preserve authentication, validation-report binding, streaming commitment,
  cancellation, redaction, and durable-state safeguards.
- Document interface changes and update regression tests. Do not publish runtime
  traces or secrets. Provider catalog snapshots are historical test fixtures.

## Code retrieval

`.puku.json` selects the curated documentation and source paths for puku. When
puku is available, build or refresh the index (`puku index build` or
`puku index refresh`) and use its code-graph and search commands (`puku query
callers|affected|symbol|references|explain`, `lexical|exact|semantic|hybrid`)
to inspect callers and documentation. Verify cited files before relying on an
answer; puku is a static index, not proof of behaviour.

## Workflow

Every change travels the same five steps: plan, plan review, implement, review,
merge. The normative description is [.agents/workflow.md](.agents/workflow.md);
the state machine is [.agents/machine.json](.agents/machine.json); this
repository's layout, commands and prerequisites are
[.agents/repository.md](.agents/repository.md).

Optional board automation is project-owned under
[.agents/board/](.agents/board/); it is disabled unless `transition-map.json`
sets `enabled: true`.

- A plan names its files, its proof and its non-goals. A plan that cannot name
  its proof is refused.
- `make check` green is the floor, not the proof: a behaviour change needs a test
  that fails without it.
- A review verdict is `approve`, `request_changes` or `blocked`, bound to a
  commit. A green check proves no behaviour.
- Only a reviewed, approved commit is merged to `main`. Never force-push `main`.
- Identity is the operator's own: `git` and `gh` resolve it. Never commit a
  token, a username or a credential.
