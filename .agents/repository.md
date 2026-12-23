<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# This repository

Blesbok is a provider-neutral model router. It validates a provider/agent
document, resolves one role to a model, and handles selection, fallback,
streaming and durable run records without owning a model call of its own.

## Layout

| Path | What lives there |
|---|---|
| `cmd/blesbok` | the router binary and its CLI |
| `cmd/validate-models` | offline catalog validation |
| `modelrouter/` | configuration, catalog, pricing, selection, adapters, streaming |
| `runstore/` | durable run and agent-log records |
| `durableroot/` | the durable root and its guards |
| `records/` | record shapes shared with the run store |
| `examples/agents.json` | the public format example, and the fixture the tests read |
| `scripts/` | build and install tests |

## Commands

| Command | What it proves |
|---|---|
| `make check` | `gofmt`, `go vet ./...`, and `go test ./...` |
| `make race` | the full suite under the race detector |
| `bash scripts/test-install.sh` | the installer, when it changed |
| `go run ./cmd/validate-models -config <file> -report <file>` | a provider/agent document and its catalog agree |

`.agents/agents.json` is this repository's own declaration; it is not loaded by
`make check`. `examples/agents.json` is the public format example.

## Environment

Go 1.26.3. Tests use synthetic credentials and local fake providers and must run
without network access. `AI_GATEWAY_API_KEY` and `OPENROUTER_API_KEY` are read
only for a live call, never by a test.

## Invariants that must hold

- The runtime is standard-library-only, except the pinned Sassaby registry
  contract module shared with Klipspringer. Do not duplicate that schema.
- Use self-contained imports. Do not add a local `replace` directive,
  production credentials, or deployment state.
- Preserve authentication, validation-report binding, streaming commitment,
  cancellation, redaction, and the durable-state safeguards.
- `examples/agents.json` must declare at least one Anthropic-served model id and
  one non-Anthropic model id: the prompt-cache tests use both directions.
- Apply the public MIT header to commentable sources; preserve third-party
  notices; include `LICENSE` in distributions.

## Code search

`.puku.json` configures the curated documentation and source paths used by
puku's semantic and hybrid search. When puku is available, use
`puku query callers|affected|symbol|references|explain` for code-graph
questions and `puku query lexical|exact|semantic|hybrid` for text evidence; the
index must exist (`puku index build` or `puku index refresh`). Puku is a static
index: verify cited files and never treat an unavailable or stale index as
coverage.

## Out of scope

Deployment state, private provider catalogs, and anything that would make a
provider's private configuration part of this module.
