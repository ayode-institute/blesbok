<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# Validation

Validated on Linux/amd64 with Go 1.27.3 on 2026-11-26.

## Shared registry contract (#7817)

New captures use the pinned Sassaby registry module's version-1 record codec.
Blesbok owns its compact capture rows and exact raw references. Conformance tests
exercise review correlation, reference verification, malformed metadata refusal,
complete preflight before replay writes, and refusal to rewrite historical runs.
The native pair proof also checks session, stateless, and canceled model calls.
Full current validation receipts belong to the current delivery evidence; the
measurements below document the earlier #8149 implementation and are not current
shared-contract performance claims.

## Historical compact Sassaby delivery (#8149)

Validated on Linux/amd64 on 2026-11-29. Raw event envelopes remain version 1;
Sassaby rows are version 2 external references. Version 2 payloads use exact
hashed byte ranges in shared 4 MiB segments. Legacy whole-file payloads remain
readable. Attempted and accepted client bytes retain their separate audit events.

The deterministic workload records 10,000 payloads of 512 bytes and their inventory
events. The baseline executes the identical workload on commit `03c7163` in an
isolated source copy; the current measurement is
`TestTenThousandChunksBoundedStorage`. These are measured logical byte counts,
not filesystem allocated-block or whole-host measurements.

| Measurement | Baseline | Current |
|---|---:|---:|
| Raw payload files | 10,000 | 2 |
| Raw journal files | 157 | 157 |
| Registry files | 10,314 | 314 |
| Raw payload bytes | 5,120,000 | 5,120,000 |
| Raw journal bytes | 4,926,702 | 5,622,487 |
| Registry bytes | 17,893,404 | 9,888,692 |

Range descriptors add explicit offset and per-range hashes to raw journals.
Registry rows contain no payload mirrors. A multi-megabyte payload produces only
two small registry collections and remains reconstructible from raw evidence.

Validation covers:

- Full `go test ./...`, `go test -race ./...`, and `go vet ./...`.
- Supported `./scripts/build.sh` distribution build.
- Real disposable Sassaby mount using source commit `922197e`, including field
  access to permanent process identity, rotation, replay and complete resolution
  from mounted registry row to raw journal to payload ranges.
- Local fake-provider HTTP streaming, full bodies, redaction, cancellation,
  partial writes and separate attempted/accepted capture.
- Repeated and interrupted replay, incomplete journal tails, orphan payload
  append before journal publication, range stability after append, changed
  journal append positions and bounded scalar metadata.
- Missing/truncated/corrupt ranges, bad versions, forged historical projection
  paths, symlink escape, overlapping legacy parts and overlapping new ranges.
- Complete public `PayloadRef` range reconstruction beyond the legacy body limit.

Initial validation found a collision in the new legacy test fixture's path naming;
content-derived fixture names repaired it. An initial real-mount invocation used
an old installed Sassaby binary, which rejected the current run hierarchy; the
pinned source build passed. An initial baseline setup incorrectly requested a
nonexistent `go.sum`; the corrected isolated baseline test executed and produced
the measurements above. No historical data or standing services were modified.

A crashed Blesbok process starts a new run; it does not resume appending to the old
run. Closed runs support idempotent projection replay. Incomplete committed
evidence is refused, while unreferenced orphan bytes remain retained. Existing
legacy Sassaby mirrors are left untouched; replay creates no new base64 mirrors.

## Independent follow-up: audit acceptance and compound delivery failure

Two confirmed native-review findings are repaired. CLI audit preserves pre-write
bytes as `outgoing_attempt` and records only the accepted prefix as `outgoing`.
The stream writer retains both an original write error and a subsequent HTTP
flush-abort sentinel; cancellation retains its first cause and later writes stop.

The same tests fail against the previous production sources: three audit-prefix
cases, three write/flush cases and the correlated handler trace lose evidence.
All eight cases pass after the fix, including full-write and partial-write paths.
The handler trace retains the original cause and abort, and the CLI journal
retains separate client-write and client-flush errors. Full tests, race tests,
vet and supported build results are recorded in the delivery review evidence.

## Accepted streaming output after a failed write

The independent PR review identified attempted terminal bytes being retained
before the response writer accepted them. The expanded regression failed on
the previous code for zero-byte errors, zero-byte short writes and partial
writes, across both terminal paths. After the repair, persisted response bytes,
their original byte count and digest, and the call's BytesWritten agree with
the writer's accepted output. Normal redaction remains applied to saved bytes.

The successful-write controls, full Go tests, full race suite with real Sassaby
integration enabled, and vet pass. Write acceptance does not prove remote
receipt after a flush failure; the failure outcome remains independently recorded.

## Aggregate streamed-response byte bound

The stream reader enforces a 64 MiB default wire-byte bound per attempt,
independent of content progress and elapsed time. A regression first reproduced
an over-limit completed response on the previous code. The repaired reader
passes exact-bound, overflow, pre-content and unterminated-frame cases.

Local fake providers continuously emit content or an unterminated frame. The
production audit/recorder path stops them at the configured limit plus one
byte, records the named failure, cancels the provider, and retains neither a
completion marker nor a replay. Captures remain free of the synthetic gateway
secret. A separate router regression verifies pre-content fallback and the
absence of a provider-health penalty for this local limit.

Full Go tests, the race suite and vet pass. These checks use synthetic local
providers; they do not claim live-provider compatibility or an exact on-disk
quota (capture metadata has additional overhead). Progress-based execution and
the default zero total-call deadline remain unchanged.

## Permanent process identity and symlink verification

- Every run now records `pid`, `ticksSinceBoot` (process start ticks from
  `/proc/<pid>/stat`, field 22), and `bootId` in its initialization manifest,
  independently of issue attribution.
- The lifecycle regression compares the raw manifest with the live process.
  `TestSassabyPermanentProcessIdentity` compares the projected `@manifest` with
  `/proc`, reads a field selector through the real FUSE mount, and verifies that
  replay preserves the same identity after the run closes.
- The full Go test and race suites with real FUSE integration, vet, and binary
  build passed.
- Symlink capability probe on a fresh temporary mount: creating a relative link
  at `live/<host>/<pid>-assistant` to `../../<host>/<date>/<time>-<pid>-assistant`
  failed with `EEXIST`. Inspection confirmed implicit directory placeholders and
  no FUSE symlink-creation handler. This does not establish live-link support.
  The operator is handling the Sassaby update; this change modifies only Blesbok.

## Historical host/date/role run hierarchy validation

- Run paths use `<host-name>/<UTC-date>/<UTC-time>-<pid>-<agent-role-name>`,
  with fixed six-digit microseconds separated by `s` and a UTC `Z` suffix.
- Exact example formatting, UTC midnight rollover, invalid path components,
  historical journal replay, role-derived startup identity, and rejection of the
  removed `--router-id` switch have dedicated passing regressions.
- The new hierarchy passed a real temporary Sassaby mount/projection/replay test
  against the updated local Sassaby build. Its directory grammar now supports
  ASCII letters, digits, hyphens, and underscores; dots remain reserved.
- Sassaby `make check`, `make test`, `make test-fuse`, and `make build` passed.
- Blesbok `go test ./...`, `go test -race ./...`, focused role-selection race
  tests, `go vet ./...`, and the binary build passed.

## Durable runs and instruction snapshots

- `go test ./...`: all five packages passed, with the real Sassaby integration
  test enabled using `SASSABY_TEST_BINARY` pointing to the installed binary.
- `go test -race ./...`: all five packages passed. The final observer-order and
  replay-validation adjustments also passed `go test -race ./modelrouter ./runstore`.
- `go vet ./...`, `scripts/build.sh`, shell syntax checks, public-header checks,
  and `git diff --check`: passed.
- Real FUSE test: created its own temporary Sassaby mount, persisted an instruction
  snapshot and events, read their structured projection, replayed without changing
  the contents, and unmounted. Existing mounts were not changed.
- Lifecycle regression: required manifest, initialization snapshot, authenticated
  runtime events, raw persistence while Sassaby is absent, clean shutdown, and
  replay after releasing the run lock passed.
- Storage regressions cover hash/reference/order/path validation, source symlink
  containment, immutable snapshots, independent run IDs, concurrent sequence order,
  sticky raw write failures, projection recovery, and idempotent replay.
- Provider capture tests preserve JSON and SSE responses while removing synthetic
  credentials from stored evidence. A 64 MiB + 1 byte payload is retained without
  the legacy recorder's truncation.
- `scripts/test-install.sh`: mocked public Sassaby clone/ref selection, dependency
  and binary installation, license installation, failed-test refusal, and dry-run
  behavior passed. No real dependency installation or publication was performed.

The FUSE test is opt-in in ordinary test runs. It requires accessible `/dev/fuse`,
`fusermount3`, and an installed Sassaby binary. HTTP tests require loopback access.
Tests use synthetic credentials and fake providers; no paid inference was used.
Runtime evidence is not committed. These checks establish capture/recovery behavior,
not deterministic remote-model reproduction or universal secret detection.

## Initial independent project baseline

- `go test -race ./...`: all four packages passed; 303 top-level tests,
  with no failures or skips. Includes custom-role resolution and fresh report
  directory creation regressions.
- `go test ./...`: passed; configuration/catalog tests exercise the public example.
- `go vet ./...`: passed.
- `scripts/build.sh`: both executables built; LICENSE included in `bin/`.
- Binary smoke test: historical offline catalog validation, custom-role CLI
  resolution, gateway startup, unauthenticated health rejected with 401,
  authenticated health/models returned 200, and graceful shutdown passed.
- Module independence: `go list -m all` lists only Blesbok; no external Go
  dependencies or local module replacements.
- Public header check: all commentable sources carry the MIT notice. Root
  LICENSE exactly matches the public meta license template.
- Credential-pattern review: matches were synthetic fixtures in redaction
  tests; no runtime state or credentials are included in the initial commit.

Tests use fake local providers. No paid inference or live-provider compatibility
validation was performed. The sample configuration and captured catalogs contain
historical model metadata; validate an updated policy before live use.
