<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# Validation

Validated on Linux/amd64 with Go 1.27.3 on 2026-11-26.

## Storage v2 (current behavior)

Current cleanup: the legacy `blesbok replay` command, verified replay destination
and Sassaby per-run projection writer were removed. A gateway run is journal-only;
no `projection-v1/` tree is written, and `projection-format.json` remains in raw
runs only for layout compatibility. Historical sections below describe earlier
deliveries.

Validated on Linux/amd64 with Go 1.27.4 on 2026-12-08.

- The gateway opens a journal-only run store: `cmd/blesbok/audit.go` no longer
  installs `runstore.SassabyProjector`, and `runstore.RecordLifecycle` admits a
  typed record with no projector. No `projection-v1/` directory is created by a
  gateway run.
- The agent log keeps `@session` in the leaf. With `-state-dir` it replaces
  `state/liveness.json` atomically; with `-log-dir` it appends
  `provider.jsonl` and `summary.jsonl`. Each flag is independent, and an absent
  flag preserves that stream's legacy Sassaby append.
- A `@session` ready row carries a `storage` block (root, issueDir, runDir,
  logDir, plansDir, evidenceDir, stateDir) when `-storage-root` is supplied, and
  omits it otherwise.
- `@interventions` is untouched; Eland owns it.

Regressions added here:

| Fixture | Pins |
|---|---|
| `TestJournalOnlyStoreAdmitsLifecycle` | a nil projector commits lifecycle and updates the derived admission index with no projection body |
| `TestDurableRunNeedsNoSassabyProjection` | startup succeeds with an absent mount, records a journal lifecycle row, and writes no `projection-v1` |
| `TestAuditWritesNoProjectionToSassaby` (opt-in, `SASSABY_TEST_BINARY`) | a real mount is left untouched by a journal-only run |
| `TestAgentLogStorageV2RoutesTelemetryAndWritesNoProjection` | only `@session` in the leaf; provider/summary JSONL; one `liveness.json` object; no projection under the mount |
| `TestLivenessSnapshotReplaceIsAtomic` | a concurrent reader never observes a torn snapshot and no temporary file remains |
| `TestAgentLogStorageBlockWithoutLogDirectory` | the storage block is derived from the leaf and root, with state defaulting to `<issue>/state` |
| `TestAgentLogStorageV2ClaimReadsLivenessSnapshot` | a v2 claim is refused while live and replaceable after stop |
| `TestLivenessSnapshotPublishesWithoutClaimVerification` | a blocked Kudu Verify does not delay the local liveness snapshot; a lost claim still refuses it |

Commands and results:

| Command | Result |
|---|---|
| `gofmt -l .` | empty |
| `go vet ./...` | exit 0 |
| `make check` (`gofmt`, `go vet`, `go test ./...`) | pass |
| `go test ./...` | all six packages pass |
| `go test -race ./...` | all six packages pass |
| real FUSE suites (`SASSABY_TEST_BINARY=<build> go test ./cmd/blesbok ./runstore`) | pass; the journal-only audit leaves the mount empty |

Cross-repository assumptions:

- `storage.logDir` is the run's log ROOT (`<issue>/logs/<run-id>`), matching the
  shared contract example; Blesbok's telemetry is the `telemetry/` child named
  by `-log-dir`. Readers that want the JSONL files join `telemetry/`.
- The run id in the storage block comes from the launcher's
  `-log-dir <issue>/logs/<run-id>/telemetry`. Without one, the block names this
  gateway's own run leaf under `<issue>/logs/`, so every member remains
  issue-scoped but is not the Hartebeest run.
- The v2 liveness snapshot is ONE file per issue, shared by a worker and its
  observers. A claim is only decided by a snapshot naming its own instance; a
  snapshot naming another instance is not evidence of death.

Historical sections below describe earlier deliveries and their measurements;
where they say a gateway run publishes four Sassaby collections or a
`projection-v1` tree, that is the legacy behavior storage v2 removes.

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
  LICENSE exactly matches the project MIT template.
- Credential-pattern review: matches were synthetic fixtures in redaction
  tests; no runtime state or credentials are included in the initial commit.

Tests use fake local providers. No paid inference or live-provider compatibility
validation was performed. The sample configuration and captured catalogs contain
historical model metadata; validate an updated policy before live use.

## Agent log: per-agent Sassaby records in one leaf (blesbok#1 + blesbok#2)

Validated on Linux/amd64 with Go 1.27.4 on 2026-12-07.

### What the change publishes

An instance launched with `-agent-leaf` writes four collections into its issue
leaf: `@provider` (attempt, 5 s delta windows, finish), `@liveness` (state,
verdict, counters), `@session` (ready, stop) and `@summary` (one row per turn).
Each collection is ONE Sassaby file appended through the mount's own `[_count]`
selector. Each row is journaled first, marked `unprojected`, and only then
appended; the leaf row's `srcDigest` is the SHA-256 of the journal entry's `data`
member exactly as committed, so the provenance is checkable from durable bytes
alone (`TestCanonicalPayloadIsTheJournalDataMember`).

### Commands and results

| Command | Result |
|---|---|
| `gofmt -l .` | empty |
| `go vet ./...` | exit 0 |
| `make check` (`gofmt`, `go vet`, `go test ./...`) | pass |
| `go test ./...` | `cmd/blesbok` ok 17.7 s, `cmd/validate-models` ok 1.5 s, `durableroot` ok 0.004 s, `modelrouter` ok 20.0 s, `records` ok 0.010 s, `runstore` ok 13.1 s |
| `go test -race ./...` | all six packages pass (see the commit's evidence note) |
| `go build ./...` | ok |

`make check` is new: this repository had no Makefile, so the three commands the
contributor guide names had no single name to invoke. The target adds no check of
its own, and `make race` runs the detector separately.

### Fixtures

Every fixture named here is in this change and is red at `b697aed`, which is the
reviewed head: the symbols it exercises do not exist there, so the fixture cannot
compile, let alone pass. The burden of "nothing else changed" is carried in the
other direction, by the pre-existing suites, which pass unchanged at both heads
(the only pre-existing assertion touched is the progress-scope fixture's
`strings.Contains(body, "reasoning")`, which now matches the legitimate field name
`reasoningChars`; it asserts on the observed payload instead).

| Fixture | Pins |
|---|---|
| `TestClassifyDelta*`, `TestIdentitySet*` | one class per field, runes not bytes, malformed is an error, identity (not payload) decides |
| `TestDeltaObserverSeesOneFramePerEvent` | a multi-line event is ONE frame; a comment-only event is a frame with no output; an identical payload on a distinct frame counts again; ordinals are per event |
| `TestFrameCountMatchesTheAuditBlockRule` | the agent log's frame count equals the audit's own block rule over the same bytes (F4b) |
| `TestProgressIdentityGateCountsFramesNotPayloads` | the identity gate counts work twice, the same frame once, and never advances `sequence` |
| `TestProgressSnapshotCarriesClassCountersAdditively` | the wire keeps every existing field and adds the four |
| `TestCanonicalPayloadIsTheJournalDataMember` | `sha256(journal data) == row.srcDigest`, canonical form idempotent, `<>&` escaped, provenance absent from the payload |
| `TestCanonicalPayloadRefusesWhatTheRowCannotCarry` | non-object, `payload`/`large_record` at any depth, `srcSeq`/`srcDigest` |
| `TestRecordRawIsTheOnlyWayIntoTheAgentLog` | the four collections are marked-only, and only they may be marked |
| `TestRecordRawProjectsNothing` | a marked row leaves the live run tree byte-identical |
| `TestReplayExcludesMarkedRowsAndRefusesAMissingMarker` | replay publishes no agent-log collection, the `@events` stream carries none, and a marked row that lost its marker is REFUSED (F11/F11c) |
| `TestAppendCollectionAppendsOneRowPerWrite` | two appends, two lines, ONE file, exact bytes |
| `TestAppendCollectionRefuses` | unknown collection, relative root, leaf outside the root, `@` component in the leaf, non-canonical row, two rows in one write, empty row |
| `TestRecordSinkForwardsMarkedRowsVerbatim` | marked lines delivered verbatim, contiguous `sequence`, `bytes`/`sha256` cover the line, marker present, no projection target, closed member set |
| `TestCheckMountRoot*`, `TestCheckLeaf*`, `TestCheckDeclaredLocations*` | the root and leaf grammars, the dot-leading component the default root has, the run-id refusal on both declared members |
| `TestAgentLogReadyRowDeclaresBothLocations` | the ready row's declared `leaf`/`sassabyRoot` are the validated pair, `covers` is the four bare names, and the journal row is marked |
| `TestAgentLogLivenessStatesAndVerdicts` | `starting → thinking → tool_input → idle`, `stalled` at the idle timeout, `dead` on a vanished pid at zero idle, `endedToolCalls` absent |
| `TestAgentLogClaimIsAKuduLock` | the worker holds the issue's Kudu lock, no `_locks` directory exists, a live claim is refused, and a released one is replaceable |
| `TestBrokenClaimRefusesWrites` | a broken lock refuses every later write, increments `logFailures`, and records the loss |
| `TestDeadHolderIsReclaimed` | a held lock whose holder is provably gone is reclaimed by the next instance with verified same-host proof |
| `TestAgentLogWriteFailureIsCountedNotFatal` | a lost write increments `logFailures` and never aborts the call |
| `TestAgentLogOneIssueRule` | zero issues refused, two different issues refused, either input accepted alone |
| `TestAgentLogWindowsSumToTheFinishRow` | `finish.chars` equals that request's own window sum, `cumulative` comes from the scope, the terminal is the provider's frame |
| `TestAgentLogOnRealMount` (opt-in, `SASSABY_TEST_BINARY`) | append through `[_count]`, one file per collection, the watchdog's boundary selector, the Kudu lock acquired and released through the mount, and the digest read back through the mount |

### Measured on a live mount (the plan's K3 capability question)

Validated on 2026-12-07 against a Sassaby build of the current source
(`github.com/ayode-institute/sassaby` at `eb814f8`, built on this host), through
`SASSABY_TEST_BINARY=<build> go test ./runstore ./cmd/blesbok`. `TestAgentLogOnRealMount`
probes the capabilities FIRST and fails with a named capability message when one is
missing, so a pin that cannot support the agent log says so instead of failing an
assertion later.

| Capability | Result |
|---|---|
| nested `mkdir -p` through the mount (the leaf tree) | works |
| append through `<leaf>/@<collection>[_count]` | works; `._count` grows by exactly one per write |
| the directory entry the append creates | one file per collection, WITHOUT the selector suffix: `@provider`, `@liveness`, `@session`, `@summary` |
| boundary selector the watchdog reads (`@liveness[_last].verdict`, `@provider[_last].kind`) | works |
| positional reads (`@provider._last`, `@provider[N]`, `._count`) | works |
| Kudu lock acquire / renew / release through the mount (`agentlog-fleet/_leases`) | works |
| `srcDigest` read back through the mount | equals `sha256` of the journal entry's `data` member |

Two things this measurement CHANGED in the implementation, both found only by
running it:

1. **A `[_count]` selector refuses `O_APPEND`** (`store.Open`: "O_APPEND on a
   selected reference" is `EINVAL`). The selector IS the append, so the append now
   opens `O_WRONLY|O_CREATE|O_TRUNC` on a mount (where `O_TRUNC` has no truncating
   meaning and is how a writer asks for no read-back into memory) and keeps
   `O_APPEND` in an ordinary directory, where alone it makes a second write a
   second row. `appendOpenFlags` is capability detection, not a semantic fallback:
   the plain-directory branch exists for fixtures only.
2. **Directory fsync through the mount fails `EOPNOTSUPP`.** The mount owns its own
   durability (the store fsyncs the collection and the directory it created), so
   `AppendCollection` syncs the DIRECTORY only off a mount; a sync that failed the
   append after the append had succeeded would have made every row look lost.

**Host finding, for the launcher's owner.** The Sassaby binaries installed on this
host predate the source fix and lack the boundary selectors:
`/usr/local/bin/sassaby` (2026-11-26 05:09) refuses a nested `mkdir` through the
mount at all, and `~/projects/sassaby/bin/sassaby` (2026-11-26 18:58) appends
correctly but returns `EINVAL` for `[_last]`, `._last`, `[_first]` and `._first`
(a fresh build of `eb814f8` serves all of them). A watchdog reading
`@liveness[_last].verdict` therefore needs a build of `eb814f8` or later; the
installed binaries were left untouched.

### Owner decisions recorded

- **Rotation: none, decided.** One collection file grows for the life of a run,
  bounded by the publish cadence rather than by size. The operator accepted this on
  2026-12-07 (§9/§11's recorded risk, not a capability claim).
- **K3: closed by measurement** — the capabilities in the table above are proven on
  a live mount, so the criteria merge with evidence rather than as
  capability-blocked.
- The tool-lifecycle feed (`endedToolCalls`, state `tool_run`) is owned outside
  this repository. The row omits the field, and the verdict does not depend on it.

### Deviations from the plan's wording (recorded, not silent)

1. **The leaf is absolute and shard-shaped.** `CheckLeaf` accepts
   `<root>/<project>/<dd>/<dd>/<dd>/<dd>/<project>-<8 digits>` — the form the
   launcher already supplies and requires (klipspringer's `registry-leaf` is
   validated absolute at its own boundary), and the plan's D6 said "relative".
   The mount root is therefore a CONTAINMENT check (`AppendCollection` refuses a
   leaf outside it) rather than a join base. Both declared members are still
   checked once, together, against this run's id.
2. **The content gate keeps its own fingerprint.** D1 asks
   `reasoningProgress.observe` to delegate to `ClassifyDelta`; it does not, because
   its content fingerprint is the pinned `/v1/progress` semantic (VO3) and the
   class counts need the per-frame identity that fingerprint deliberately does
   not carry. Counts come from `ClassifyDelta`; `Sequence` remains the content
   gate's alone.
3. **The attempt row is written when the attempt's facts exist**, i.e. at its end,
   immediately before its finish row. The plan does not fix an ordering within an
   attempt, and the fields an attempt row carries (`route`, `model`, `profile`,
   `effort`, reported prompt tokens) are only all known then.
4. **The agent log's claim is a Kudu lock** in its own store at
   `<root>/agentlog-fleet`, resource `agentlog:<owner>/<repository>#<issue>` (an
   observer appends `#observer-<digest>`). The route's lease store is
   `<root>/fleet`; the lock stays out of it because a lock row is not a lease row
   and a shared document would put this writer's 30 s heartbeat on the same CAS
   target as every route lease.
5. **`-agent-session` is REMOVED.** D11's closed row schema has no member for a
   session id and F13 asserts each row's member set exactly, so the value would
   have had nowhere to go and the flag would have been accepted and silently
   discarded. The instance id is the launch identity; the caller's session/run
   identity is `-attribution-run-id`. Re-adding it means adding `session` to the
   ready row, to D11's closed set and to F13's expectation in one change.
6. **`-agent-model` and the ready row's `model` are REMOVED.** D5 allowed a
   declared model, inferred from the role's config when the flag was absent. A
   declared value that can disagree with the model an attempt actually resolved is
   a source of error, not a label: a fallback serves a different provider/model,
   and the declaration would then be wrong exactly when the run was interesting.
   The model is recorded where it is MEASURED — the resolved `model` on each
   `@provider` attempt row, and the provider's own terminal frame — and nowhere
   else. A launcher that needs to record what it launched with keeps that in its
   own launch record.
