<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# Blesbok

Blesbok is a local, authenticated model-routing gateway written in Go. It routes
OpenAI-compatible chat-completion requests through configured Vercel AI Gateway
and OpenRouter profiles, with ordered, randomized or price-aware selection, provider cooldowns,
and fallback before a response has committed to the client. Blesbok exposes no
MCP server or MCP tool surface; its interface is the loopback HTTP gateway and
the `blesbok`/`validate-models` CLIs.

![A blesbok on Highveld grassland in the Free State, South Africa](https://upload.wikimedia.org/wikipedia/commons/thumb/3/3b/Blesbok_%28Damaliscus_pygargus_phillipsi%29_male_..._%2854272001343%29.jpg/960px-Blesbok_%28Damaliscus_pygargus_phillipsi%29_male_..._%2854272001343%29.jpg)

*A blesbok (Damaliscus pygargus phillipsi) on Highveld grassland in the Free State, South Africa — the species is endemic to that country. Photograph: Bernard DUPONT, CC BY-SA 2.0, via [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Blesbok_%28Damaliscus_pygargus_phillipsi%29_male_..._%2854272001343%29.jpg).*

Blesbok's `modelrouter` library uses only the Go standard library; the gateway's
agent-log lock additionally uses `github.com/ayode-institute/kudu`. Linux is the
supported platform.

## Contents

- [Install](#install)
- [Build and test](#build-and-test)
- [Configure](#configure)
- [Configuration files](#configuration-files)
- [Validate and run](#validate-and-run)
- [Progress and time limits](#progress-and-time-limits)
- [Prompt cache](#prompt-cache)
- [Run storage and directory structure](#run-storage-and-directory-structure)
- [Agent log](#agent-log)
- [Library](#library)
- [Shared review correlation (prototype)](#shared-review-correlation-prototype)
- [Status and versioning](#status-and-versioning)
- [License](#license)
- [About ĀYŌDÈ](#about-āyōdè)

## Install

With Linux, Git, and Go 1.26.3 or newer installed:

```sh
git clone https://github.com/ayode-institute/blesbok.git
cd blesbok
./install.sh
export PATH="$HOME/.local/bin:$PATH"
```

`install.sh` clones `https://github.com/ayode-institute/sassaby.git`, runs its
installer (including FUSE prerequisites), tests and builds Blesbok, and installs
`blesbok`, `validate-models`, and `sassaby` into `~/.local/bin`. Sassaby's installer
may request sudo for system packages. Nothing is mounted or started automatically.
Licenses are installed under `~/.local/share/blesbok/licenses`.

Use `./install.sh --dry-run` to preview or `./install.sh --check` to check the
installed prerequisites, including accessible `/dev/fuse`. `BLESBOK_BIN_DIR`
changes the destination; `BLESBOK_SASSABY_REF` selects a Sassaby revision (default
`main`; use a reviewed commit for reproducible installation).
`BLESBOK_SASSABY_SOURCE` explicitly supplies an existing local Sassaby checkout
instead of cloning. Public repositories are the default installation source.

## Build and test

Install Go 1.26.3 or newer, then run:

```sh
go test ./...
go test -race ./...
go vet ./...
./scripts/test-install.sh
./scripts/build.sh
```

The build produces `bin/blesbok` and `bin/validate-models`, alongside
`bin/LICENSE`. `bin/blesbok` is stamped with the Git revision and build date;
`bin/validate-models` carries Go's VCS revision stamp but no build-date stamp.
Tests use local fake HTTP
providers and do not require credentials or paid inference. The filesystem tests
need a writable, disk-backed home directory; HTTP tests need loopback sockets.
To exercise a real temporary Sassaby mount (unmounted by the test), run
`SASSABY_TEST_BINARY="$(command -v sassaby)" go test ./cmd/blesbok -run 'TestAgentLogOnRealMount|TestAuditWritesNoProjectionToSassaby|TestDurableRunLifecycle' -v`.

## Configure

`examples/agents.json` is an illustrative two-provider configuration with one role,
`assistant`. Its model IDs and context windows come from historical test fixtures;
update them against your providers' current catalogs before live use. Model names
in tests are regression data, not availability promises.

Each provider declares `api`, `base_url`, `api_key_env`, and named `models`.
Each referenced model needs an exact `id`, positive `context_window_tokens`, and
optional request `parameters`. Each role declares `selection` (`preferred`,
`random` or `price`) and a nonempty ordered list of provider/model `choices`. Role
names are application-defined.

`preferred` takes the first eligible choice in configured order. `random`
shuffles once per `-resolve-choice` invocation and once per role for the
gateway's sticky order; neither mode calls an inference provider, although the
optional credential broker may read the local OpenCode service. `price` asks each
eligible provider's own model catalog (`<base_url>/models`) for the model's
CURRENT price and takes the cheapest — input first, then output, then configured
order — so it is the one mode that makes a catalog read at selection time. The
gateway resolves and pins that price-derived order on the role's first request,
then falls back through it in that order; `-resolve-choice` resolves the same
order for the CLI. When at least two choices are eligible, a price it cannot read
is an error rather than a fallback: selecting an unpriced provider would buy at
an unknown price. A role with one eligible choice is selected without a catalog
read. There is no cache yet.

Both the gateway's pinned selection and every `-resolve-choice` resolution with
an observer installed emit a `selection` audit record: the role and mode, every
configured choice with its configured position, eligibility and skip reason, the
effective rank, the chosen provider/profile/model/effort, the ranking criteria
and reason, and — for `price` — each eligible provider's current input and output
price per million with the catalog read time. The gateway writes that record to
its run journal (collection `selection`), so the reason a model was chosen
remains readable after the fact.

Supply credentials through the environment variables named by the configuration:

```sh
export AI_GATEWAY_API_KEY='your-vercel-key'
export OPENROUTER_API_KEY='your-openrouter-key'
export MODELROUTER_AUTH_TOKEN="$(openssl rand -hex 32)"
export MODELROUTER_NO_SERVICE_BROKER=1
```

The optional OpenCode credential broker is enabled unless
`MODELROUTER_NO_SERVICE_BROKER=1` (empty, unset or any other value enables it).
It reads the service registration at `OPENCODE_SOURCE_REGISTRATION`, or
`${XDG_STATE_HOME:-$HOME/.local/state}/opencode/service.json`.
An OpenCode service is not needed for environment-only use.

## Configuration files

Blesbok has no user-level configuration file. `-config <path>` names the agent projection — `providers` and `agents` in one document — that its parent (Klipspringer, or `hartebeest plan`) materializes for the run. Provider credentials come from the environment variables the document names (`api_key_env`), never from the file.

Following the Antelope user-configuration convention, any future Blesbok user configuration must live under `$XDG_CONFIG_HOME/blesbok/` (default `~/.config/blesbok/`), with `config.json` as the primary file. Per-run projections, state, and credentials remain outside user configuration.

Related inputs: `-token-env` names the bearer-token variable (default
`MODELROUTER_AUTH_TOKEN`; `MODELROUTER_API_KEY` is also accepted),
`-attribution-run-id` sets the launch-scoped run, and
`MODELROUTER_COOLDOWN_FILE` names the user-level provider cooldown list read by
`-resolve-choice`. `-trace-dir` is rejected (`-trace-dir is replaced by
-state-root`); in an instruction-bound gateway the trace directory is the raw
run directory, and `MODELROUTER_TRACE_DIR` is only relevant to a library/serve
path without an audit store.

Configuration validation is strict: provider `api` must be exactly
`chat-completions`; `base_url` must be absolute HTTPS without credentials, query,
fragment or trailing slash (plain HTTP only for loopback); `api_key_env` must be
an uppercase environment name; provider/profile/role names match
`^[A-Za-z0-9][A-Za-z0-9._-]*$`. Model `parameters` are allowlisted (`reasoning`,
`temperature`, `top_p`, `max_tokens`, `max_completion_tokens`, `top_k`,
`presence_penalty`, `frequency_penalty`, `seed`, `stop`), with reserved request
keys refused; reasoning keys are `effort`, `enabled`, `max_tokens`, `summary`.
An agent may list each provider at most once; duplicate keys, unknown keys,
missing required keys and trailing JSON are refused. `selection` is required and
must be `preferred`, `random` or `price`.

## Validate and run

Mount the structured store only for agent-log mode; a
journal-only gateway starts without it. Validate the exact configuration against
live provider catalogs and launch:

```sh
./bin/validate-models -config examples/agents.json -report .build/model-validation-report.json
./bin/blesbok -config examples/agents.json -listen 127.0.0.1:8080 \
  -report .build/model-validation-report.json \
  --instructions examples/instructions/manifest.json
```

In normal mode the gateway refuses missing, failed, or mismatched validation
reports. Changing configuration requires a new report. `validate-models` also
accepts `-write-snapshot <path>`, `-json`, `-timeout` (default 30s) and defaults
`-config` to `agents.json` (resolved cwd-relative, then Git-root-relative) and
`-report` to `.build/model-validation-report.json` (empty disables); a
pre-existing report is removed before validating, diagnostics exit `1` and remove
the stale report, and `-offline` refuses when either `CI` or `GITHUB_ACTIONS` is
set. Local offline validation uses `-offline -snapshot <catalog-snapshot.json>`;
an offline report also requires `MODEL_CATALOG_MODE=offline` at launch and is
refused in CI. This explicit local
launch override bypasses report binding entirely; use it only for local testing. The captured snapshot
under `modelrouter/testdata` is for regression tests, not current catalog evidence.

```sh
curl http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer $MODELROUTER_AUTH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"model":"assistant/default","messages":[{"role":"user","content":"Hello"}],"stream":true}'
```

The gateway also exposes `/v1/models`, `/v1/progress/<scope>`, `POST /v1/resume`
and `/healthz`. It binds to loopback and requires a bearer token of at least 16
characters. Run `./bin/blesbok -help` for ready-file publication, parent-process
supervision, tracing, and attribution flags. Positional subcommands are rejected;
`-help` prints Go flag usage and exits `1`, and both executables use exit `0` for
success and `1` for errors (`install.sh` uses `0`, `1`, and `2` for an unknown
option).

`/v1/models` returns `{"object":"list","data":[{"id":"<role>/<profile>",
"object":"model","owned_by":"modelrouter","reasoning":{...},"variants":[...]}]}`;
a chat `model` accepts `<role>/<profile>` or `modelrouter/<role>/<profile>`. The
chat request allowlist is `model`, `messages` (required), `tools`,
`tool_choice`, `parallel_tool_calls`, `stream`, `stream_options`, `temperature`,
`top_p`, `max_tokens`, `max_completion_tokens`, `response_format`, `stop`,
`user`, `metadata`, `store`, `n`, `presence_penalty`, `frequency_penalty`,
`logit_bias`, `seed`, `service_tier`, `prompt_cache_key` and
`safety_identifier`; unsupported fields are refused by name. Responses carry
`X-Modelrouter-Request-Id` and success `X-ModelRouter-Provider`/`-Profile`/
`-Attempts`; errors carry `X-ModelRouter-Attempts`/`-Last-Failure` and
`X-Should-Retry:false` on pin, lifecycle, context-budget and empty-completion
failures. Liveness also accepts `X-Klipspringer-Session-Id`,
`X-Opencode-Session-Id`, and `X-Opencode-Session`.

Optional pin headers `X-Modelrouter-Pin-Provider`, `-Pin-Model`, and
`-Pin-Effort` force a recorded provider/model/effort on `/v1/chat/completions`;
an incomplete or conflicting pin is refused with HTTP 409 (`pin_mismatch` /
`pin_unavailable`, `X-Should-Retry:false`). Replaying bytes from `/v1/resume`
therefore requires resending the recorded pin and the recorded provider, model
and effort travel as `X-ModelRouter-Recorded-Provider`, `-Model` and `-Effort`
headers.

`POST /v1/resume` accepts `{"run":"<run directory relative to the resume root>","req_id":"<recorded call id>"}`
and returns the exact recorded request bytes (400 invalid request/reference, 404
unknown run/request, 405 POST only, 500 payload unreadable/mismatch, 503 no resume
root). `-resume-root` names the root
(default `<state-root>/raw` when `-state-root` is set; without either the
endpoint answers 503). Only the post-content partial-stream terminal error frame
carries a `resume` reference; the pre-content terminal error frame does not.

### Run attribution

A run is attributed at launch, per request, or both:

```sh
# launch-scoped: this process serves one issue for its whole life
./bin/blesbok ... -attribution-issue 42 -attribution-entry-point run_pr_review \
  -attribution-work-path fleet-a/train-7/car-3

# per-request: the caller names the headers the gateway should read
./bin/blesbok ... \
  -attribution-header issue=X-Run-Issue \
  -attribution-header entry-point=X-Run-Entry-Point \
  -attribution-header work-path=X-Run-Work-Path \
  -attribution-header run=X-Run-Id
```

The gateway names no attribution header of its own. `-attribution-header` is
repeatable and maps each slot (`issue`, `entry-point`, `work-path`, `run`) to a
header the caller sends; declare all four or none, because a partial mapping
would leave a slot silently unread, and with none declared no request header is
read at all. Only the reserved headers — `Authorization`, `Content-Type`,
`Content-Length`, `Host`, `X-Modelrouter-Request-Id` and
`X-Klipspringer-Call-Id` — cannot be claimed. A per-request
value overrides the launch-scoped one, and a request that carries context but no
issue falls back to what the launcher declared.

The work path is the caller's position in its own hierarchy — recorded as
provenance, never interpreted here: one to eight `/`-separated levels, each
`[A-Za-z0-9][A-Za-z0-9._-]{0,63}`, 512 bytes in all.

Resolve a configured role without calling an inference provider:

```sh
./bin/blesbok -config examples/agents.json -resolve-choice -role assistant -format json
```

`-resolve-choice` requires `-role`. `-format` supports `selector` (default,
`provider/profile[#effort]`), `fields` (`provider<TAB>profile<TAB>effort`), `flags`
(`--opencode-model ... [--opencode-variant ...]`), and `json` (`role`, `provider`,
`profile`, `model`, `effort`); missing/unknown roles, unknown formats and no
available choice return errors (exit `1`).

`MODELROUTER_*` names and the `modelrouter/role/profile` resolver namespace are
retained for client compatibility. The standalone executable is named `blesbok`.

## Progress and time limits

Before the first content or tool-call delta commits a stream, the gateway allows
15 minutes without new reasoning. Distinct nonempty reasoning text renews this
inactivity window; duplicate frames, role/usage metadata and heartbeats do not.
Reasoning remains buffered until commitment, so it never changes fallback safety.
The audit wrapper preserves streaming flushes, so transport heartbeats reach
the client while provider content is still buffered. A failed flush aborts the
response, immediately cancels upstream work, forbids fallback to another provider,
and retains its error record. Worker containment carries the abort
back to the HTTP handler; an undelivered terminal frame is never recorded as
`stream_error_frame`. Ordinary downstream write errors are also carried back
with their original cause; their terminal frame is recorded as undelivered,
without another write attempt or provider replay.
When the underlying writer does not support flushing, optional `Flush` is a
no-op and no `client_flush` failure is recorded. `FlushError` preserves
`http.ErrNotSupported` for callers that inspect capability errors; actual flush
failures still abort the response and remain recorded.

Transport silence (60 seconds), heartbeat-only traffic (3 minutes), the 16 MiB
pre-content buffer and caller cancellation remain independently bounded.
The streaming transport-idle budget counts only time spent waiting for upstream
reads. Parsing, checked audit persistence, and downstream writes do not consume
that budget. The built-in audit decorator reports its underlying read boundary
through `SetReadWaitObserver(func(bool))`, configured before reading; custom
decorators that buffer or persist inside `Read` must report that same boundary
to exclude their local work. This never credits local work as model progress.
The heartbeat ceiling remains a wall-clock bound during local work, with at most
one final idle interval after heartbeat resets stop. Buffered completion frames
cannot override an expired watchdog.
Caller cancellation, explicit total deadlines, byte limits, heartbeat controls,
and durable-capture failures retain their existing authority.
`modelrouter.Timeouts.NoContentProgress` configures the inactivity interval.
`TotalCallDeadline` is an optional per-attempt hard cap; its default is zero.
Streamed responses separately enforce `Timeouts.StreamBody`, default 64 MiB of
upstream wire bytes per attempt, including SSE framing and reasoning. Zero uses
that finite default; negative or overflow-unsafe values are rejected. This byte
bound applies even while content continues, and is passed into the audit reader
before its first read, limiting oversized frames and read-ahead as well. One
extra byte detects overflow; captured provider bytes never exceed limit + 1.
Capture metadata and encoded storage have additional bounded overhead, so this
is a response-byte bound rather than an exact disk quota. The effective value
is recorded as `stream_body_bytes` in the deadlines record.
Crossing the bound records `response_body_limit`. Before content, the existing
bounded fallback may run; after content, the attempt is a partial stream, the
provider is closed, and committed output is never replayed or marked complete.
Within the byte budget, distinct progress may continue without a time ceiling.
Non-streaming success bodies and provider error bodies also enforce `IdleChunk`
while reading: arriving bytes renew the idle window, and a stalled body is
closed so the normal fallback policy can continue. Audited response buffering
reports underlying byte-arrival timestamps through `LastReadProgress()` so
redaction can retain complete bodies without hiding activity from this watchdog.
A positive explicit cap still terminates the attempt even while progress continues.

## Prompt cache

Providers that support prompt caching charge a cache hit far less than a full
re-prefill, and a long review conversation — a stable prefix that only grows —
is the ideal shape for one. Anthropic caching is OPT-IN: without an explicit
`cache_control` breakpoint nothing is cached at all.

The gateway emits at most ONE breakpoint, at the end of the conversation prefix,
so the NEXT turn can be served from the provider's cache. It walks back from the
newest message to the most recent one that can carry a breakpoint without
changing meaning, and it NEVER rewrites a `tool` message: a tool result's string
content is part of the tool protocol, and in a tool loop the newest message is
usually exactly that. A message that already carries a caller-supplied
`cache_control` is left untouched.

Emission is gated on the resolved API model id (prefix `anthropic/`), not on the
provider id, because one gateway can front both Anthropic and non-Anthropic
models. `BLESBOK_PROMPT_CACHE=off` (also `0`, `false`, `no`) disables emission
without a rebuild; it exists because this is a request-shape change against a
third-party route.

Provider-reported cache and generation counts are recorded on the attempt:

| field | meaning |
|---|---|
| `prompt_tokens_reported` | total prompt tokens reported by the provider |
| `prompt_tokens_cached_reported` | prompt tokens the provider served from cache |
| `prompt_tokens_cache_write_reported` | prompt tokens written into the cache |
| `completion_tokens_reported` | generated tokens |
| `reasoning_tokens_reported` | the reasoning share of the generated tokens |
| `cost_usd` | the provider-reported charge (canonical decimal in the typed lifecycle; float on the attempt record) |

Each is paired with a `_measured` flag: a provider-reported ZERO is a measured
zero, while a frame that carries no count leaves the value unmeasured. Cache
WRITES are kept apart from hits on purpose — a miss that populates the cache is
still billed at full price, so counting writes as hits would report savings that
did not happen. The declared budget share behind the prompt limit is recorded as
`deadlines.context_budget_fraction`.

Because a count at zero is omitted from the row, an addressable read of it
returns NOTHING for a measured zero and for an unreported count alike. Read the
flag beside it to tell them apart: `<count>_measured` present with `<count>`
absent is a provider-reported zero; both absent is nothing reported. A provider
that answers without a usage frame reports nothing at all, so a NON-STREAMING
attempt is always in the unmeasured state — its zero is a placeholder, never a
measurement. That is a gap in the router, not a property of the provider: a
non-streaming completion carries its counts in the response body, which this path
does not parse. Tracked in the consuming backend's issue tracker.

Each provider attempt is also written to the raw journal as a `modelrouter`
row. Historical builds also produced a RUN-LEVEL `@modelrouter` table
(`<run>/@modelrouter`, one JSONL row per attempt) or a `@progress` collection;
**the replay command, Sassaby projector and `projection-v1` writer were removed**.
A new gateway run writes no per-run projection, `@modelrouter` or `@progress`
collection: the raw journal and its attempt rows are the sole evidence authority
and no replay or repair command exists.

For reference, a legacy `@modelrouter` row was addressable as:

```bash
cat '@modelrouter[_last].deadlines.context_budget_fraction'
# a zero count is omitted from the row: read the flag first to tell a measured
# zero from a count the provider never reported
cat '@modelrouter[_last].prompt_tokens_cached_reported_measured'
cat '@modelrouter[_last].prompt_tokens_cached_reported'
cat  @modelrouter._count
cat '@modelrouter[_first]'
```

Legacy tables were owned tables, not projection collections; selection followed
JSONL file order, and Sassaby appended a `{"_metadata":…}` trailer to every
snapshot.

The journal row and its `@events` capture-event were written by builds that
still projected. A new run keeps only the journal row; the raw capture and its
digest chain are unchanged, and nothing is silently migrated.

A record whose marshalled size exceeds 2 MiB is journalled as a
`{"large_record": <payload descriptor>, "encoding": "json", "correlation": …}`
reference instead of inline, and the table row carries that same reference. Such a
row has none of the attempt fields of its own; resolve `large_record` with
`runstore.ReadPayload`, which verifies the descriptor's byte count and aggregate
SHA-256. This is a backstop in the shared writer, not a shape these rows take: the
attempt record is a fixed field set whose only free-text member (`error.message`)
is already bounded, and the largest recorded row measured on a live review mount
was 2,129 bytes.

A caller can set `X-Blesbok-Progress-Scope` to a unique runtime identifier
(16–128 ASCII letters, digits, underscores or hyphens). Authenticated
`GET /v1/progress/<scope>` returns `version`, `key`, `sequence`, `active`,
`reasoningChars`, `contentChars`, `toolArgChars` and `frames`. Distinct nonempty
reasoning, answer text and tool-argument text advance
this sequence, including answer generation after stream commitment. Duplicate
frames, whitespace, tool names/IDs and other metadata do not. Reasoning and
answer/tool text have separate fingerprint domains. Activity alone does not
advance the sequence. An unknown
scope returns zero counters without allocating state. scopes cannot change roles,
are bounded to 64 per gateway, and inactive scopes expire after one hour when a
new request is admitted. The content-fingerprint dedupe map is a hard cap of
100,000 unique fingerprints per scope: beyond it no further sequence advancement
or `progress` row is credited for new fingerprints. Frame-identity counters use
a sliding `IdentitySet` capped at 100,000 that evicts the oldest identity, so
frame/reasoning/content/tool-argument counters continue advancing past 100,000
distinct frames; the per-attempt progress fingerprint map has the same 100,000
hard cap. Retries share deduplication. The scope header is not forwarded to
providers. This counter API exposes no prompt
or generated text. Each advancement is journaled as a `progress` row. A new run
writes no `@progress` Sassaby collection.

The CLI audit transport honors the router's non-streaming success/error body
budgets before buffering response bytes. The router communicates its limit via
`SetReadLimit(int64)` when a transport body implements that optional interface.
The audit wrapper retains at most the limit plus one overflow-detection byte;
continuous provider progress does not bypass the byte bound. Within-limit bodies
retain complete redaction and underlying-byte inactivity tracking.

## Run storage and directory structure

Each run uses the configured agent role named by the required instructions
manifest, validated against `agents.json`. There is no separate router ID or
`--router-id` switch. Requests for another role are refused; launch another
process for that role.

Both stores use the same relative run path:

```text
<host-name>/<utc-date>/<utc-time>-<pid>-<agent-role-name>/
alpha-host/20261126/183605s001122Z-123-implementor/
```

The hostname comes from the operating system, and the PID is the gateway's process
ID. Date and time are captured from one UTC instant at initialization. Dates use
`YYYYMMDD`; times use `HHMMSSsffffffZ` with exactly six microsecond digits.
`s` separates fractional seconds because `.` is reserved for Sassaby field
references. Host and role names must start with an ASCII letter or digit and
contain only ASCII letters, digits, hyphens, or underscores; incompatible names
are refused without silently rewriting them. Use unique hostnames in a shared
store, including across containers. Directory creation is exclusive: an existing
path refuses initialization instead of overwriting evidence.

The event/receipt `run` field contains this full relative path. The compatibility
field `router` now equals the configured role. Historical alphabetic router/run journals remain retained in their original locations and are not moved or rewritten; there is no replay command.
Use an updated Sassaby build supporting `[A-Za-z0-9_-]+` directory components.
The agent-log append explicitly creates the leaf through the validated mount; it
does not rely on implicit directory creation. Directory-creation
failures are counted as publish failures, and the raw journal remains available
for recovery.

A regular non-FUSE directory is accepted for plain-file/test `O_APPEND` append
semantics rather than refused as an unstructured mount.

State defaults to `${XDG_STATE_HOME:-$HOME/.local/state}/blesbok`.
`--state-root` overrides `BLESBOK_STATE_ROOT`. The raw root must be an absolute,
persistent path: volatile filesystems and `.artifacts` directories are refused.
`--trace-dir` is rejected; the instruction-bound gateway's trace directory is the
raw run directory, and `MODELROUTER_TRACE_DIR` is ignored there.

Prepare the parallel structured store before starting a gateway that uses the
agent log. In a separate terminal, keep Sassaby running in the foreground:

```sh
root="${XDG_STATE_HOME:-$HOME/.local/state}/blesbok"
mkdir -p "$root/sassaby" "$root/sassabystore"
sassaby mount "$root/sassaby" --source "$root/sassabystore"
```

`--sassaby-root` may select another absolute Sassaby mount. A regular directory
is never mistaken for a mounted structured store. The ordinary backing directory
must be separate from the mount. Do not edit its files while mounted.

```text
<state-root>/
├── raw/                              ordinary private files; recovery authority
│   └── <host-name>/<utc-date>/
│       └── <utc-time>-<pid>-<agent-role-name>/
│           ├── .lock                 prevents replay of an active run
│           ├── manifest.json         run/role/build/config identity and start time
│           ├── projection-format.json  this build's projection format declaration
│           ├── config.json           complete redacted routing configuration
│           ├── console.log           readable copy of runtime console messages
│           ├── instructions/         immutable initialization snapshot
│           │   ├── manifest.json     resolved sources, hashes, order, references
│           │   └── files/
│           │       └── project/      source ID from the supplied manifest
│           │           ├── role.md
│           │           └── guides/working.md
│           ├── journal/
│           │   └── s<letters>.jsonl   ordered event segments; decision-bearing appends synced
│           └── payload/
│               └── psegments/
│                   └── s<letters>.bin  append-only redacted payload segments
├── sassaby/                          live FUSE mount: agent-log leaf only
│   ├── agentlog-fleet/_leases/       the agent log's Kudu lock
│   └── <project>/<dd>/<dd>/<dd>/<dd>/<project>-<8 digits>/
│       ├── @session                  ready/stop identity rows
│       └── @summary                  the agent's completion summary
└── sassabystore/                     Sassaby-managed physical backing files
    └── ...                             virtual @name is backed by @name.jsonl
```

**No gateway run writes a per-run projection.** The legacy Sassaby
`projection-v1/` tree and replay command were removed (`cmd/blesbok/audit.go`
opens a journal-only store). The raw journal remains the evidence authority; a
run appends `@session` and `@summary` to the agent-log leaf only.

Storage v2 is named by three flags and lives outside the mount:

```text
<storage-root>/
└── <project>/<issue>/
    ├── logs/<run-id>/
    │   └── telemetry/                provider.jsonl, summary.jsonl (Blesbok)
    ├── plans/<run-id>/               declared location, written by other tools
    ├── evidence/<run-id>/            declared location, written by other tools
    └── state/
        ├── liveness.json             Blesbok's atomic snapshot
        ├── supervision.json          Klipspringer's atomic snapshot
        └── …                         ready/launch/config/opencode.db
```

Blesbok's raw journal, payloads and `console.log` stay under
`<state-root>/raw/<host>/<date>/<time>-<pid>-<role>/`; `-storage-root` does not
move them.

`-storage-root` declares that hierarchy on the `@session` ready row; it does not
by itself redirect a write. `-state-dir` selects the directory whose
`liveness.json` Blesbok replaces atomically, and `-log-dir` selects the
append-only telemetry directory. Each flag is independent: if one is absent,
that stream keeps its legacy Sassaby append, so an old launch behaves as before.
`@summary` is always a leaf row, so a new run writes one additional leaf
collection compared with a pre-storage-v2 launch. `-storage-root` without the
other two still publishes the layout but writes telemetry and liveness the
legacy way.

A **legacy projected run's** `@` files have no extension in the mount. The
current raw journal carries the collections `requests`, `errors`, `streams`,
`payloads`, `providers`, `credentials`, `progress`, `selection`, `events`,
`manifest`, `instructions`, `modelrouter` and `lifecycle`, along with `calls`,
`attempts`, `attribution` and `requestids` from the tracing/attribution recorders
and the marked agent-log collections `provider`, `liveness`, `session` and
`summary` when agent-log mode is enabled; pre-storage-v2
captures may also carry older names. A raw event envelope has `version`, `router`, `run`,
monotonically increasing `sequence`, UTC `time`, `collection` and `data`. A
**legacy projected row** instead uses Blesbok's `records.Record` shape described
below. Sassaby adds its own metadata trailer when files are read. Sort by
sequence, not directory listing order. Sequence order describes persistence;
concurrent requests can interleave, and `req_id` correlates their records.

Raw event envelopes retain version 1 and remain the complete evidence authority.
Legacy projected rows use Blesbok's own `schemaVersion: 1` record schema
(`records`): an envelope of `kind`, `recordId`, `eventId`, `streamId`,
`sequence`, `timestamp` and a digest, with exactly one payload — `gateway`,
`model-call`, `provider-attempt` or `capture-event`. The schema names no other
producer and carries no other client's vocabulary; each producer owns the rows it
emits. `captureEvent.artifact` identifies the absolute raw journal path, byte
offset, length and SHA-256 of the exact JSONL record, including its newline.
`records.Verifier` checks that bounded range against an explicitly granted raw
root. Full event bodies and transcripts never appear in Sassaby. Validated
correlation remains inline; unrelated payload fields cannot introduce a review
relationship. External paths are reference strings, not symlinks outside the
mount. Retain raw files at their recorded location.

Each raw journal segment is bounded near 4 MiB and at most 64 events. Global
sequence numbers never reset.

Admission uses a private, disposable on-disk entity index instead of a lifetime
in-memory map: the log holds one compact fact per gateway, call and attempt, and
only its offsets are resident, so memory does not scale with the rows a run
wrote. The index has hard bounds (`records.IndexMaxEntries`, `records.IndexMaxBytes`)
and returns a capacity error rather than growing past them. Candidate state is
reserved before raw commitment and adopted only after the journal commit
succeeds. Actual storage failure remains an error.

The legacy verified replay destination, Sassaby projector and `projection-v1`
writer were removed. Raw records larger than 2 MiB use `large_record` payload
references, and the raw journal remains the sole evidence authority.

Version 2 payload descriptors have ordered `ranges` containing `file`, `offset`,
`bytes` and SHA-256 of each exact range. `files` repeats the ordered path list for
discovery; it must not be concatenated as whole files. Files are relative to the
raw run directory. Concatenate the specified ranges and verify total `bytes` and
aggregate `sha256`; `runstore.ReadPayload` performs these checks. Payload files
under `payload/psegments/` append up to 4 MiB, so small stream fragments share
files. Every range is fsynced before its descriptor may enter the journal. Later
appends preserve earlier ranges; missing, incomplete, changed or escaping ranges
are refused. Unreferenced bytes after a crash remain retained but are not reported
as committed evidence. A damaged committed journal tail is refused explicitly.
New gateway `PayloadRef` values carry version 2 and the complete `ranges`, with no
misleading legacy `file` pointing to a whole shared segment.

Every raw run retains `projection-format.json` with `projectionVersion: 1` for
raw-layout compatibility, but no projection is written or reconstructed.
Existing raw payload readers retain their whole-file descriptor interpretation;
new writes use ranged descriptors. No base64 payload mirror is created.
There is no payload logging truncation limit in the CLI durable recorder. The
optional library's legacy file recorder retains its own existing limits unless
an application supplies durable sinks.

The journal preserves inbound requests (including malformed and unauthorized
ones), HTTP headers with credential values removed, outbound provider requests,
successful and failed provider response bodies, SSE frames, client output,
routing attempts, timings, usage reported by providers, attribution, credential
availability/source, cooldown changes, model-selection choices/ranks and current
provider prices (`selection`), errors, runtime events, and startup snapshots. No
retention deletion or sampling is enabled.

Streaming client-output capture and its byte count describe bytes accepted by
the response writer. Failed writes contribute only their accepted prefix. The CLI
audit keeps pre-write bytes separately as `outgoing_attempt`; `outgoing` contains
only the accepted prefix. A write error followed by a flush abort retains both
causes, while cancellation keeps the original write failure. This
does not prove remote receipt; write or flush failures remain in the call outcome.

### Record sink

An optional second output posts every committed journal line to an HTTP endpoint,
so another process can receive this run's evidence without reading this host's
disk:

```sh
./bin/blesbok -config examples/agents.json ... \
  -record-sink https://collector.example/records \
  -record-sink-token-env COLLECTOR_TOKEN
```

Each post is one JSON body and must answer 2xx:

```json
{"version": 1,
 "run": "<host>/<date>/<time>-<pid>-<role>",
 "hostId": "…",
 "events": "{\"hostId\": …, \"collection\": \"requests\", …}\n",
 "bytes": 123,
 "sha256": "…"}
```

`events` is the journal line exactly as committed and `sha256` covers it, so a
receiver verifies what it stores rather than trusting it. The stream is blesbok's
own record shape: a receiver learns what a row means from its `collection`, and
this project names no other project in it. The bearer token is read from the named
environment variable at post time; it is never a flag value.

**A line may carry `"unprojected": true`** (an agent-log row, below). The receiver
contract for such a line is narrow and additive:

- The envelope is unchanged and its `version` stays `1`: the difference is one
  optional member inside the `events` string. A receiver must not reject a line
  for an unknown top-level member, and still keys a row's meaning on
  `collection` + `data`.
- A marked line has **no projection target**. Nothing in it addresses a
  collection file — no `<run>/<collection>` and no `<leaf>/@<collection>` — and a
  receiver must not write or project a path from one. Its `data` is the leaf
  payload (counters, ids, state), never a projection row.
- The one exception is the `@session` ready row, which declares `leaf` and
  `sassabyRoot`: where THIS gateway wrote the leaf. They state a location, they
  are not projection targets, and a receiver that needs the leaf reads them from
  the ready row of the same run.
- `bytes`/`sha256` still cover the exact `events` string.
- `sequence` remains contiguous across marked and unmarked rows, so a receiver's
  gap detection keeps working.

A sink failure neither fails the request nor stops the run: the raw journal
remains authoritative, the gateway keeps serving, the first failure is logged
once and reported, and the failed line remains in the raw journal for external
re-posting by an operator or tool (there is no automatic redelivery or replay
command). Omitting `-record-sink` leaves a standalone gateway that needs no
collector at all.

### Agent log

An instance that is TOLD which leaf it owns publishes a per-agent log. In
storage v2 its `@session` identity and its completion `@summary` stay in that
leaf of the Sassaby mount, so a fleet reader can total an agent's usage and cost
without opening a journal; liveness and provider telemetry go to the explicit
state and log directories. A launch that names neither keeps the legacy
four-collection leaf.

```sh
./bin/blesbok -config examples/agents.json -instructions manifest.json ... \
  -agent-leaf /mnt/sassaby/orchestrator/00/00/14/91/orchestrator-00001491 \
  -agent-issue-ref ayode-institute/orchestrator#1491 \
  -agent-issue 1491 -agent-instance instance-7 -agent-role agent-reviewer \
  -agent-pid 4242 -agent-step implemented \
  -storage-root "$HOME/eland" \
  -state-dir "$HOME/eland/orchestrator/1491/state" \
  -log-dir "$HOME/eland/orchestrator/1491/logs/<run-id>/telemetry"
```

The leaf, canonical issue, instance and pid are supplied by the launcher; when
both integer issue flags are absent, blesbok derives the issue number from the
leaf (whose four shards and final eight digits must agree with each other). An
explicit `-agent-issue` is checked against `-agent-issue-ref` rather than the
leaf suffix. `-agent-ready-file <absolute path>` records the launcher's readiness
document on the ready row. An absent `-agent-leaf` is the OFF state, exactly as
attribution is opt-in. Nothing else is inferred: an incomplete identity is refused before the
router starts, and one instance serves exactly one issue (an `-agent-issue` that
disagrees with `-attribution-issue`, or an agent log with no issue at all, is
refused with no write). `-agent-issue-ref` is the canonical
`owner/repository#number` every row carries; when neither integer issue flag is
given, the number still comes from the leaf, but the canonical ref is required:
the owner is the one part of the address a leaf cannot encode.

A launcher that cannot know the pid at startup omits `-agent-pid` and passes
`-parent-pid <launcher-pid>` and `-agent-token-env NAME`, the environment variable
holding a control credential.
The gateway then starts **CLOSED**: the ready file is written (the launcher needs
the URL to start the agent), but every route except `POST /v1/agent` answers 503.
The launcher declares the agent once it exists:

```json
{"version":1,"pid":3172090,"start_ticks":"257549173","boot_id":"…"}
```

The declaration is accepted only with the control credential (which is not the
gateway bearer token OpenCode holds) and only for a process that is a descendant
of `-parent-pid`, with the declared start ticks and boot id matching
`/proc/<pid>/stat` and the boot id. The identity is fixed once accepted: the same
declaration is idempotent, a different pid is a conflict. Because the ready row
was written before the pid existed, the declaration appends a `@session` row of
kind `bound` carrying it; the same kind states the native session id when the
first provider request names it and the resolved model when the first attempt
reports it. Each bound row restates every fact known at that instant, so the
newest one is the complete deferred identity. The recorded identity,
not bare `/proc` existence, is what the liveness snapshot later uses for
`alive`/`dead`, so a reused pid cannot be read as the same agent.

An observer — a supervisor judging a step while the worker that produced the
answer is still live — passes `-agent-observer`. It claims a slot scoped to its
own instance, so it publishes beside the worker on the same leaf instead of
replacing it or being refused by it. Every liveness row and snapshot names its
instance, agent and step, and a reader selects its own instance rather than
whatever row the shared destination wrote last.

The launcher can pause, resume and inspect an agent's liveness without changing
its process identity:

```text
POST /v1/agent/pause
POST /v1/agent/resume
GET  /v1/agent/status
Authorization: Bearer <agent control token>
```

The pause/resume routes require `-agent-token-env` and the control credential
(never the gateway bearer token OpenCode holds), accept no change when repeated,
and answer `204 No Content`. While paused, an alive agent publishes state and
verdict `paused` indefinitely, regardless of `-agent-idle-timeout`; the idle
clock is frozen at its pre-pause value and the paused interval is excluded when
the agent resumes, so an unlimited pause never turns into `stalled`. A vanished
process is still `dead`. A deferred launch continues to refuse these routes with
`503` until its agent identity is declared.

`GET /v1/agent/status` uses the same control credential and returns the current
liveness snapshot as JSON without publishing a row or advancing the observer's
clock. It carries the row fields (`state`, `verdict`, `idleMs`,
`lastProgressAt`, `progressSeq`, `sinceStart`, observed `sessionId`/`model`) plus
`alive`, `paused` and `activeRequests`, so a launcher or supervisor can report
current status from the gateway that owns the liveness decision. In the current
production wiring, `activeRequests` is `AgentLogSnapshot().Active`, the active
scope count for the agent-log scope (`progress.begin` once while the agent log is
enabled, closed by `CloseAgentLogScope`); it is normally `1` for the gateway's
lifetime while agent logging is on rather than the number of in-flight
`/v1/chat/completions` requests. A non-zero value while `paused` therefore does
not by itself mean the pause is pending on a running model request; the
pause/liveness gate reports that separately.

Storage v2 keeps **`@session` and `@summary` in Sassaby** and moves the liveness
and provider telemetry streams to the issue tree. Pass all three flags:

```sh
./bin/blesbok ... \
  -storage-root "$HOME/eland" \
  -state-dir "$HOME/eland/<project>/<issue>/state" \
  -log-dir "$HOME/eland/<project>/<issue>/logs/<run-id>/telemetry"
```

| Destination | Rows |
|---|---|
| `<leaf>/@session` (Sassaby) | `ready` (leaf, `readyFile`, `sassabyRoot`, `collections`, `storage`, `liveLink`, instruction digest, environment variable NAMES, and the pid when the launch supplied it), `bound` (the deferred pid, the native session id and the resolved model, as each becomes known), and `stop` (reason, exit code, wall time, lost writes, and the killed-tree count when the launcher reports it) |
| `<state-dir>/liveness.json` | ONE JSON object: state, stream-silence verdict, `progressSeq` (completed turns and completed tool calls), `lastProgressAt` (semantic), `lastProgressKind`/`lastProgressDetail`, `lastActivityAt` (model stream), `streamSeq`, `openTool`/`openToolStartedAt`, `sinceStart` counters (including ended tool calls and turns), `message`, `model`, `idleMs` (stream) + `semanticIdleMs`, lost writes |
| `<log-dir>/provider.jsonl` | `attempt` (route, model, profile, effort, and the measured prompt token count when reported), `delta` (5 s windows: class, frames, characters, cumulative), `finish` (per-class characters and the provider's own terminal frame) |
| `<leaf>/@summary` (Sassaby) | the completion totals at each completed turn: `turns`, `modelCalls`, `toolCalls` when a feed exists, the longest turn, the longest gap between progress changes, cumulative `tokenUsage` prompt/cached/completion/reasoning counts when reported, the sum of provider-reported charges as canonical decimal `costUSD`, and `unpriced` groups (provider, model, prompt, cached, completion) for measured attempts that reported no charge |
| `<log-dir>/summary.jsonl` | a telemetry copy of the same completion rows when `-log-dir` is set |

`liveness.json` is replaced atomically: a temporary sibling is fsynced and
renamed over the target, so a reader sees a complete previous or next snapshot
and never a torn write. The JSONL files are append-only and each row is one
complete line, carrying `srcSeq` and `srcDigest` like a leaf row, so every
telemetry line still cites the journal entry it came from.

The ready row's `storage` block is present only when `-storage-root` is given:

```json
"storage": {
  "root": "/home/user/eland",
  "issueDir": "/home/user/eland/<project>/<issue>",
  "runDir": "/home/user/eland/<project>/<issue>/logs/<run-id>",
  "logDir": "/home/user/eland/<project>/<issue>/logs/<run-id>",
  "plansDir": "/home/user/eland/<project>/<issue>/plans/<run-id>",
  "evidenceDir": "/home/user/eland/<project>/<issue>/evidence/<run-id>",
  "stateDir": "/home/user/eland/<project>/<issue>/state"
}
```

The fields are derived from the leaf's project and issue and the storage root;
the run id comes from the `-log-dir` the launcher named. `logDir` is the run's
log root, which is the contract's `runDir`; Blesbok's own telemetry goes in its
`telemetry/` child. Without `-storage-root` the member is omitted, exactly as a
legacy ready row was written.

**Each flag is independent.** If `-state-dir` is absent, liveness rows keep their
legacy `@liveness` append; if `-log-dir` is absent, provider rows keep their
legacy `@provider` append. The completion `@summary` is always a leaf row,
because it is the fleet's usage-and-cost record; `-log-dir` only adds its
telemetry copy. A launch with none of the new flags therefore writes the same
liveness/provider appends as before, plus the always-present `@summary` leaf row.
Supplying the flags stops the other appends: in v2 the leaf carries `@session`
and `@summary`, and no `projection-v1` directory is created.

Every row opens with the same header: `v`, `ts` (RFC 3339 UTC), the canonical
`issue`, the writer's `run` and `host`, and the instance's `step`, `instance` and
`agent`. The ready row's `collections` names the four agent-log collections this
writer JOURNALS; it is not a claim that all four are appended to the leaf (in v2
only `@session` and `@summary` are). `covers` and `treeKilled` exist in the row
schema but this gateway never populates them; a launcher that needs them writes
its own row. The gateway does not own the agent's process tree, so Klipspringer's
closing `@supervision` snapshot states the teardown. `run` and `host` name the
writing run, not a second copy of the instance. Leaf and telemetry rows add
`srcSeq` and `srcDigest`: the SHA-256 of the journal entry's `data` bytes exactly
as committed. `liveness.json` carries the shared row header but no `srcSeq` or
`srcDigest`; its journal row is the source of truth.

Liveness states are `starting`, `thinking`, `tool_input`, `tool_run`, `idle`,
`paused` and `stopping`; verdicts are `working`, `paused`, `stalled` and `dead`.
`sessionId` and
`model` are observed: the gateway records the session id from the caller's
session header and the resolved route from the first provider attempt, and omits
each until it has seen it. `message` measures the `messages` array the provider
request actually carried — assistant messages as `turns`, the serialized array
as `bytes`, and its content parts attributed to `reasoning`, `tool` or `text`.
It is the gateway's message-level view, not a re-read of the agent's own store. A state change is
published immediately and a tick publishes at least every 10 s, so a watchdog
never waits a cadence to see the agent start working. Semantic progress counts
only completed assistant turns and completed tool calls (read from the
Klipspringer `tools.jsonl` feed when present); stream deltas and heartbeats
remain separately visible in `lastActivityAt`/`streamSeq`, and tool starts only
populate `openTool`/`openToolStartedAt`. `endedToolCalls` stays ABSENT until a
tool-lifecycle feed exists: its absence is stated, never zero-filled, and the
stream-silence verdict never depends on it. The stream idle timeout is
`-agent-idle-timeout` (default 90 m); it does not apply while the launcher has
paused the agent through `/v1/agent/pause`.

The agent log's claim is a **Kudu lock** in its own store at
`<root>/agentlog-fleet`, on the lowercased resource
`agentlog:<owner>/<repository>#<issue>`. Kudu's flat audit history for it is
written beside the mount at
`<state-root>/.kudu-history/sassaby/agentlog-fleet` (derived from the mount and
store basenames); the mount holds only the live lease document. It is
deliberately separate from the
route's `<root>/fleet`: a lock row is not a lease row, so sharing that document
would force every fleet consumer onto the same Kudu schema and share a CAS
target with this writer's 30 s heartbeat. An observer claims
`#observer-<digest>` instead, scoped to its own instance, so it can log beside a
live worker. The gateway acquires the lock before the router
starts, renews it on an independent 30 s heartbeat, verifies it before every
write except the local storage-v2 liveness snapshot (which uses the cached
claim state so registry latency cannot delay its publication), and releases it
on stop. A lock a successor has broken refuses every later write:
the old writer cannot append to the log after its claim was taken. A suspect
lock still holds, and the writer renews before writing. A **denied holder** (`ErrDenied`), a **queue-governed store**
(`ErrQueueRequired` in Kudu v0.7, naming a queued waiter rather than a live
holder), `ErrLockNotSuspect`, and other claim/store initialization errors are
fatal launch refusals; only publish failures after startup are counted as
`logFailures`. A crashed holder's lock is reclaimed by the next instance with
verified same-host proof (a changed boot, or a PID that is gone or reused); a
holder on another host, or one whose proof cannot be verified, stays refused.

A row is journaled marked (`"unprojected": true`) before it is published, so the
raw capture stays complete while no run-tree collection is derived from it. The
four agent-log collections are reserved: `Record` refuses them and `RecordRaw`
refuses every other name. The
`@interventions` collection is not Blesbok's: Eland owns it.

### Permanent process identity

Every run's raw `manifest.json` and its `manifest` journal row include:

| Field | Meaning | Linux source |
|---|---|---|
| `pid` | Modelrouter process ID | `os.Getpid()` |
| `ticksSinceBoot` | Process **start time** in clock ticks since boot, not current uptime | Field 22 of `/proc/<pid>/stat` |
| `bootId` | Kernel boot identifier | `/proc/sys/kernel/random/boot_id` |

These fields are captured at initialization for every run, including runs without
issue attribution. Startup fails if the process identity cannot be read. They
remain in the raw journal after shutdown. Read the run's raw `manifest.json`
directly; it is the authority. A legacy run's projected `@manifest` record, if it
was written by an older build, retains a verified reference:
`@manifest[0]["captureEvent"].artifact` names the raw range to verify and read.
New runs write no `@manifest` projection. The separate `events` row of kind
`initialized` carries only its kind; the manifest holds the identity fields.

To verify a process on the recorded host, compare its current boot ID, then read
that PID's start ticks and require an exact match. PID alone is insufficient
because it can be reused. Use the same PID namespace as the modelrouter;
containers can expose different PID namespaces. A matching identity identifies
the process; inspect its `/proc` state to distinguish running/sleeping processes
from zombies. Permission failures mean unknown, not proof that it has exited.

### Live symlink capability verification

An earlier temporary-mount check, before Sassaby adopted explicit directories,
found that Sassaby refused creation of the
proposed `live/<host>/<pid>-<role>` directory symlink with `EEXIST`. Its implicit
missing-directory placeholders conflict with creating a link at that name, and
the FUSE layer has no symlink-creation handler. Resolving existing backing-store
links does not establish support for creating/removing live links through the
mount. Automatic live-link management is not enabled; it requires a fresh
capability check against the updated Sassaby implementation. No existing mount
or archive was modified by the earlier test.

### Instruction source and initialization snapshot

Commit role instructions, referenced skills/guides, and their manifest in the
application's own Git repository. Blesbok's generic example is
`examples/instructions/manifest.json`; it references `role.md` and its working
guide. Keep proprietary instructions in their owning private repository.

The required `--instructions <manifest.json>` schema is version 1:

- `role`: configured role this router will serve.
- `sources`: unique lowercase-letter `id` (letters only), `root` relative to the manifest or absolute,
  and optional `revision` requiring an exact Git HEAD match. Snapshot metadata
  records the actual Git revision and dirty status when Git is available.
- `files`: unique `id`, source ID, relative `path`, and required SHA-256 of the
  source bytes. The snapshot adds `stored_sha256` and `redacted`.
- `entrypoints`: IDs of the initial role documents.
- `references`: explicit `{ "from": "role", "to": "working" }` edges. Every
  file must be reachable from an entrypoint; unknown targets are errors.
- `order`: every file ID exactly once, declaring the intended loading order.

The launcher must enumerate the **complete reference closure**, including guides
referenced by skills and nested guides. Blesbok validates that declared graph; it
does not infer dependencies from prose or execute instructions. Paths must remain
inside their source root, including after symlink resolution. Missing files,
hash mismatches, escaping paths, invalid graphs, or a mismatched requested Git
revision refuse startup before listening.

Initialization reads and hashes each file, redacts secrets, then publishes the
complete snapshot before accepting requests. Later source edits do not alter it.
A dirty source is allowed and explicitly recorded: the per-file hashes identify
actual bytes even when a Git revision alone cannot. Do not edit or overwrite a
run's snapshot. For changed instructions, start a new run; if the runtime changes
instructions during an existing run, submit the full changed contents and hashes
as a runtime event so the transition is preserved.

A snapshot establishes **availability**, not proof that the runtime read a file.
Blesbok does not inject these documents into prompts. The calling runtime must
load the snapshotted instructions and report actual reads/order, tool calls and
results, harness decisions, and other state that does not pass through the
model gateway. Outbound provider payloads preserve the prompts actually sent.

### Runtime events

Post arbitrary versioned evidence to the same authenticated gateway:

```sh
curl http://127.0.0.1:8080/v1/run/events \
  -H "Authorization: Bearer $MODELROUTER_AUTH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"version":1,"event_id":"read-one","kind":"instruction_read","data":{"file_id":"working","sha256":"<stored hash>","order":2}}'
```

`version`, nonempty `event_id`, nonempty `kind`, and JSON `data` are required;
`request_id` is optional. Kinds are application-defined, for example
`instruction_read`, `instruction_update`, `tool_call`, `tool_result`, or
`checkpoint`. A 202 response means the redacted event is durable in the raw
journal and returns its router/run identity. Retrying can produce duplicates;
consumers can deduplicate by the caller's stable `event_id`. Arbitrary data is
stored as `data_json`, a complete JSON string, so external object keys cannot
violate Sassaby's restricted key grammar.

### Durability, secrets, and recovery

Payload bytes are fsynced before forwarding recorded requests/responses or
acknowledging events. The `payloads` and `streams` journal index rows are written
through the page cache, so a crash can lose the descriptor while leaving the
payload bytes unreferenced; decision-bearing collections keep the synced append.
A raw persistence or redaction failure marks the run failed;
further requests are refused and provider work is stopped at the next persistence
boundary. Inspect stderr, correct the storage problem, and start a new run.
Sassaby or telemetry failures do not discard raw events: the raw journal remains
authoritative. A failed agent-log publish is counted (`logFailures`) and never
aborts a model call. No Sassaby projection is written, so there is nothing to
rebuild for a new run, and the legacy replay command has been removed. Payload
evidence stays exclusively in raw storage. Version 2 `ranges` identify exact
bytes in shared payload segments; legacy `files`/`sassabyFiles` descriptors
remain validated and readable through `ReadPayload`. Overlapping descriptors
remain independently verifiable, including different ranges sharing the same
segment filename. Keep raw evidence in your backup policy.

Raw means protocol evidence before analytical transformation, **after redaction**.
Gateway/provider credential values, sensitive HTTP headers, and recognized secret
fields are removed. Use `--redact-env NAME,OTHER_NAME` for additional known secret
values, including secrets in instruction sources. Do not put credentials into
prompts. Unknown secrets or secrets split across separate protocol events cannot
be guaranteed detectable; keep all stores private and out of Git.

Durability applies to data Blesbok observes and successfully syncs. It cannot
recover upstream data never received, data lost in a crash before syncing, or
external runtime actions never reported. Requests, non-streaming provider bodies,
and individual SSE frames are buffered for complete redaction; unusually large
inputs require corresponding memory. The durable capture and synchronous journal,
telemetry and atomic snapshot writes add I/O latency. SSE is forwarded frame by
frame after persistence.
Reconstruction supports analysis of captured inputs/outputs and decisions; it
cannot guarantee deterministic reproduction of a remote model's answer.

## Library

Import `github.com/ayode-institute/blesbok/modelrouter` to use routing directly
in a Go application, or launch the `blesbok` binary as an HTTP gateway.

The importable packages are documented in full on pkg.go.dev:

| Package | What it provides |
|---|---|
| [`modelrouter`](https://pkg.go.dev/github.com/ayode-institute/blesbok/modelrouter) | Routing, streaming guards, context/output budgets, cancellation, provider availability and cooldowns, credential resolution, catalog validation and diagnostics |
| [`runstore`](https://pkg.go.dev/github.com/ayode-institute/blesbok/runstore) | The raw journal, redacted payload capture and journal-only lifecycle admission |
| [`records`](https://pkg.go.dev/github.com/ayode-institute/blesbok/records) | The schemaVersion-1 record envelope, correlation wire value, lifecycle transitions and verifier |
| [`durableroot`](https://pkg.go.dev/github.com/ayode-institute/blesbok/durableroot) | Persistent-path validation |

Blesbok carries **no role set, and names no role of any client**. A role name is the
client's definition, not the router's: the same library serves any application's
taxonomy, and adding, renaming or removing a role never requires a library release.
A client that checks its own role set does so where its taxonomy lives. Every role
name in this repository's examples and tests (`assistant`, `router`,
`orchestrator`, `planner`, `implementer`, `fixer`, `reviewer`) is illustrative
vocabulary, chosen to prove the library is role-agnostic — never a real agent's
name.

`modelrouter.Timeouts` defaults include `Dial` 10s, `FirstByte` 120s, `IdleChunk`
60s, `HeartbeatCeiling` 3m, `TotalCallDeadline` 0 (optional hard cap),
`ErrorBody` 1 MiB, `ResponseBody` 16 MiB, `StreamBody` 64 MiB,
`PreContentBuffer` 16 MiB, `ContextBudgetFraction` 0.8 and `NoContentProgress`
15m. An invalid timeout set is not partially applied: `NewRouter` falls back to
the whole default set and reports `TimeoutProblem` (also recorded as
`timeout_problem` in `GatewayDeadlines`). Prompt size is estimated as serialized
bytes/2; a prompt over `context_window_tokens × ContextBudgetFraction` is refused
locally as `prompt_over_context_budget` (HTTP 422) with no provider dispatch.
Reasoning profiles raise the completion budget to the `MaxOutputBudget` floor
(128000), and all completion budgets are clamped to that ceiling.

## Status and versioning

`v0.x`, pre-release. The gateway and the library are in use and the run journal's
record format is versioned, but no compatibility promise is published yet: a
breaking change may land in a minor release, and its commit message says so.

Report problems against the current `main`. [SECURITY.md](SECURITY.md) states what
is supported and how to report a vulnerability privately.

## Shared review correlation (prototype)

An authenticated chat request may carry one `X-Klipspringer-Correlation` header.
Its JSON uses the version-1 `Correlation` wire value this gateway carries:
`mode: review` requires `reviewId`, `segmentId`, and `callerRequestId`.
Blesbok validates it against its own schema before reading the body or contacting a
provider. Duplicate values, unknown fields, invalid IDs, and future versions
are rejected. An absent header is explicitly `unattributed` with reason
`not-supplied`; no review relationship is guessed.

Klipspringer owns the review and supplies these IDs on each request. Blesbok owns
its call, fallback attempts, and terminal result: their diagnostic records keep
the same correlation value and Blesbok request ID. The raw request journal retains
a compact correlation row before dispatch. Correlation grants no authority and
is not forwarded to the external provider. New capture rows use Blesbok's own
record envelope, including correlation and verified raw references. The typed
model-call/provider-attempt lifecycle is described below. Coordinator review
publication and the joined recovery view remain separate delivery work.


### Typed gateway and model-call lifecycle

The instruction-bound server publishes schema-version-1 gateway, model-call and
provider-attempt records before admitting provider work. Blesbok assigns each
entity its own identifier. Requests preserve the authenticated correlation value;
standalone traffic remains explicitly unattributed. Provider fallback produces a
new attempt linked to its predecessor, and transport success is never a review
verdict. Provider-attempt records carry measured `Input`, `Cached`, `Output` and
`Reasoning` counts and `costUSD` when measured, with unmeasured values remaining
explicitly unknown; call-level aggregates remain explicitly unknown, and
cache-write counts stay on the attempt record because the typed schema has no
such field. Complete provider usage evidence remains in the referenced raw
capture.

The private raw journal commits typed records before any consumed projection;
the storage-v2 gateway configures no projection, so the journal commit is the
whole publication and lifecycle admission is derived from it. There is no
projector configuration and no replay command. New typed publications refuse for
the lifetime of that process; a failure after provider work returns a lifecycle
error without replaying that work, and raw evidence remains in the journal. A
gateway with unresolved calls cannot declare successful shutdown.

Before response commitment, a lifecycle publication failure returns HTTP 500
with code `lifecycle_publication_incomplete`, the constant message
`model lifecycle publication incomplete`, and `X-Should-Retry: false`. Wrapped
lifecycle failures receive the same classification. A committed response keeps
its existing status and delivery semantics; provider work is never replayed.
The existing checked error recorder uses the same category and optionally adds
`lifecycle_failure` with the first failed publication's `stage`, safe `cause`,
`gateway_id`, `record_id`, and original validated `correlation`. Later refused
requests keep their own outer request/correlation fields and retain that original
failure identity. Stage is the entity kind plus lifecycle state. Cause uses
`record_` plus the schema's error class, named I/O/transport classes,
or `unknown`; raw sink error text and paths are never copied. Existing provider
failure details remain separate. A failed diagnostic write still increments the
visible dropped-record counter; it cannot restore admission or change a failure
into success. Legacy projection capacity is governed by available storage and the
bounded per-record, per-collection and per-attempt controls described above.

Lifecycle metadata uses the shared schema and cannot be supplied through generic
capture admission. Metadata requiring redaction is refused before persistence so
opaque identifiers cannot silently change. The lifecycle writer validates each
transition and its bounded dependency closure; unrelated completed calls do not
multiply per-write validation work. Typed lifecycle and compact diagnostic rows
share the same continuous writer sequence without an aggregate lifetime quota.
Each model call still has at most 64 attempts, and per-record, reference, payload
and response-stream bounds remain enforced. A publication or storage failure
stays visible on that handle and there is no replay command to clear it.
Admission adds synchronous journal work and no projection work.

Non-streaming HTTP calls remain active until client write and flush settle;
short writes and flush failures cannot publish a successful model call. Direct
library calls complete when their response is returned. Local context-budget
refusals are recorded as refused attempts with no provider dispatch. Lifecycle
timestamps never move backward within a gateway, even if the wall clock does.

Set `SASSABY_TEST_BINARY` when running tests to exercise the agent log on a
disposable real mount and to prove a new journal-only run leaves that mount
untouched. Startup needs no mount when no agent log is configured.

Raw run directories retain their existing hostname/date/run layout. The source
machine ID is never persisted. New capture envelopes retain the opaque host ID
for provenance. An envelope lacking this identity is refused by verification;
its retained raw files are not rewritten or deleted.

## License

MIT; see [LICENSE](LICENSE). Source headers carry the ĀYŌDÈ notice and
`SPDX-License-Identifier: MIT`. Third-party notices are preserved in
[THIRD-PARTY-NOTICES.txt](THIRD-PARTY-NOTICES.txt). See
[CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).

## About ĀYŌDÈ

ĀYŌDÈ is a public benefit corporation dedicated to advancing youth through
opportunities in digital education. As part of that public mission, we develop our
internal tooling in the open and release it under the [MIT License](LICENSE), so
that what we build for our own programs can be inspected, reused and improved by
anyone.

This project is one of the components we have chosen to release; our educational
platform and client applications are proprietary. Learn more at
[ayode.institute](https://ayode.institute).
