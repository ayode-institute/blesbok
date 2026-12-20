#!/usr/bin/env bash
# © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
# SPDX-License-Identifier: MIT
#
# Licensed under the MIT License. See LICENSE in the repository root.
# https://ayode.institute
#
# enqueue-transition.sh — the project transition hook: make the announcement durable.
#
# Hartebeest runs this with the transition envelope on stdin. It does not touch
# the board itself: it enqueues a Nyala job, so a tracker outage costs a retry
# rather than a stopped route. A project that has not enabled its board exits 0
# without enqueuing anything.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
map="$root/.agents/board/transition-map.json"
handlers="$root/.agents/board/transition-handlers.json"

if [[ ! -f "$map" ]]; then
	echo "enqueue-transition: no transition map at $map" >&2
	exit 2
fi

enabled=$(python3 - "$map" <<'PY'
import json, sys
print("true" if json.load(open(sys.argv[1], encoding="utf-8")).get("enabled", False) else "false")
PY
)
if [[ "$enabled" != "true" ]]; then
	exit 0
fi

if [[ ! -f "$handlers" ]]; then
	echo "enqueue-transition: board is enabled but $handlers is missing" >&2
	exit 2
fi

kind=$(python3 - "$handlers" <<'PY'
import json, sys
document = json.load(open(sys.argv[1], encoding="utf-8"))
handlers = document if isinstance(document, list) else document.get("handlers", [])
if not handlers or not handlers[0].get("kind"):
    raise SystemExit("transition-handlers.json declares no handler kind")
print(handlers[0]["kind"])
PY
)
if [[ -z "$kind" ]]; then
	echo "enqueue-transition: transition-handlers.json declares no handler kind" >&2
	exit 2
fi

store=${NYALA_STORE_ROOT:-/home/david-ben-yaakov/eland/registry/_queue}
nyala=${NYALA_BINARY:-/home/david-ben-yaakov/projects/nyala/bin/nyala}
if [[ ! -x "$nyala" ]]; then
	echo "enqueue-transition: no nyala binary at $nyala" >&2
	exit 2
fi
exec "$nyala" enqueue --store-root "$store" --partition board \
	--kind "$kind" --payload - --available-in 0s
