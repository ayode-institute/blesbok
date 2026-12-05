#!/usr/bin/env bash
# © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
# SPDX-License-Identifier: MIT
#
# Licensed under the MIT License. See LICENSE in the repository root.
# https://ayode.institute

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
mkdir -p bin
build_revision="$(git rev-parse --verify HEAD 2>/dev/null || printf 'unknown')"
build_date="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
go build -trimpath -ldflags "-X main.buildRevision=$build_revision -X main.buildDate=$build_date" -o bin/blesbok ./cmd/blesbok
go build -trimpath -o bin/validate-models ./cmd/validate-models
cp LICENSE bin/LICENSE
