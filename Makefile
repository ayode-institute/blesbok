# © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
# SPDX-License-Identifier: MIT
#
# Licensed under the MIT License. See LICENSE in the repository root.
# https://ayode.institute

# Validation scaffolding, nothing else. Blesbok has no build system: `go build`,
# `go vet` and `go test` are the whole toolchain, and CI runs them directly. This
# target exists so the three checks the contributor guide names have ONE name to
# invoke, and so `make check` cannot silently mean something else in one checkout.

GO ?= go

.PHONY: check
check:
	@unformatted="$$(gofmt -l .)"; \
	if [ -n "$$unformatted" ]; then \
		echo "gofmt reports unformatted files:"; echo "$$unformatted"; exit 1; \
	fi
	$(GO) vet ./...
	$(GO) test ./...

# The contributory guide also asks for the race detector. It is separate because
# it is slower, and because a failing race is a different kind of finding.
.PHONY: race
race:
	$(GO) test -race ./...
