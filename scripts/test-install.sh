#!/usr/bin/env bash
# © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
# SPDX-License-Identifier: MIT
#
# Licensed under the MIT License. See LICENSE in the repository root.
# https://ayode.institute

set -euo pipefail
project_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
fixture=$(mktemp -d)
trap 'rm -rf -- "$fixture"' EXIT
mkdir -p "$fixture/project/scripts" "$fixture/mock"
cp "$project_dir/install.sh" "$project_dir/LICENSE" "$fixture/project/"
cp "$project_dir/scripts/build.sh" "$fixture/project/scripts/"
export INSTALL_TEST_LOG="$fixture/calls"
cat > "$fixture/mock/git" <<'MOCK'
#!/usr/bin/env bash
set -eu
printf '%s\n' "$*" >> "$INSTALL_TEST_LOG"
if [[ $1 == clone ]]; then
  destination=${@: -1}
  mkdir -p "$destination"
  printf 'synthetic license\n' > "$destination/LICENSE"
  cat > "$destination/install.sh" <<'DEPENDENCY'
set -eu
mkdir -p "$SASSABY_BIN_DIR"
printf '#!/bin/sh\nexit 0\n' > "$SASSABY_BIN_DIR/sassaby"
chmod +x "$SASSABY_BIN_DIR/sassaby"
DEPENDENCY
elif [[ $1 == rev-parse ]]; then
  printf 'testrevision\n'
fi
MOCK
cat > "$fixture/mock/go" <<'MOCK'
#!/usr/bin/env bash
set -eu
printf 'go %s\n' "$*" >> "$INSTALL_TEST_LOG"
case "$1" in
 env) printf 'go1.26.3\n' ;;
 test) [[ ${INSTALL_TEST_FAIL:-0} == 0 ]] ;;
 build)
  while [[ $# -gt 0 ]]; do
    if [[ $1 == -o ]]; then printf '#!/bin/sh\nexit 0\n' > "$2"; break; fi
    shift
  done ;;
esac
MOCK
chmod +x "$fixture/mock/"*
export PATH="$fixture/mock:$PATH"
export BLESBOK_BIN_DIR="$fixture/output/bin"
unset BLESBOK_SASSABY_SOURCE
BLESBOK_SASSABY_REF=reviewed bash "$fixture/project/install.sh" > "$fixture/output.log"
for binary in blesbok validate-models sassaby; do test -x "$BLESBOK_BIN_DIR/$binary"; done
grep -q 'clone -- https://github.com/ayode-institute/sassaby.git' "$INSTALL_TEST_LOG"
grep -q 'checkout --detach reviewed' "$INSTALL_TEST_LOG"
test -f "$fixture/output/share/blesbok/licenses/SASSABY-LICENSE"
export BLESBOK_BIN_DIR="$fixture/failed/bin"
if INSTALL_TEST_FAIL=1 bash "$fixture/project/install.sh" > "$fixture/failed.log" 2>&1; then
  echo 'Installer ignored failed tests' >&2; exit 1
fi
test ! -e "$BLESBOK_BIN_DIR/blesbok"
export BLESBOK_BIN_DIR="$fixture/dry/bin"
bash "$fixture/project/install.sh" --dry-run > "$fixture/dry.log"
test ! -e "$BLESBOK_BIN_DIR"
echo 'PASS: public dependency clone, installation, failed-test refusal, dry-run'
