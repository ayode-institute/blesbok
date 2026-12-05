#!/usr/bin/env bash
# © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
# SPDX-License-Identifier: MIT
#
# Licensed under the MIT License. See LICENSE in the repository root.
# https://ayode.institute

set -euo pipefail
project_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
bin_dir=${BLESBOK_BIN_DIR:-$HOME/.local/bin}
mode=install
for arg in "$@"; do
  case "$arg" in
    --check) mode=check ;;
    --dry-run) mode=dry ;;
    -h|--help) printf 'Usage: ./install.sh [--check | --dry-run]\nInstalls Blesbok, validate-models, and Sassaby. Requires Linux, Git, Go >= 1.26.3.\n'; exit 0 ;;
    *) printf 'Unknown option: %s\n' "$arg" >&2; exit 2 ;;
  esac
done
if [[ $mode == dry ]]; then
  printf 'Would clone https://github.com/ayode-institute/sassaby.git (ref %s), run its installer, test/build Blesbok, and install into %s.\n' "${BLESBOK_SASSABY_REF:-main}" "$bin_dir"
  printf 'Sassaby may install FUSE/system prerequisites via sudo. No mounts or services are started.\n'
  exit 0
fi
[[ $(uname -s) == Linux ]] || { echo 'Linux is required.' >&2; exit 1; }
command -v git >/dev/null || { echo 'Install Git first.' >&2; exit 1; }
command -v go >/dev/null || { echo 'Install Go >= 1.26.3 first.' >&2; exit 1; }
go_version=$(GOTOOLCHAIN=local go env GOVERSION)
[[ $go_version =~ ^go([0-9]+)\.([0-9]+)(\.([0-9]+))? ]] || { echo 'Cannot determine Go version.' >&2; exit 1; }
major=${BASH_REMATCH[1]}; minor=${BASH_REMATCH[2]}; patch=${BASH_REMATCH[4]:-0}
(( major > 1 || (major == 1 && (minor > 26 || (minor == 26 && patch >= 3))) )) || { echo 'Go >= 1.26.3 is required.' >&2; exit 1; }
if [[ $mode == check ]]; then
  command -v sassaby >/dev/null || { echo 'Sassaby is missing; run ./install.sh.' >&2; exit 1; }
  command -v fusermount3 >/dev/null || { echo 'fusermount3 is missing.' >&2; exit 1; }
  [[ -c /dev/fuse && -r /dev/fuse && -w /dev/fuse ]] || { echo 'Accessible /dev/fuse is required for the structured mount.' >&2; exit 1; }
  echo 'Installation prerequisites are available.'
  exit 0
fi
work_dir=$(mktemp -d)
trap 'rm -rf -- "$work_dir"' EXIT
sassaby_dir=${BLESBOK_SASSABY_SOURCE:-$work_dir/sassaby}
if [[ -z ${BLESBOK_SASSABY_SOURCE:-} ]]; then
  git clone -- https://github.com/ayode-institute/sassaby.git "$sassaby_dir"
  git -C "$sassaby_dir" checkout --detach "${BLESBOK_SASSABY_REF:-main}"
fi
[[ -f $sassaby_dir/install.sh ]] || { echo 'Sassaby source lacks install.sh.' >&2; exit 1; }
SASSABY_BIN_DIR="$bin_dir" bash "$sassaby_dir/install.sh"
cd -- "$project_dir"
GOWORK=off go test ./...
GOWORK=off go vet ./...
GOWORK=off ./scripts/build.sh
mkdir -p -- "$bin_dir" "$bin_dir/../share/blesbok/licenses"
install -m 0755 bin/blesbok bin/validate-models "$bin_dir/"
install -m 0644 LICENSE "$bin_dir/../share/blesbok/licenses/LICENSE"
install -m 0644 "$sassaby_dir/LICENSE" "$bin_dir/../share/blesbok/licenses/SASSABY-LICENSE"
if [[ -f $sassaby_dir/THIRD-PARTY-NOTICES.txt ]]; then
  install -m 0644 "$sassaby_dir/THIRD-PARTY-NOTICES.txt" "$bin_dir/../share/blesbok/licenses/SASSABY-THIRD-PARTY-NOTICES.txt"
fi
printf 'Installed blesbok, validate-models, and sassaby into %s.\n' "$bin_dir"
printf 'Add that directory to PATH. See README.md to mount Sassaby and start a router.\n'
