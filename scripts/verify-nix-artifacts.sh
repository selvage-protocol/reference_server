#!/usr/bin/env bash
#
# Asserts the dependency and package outputs are already in the local Nix store by
# evaluating their store paths, never by building them. A restore that omitted either
# path fails here instead of silently rebuilding it; the workflow's save step runs after
# this check so the cache it writes carries both.
set -euo pipefail

repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_root"

system=${1:?usage: scripts/verify-nix-artifacts.sh <system>}

deps=$(nix eval --raw ".#packages.${system}.deps.outPath")
package=$(nix eval --raw ".#packages.${system}.default.outPath")

if [ ! -d "$deps" ] || [ -z "$(ls -A "$deps")" ]; then
  printf 'missing dependency artifact %s for %s in the Nix store\n' "$deps" "$system" >&2
  exit 1
fi
if [ ! -x "$package/bin/selvaged" ]; then
  printf 'missing package artifact %s/bin/selvaged for %s in the Nix store\n' "$package" "$system" >&2
  exit 1
fi

printf 'deps %s\npackage %s\n' "$deps" "$package"
