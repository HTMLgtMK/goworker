#!/bin/sh
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
canonical="$repo_root/specs/012-feature-orchestrator/contracts/fixtures/console-payloads.json"
frontend_copy="$repo_root/../goworker-vscode-extension/contracts/feature-console-payloads.json"
if ! cmp -s "$canonical" "$frontend_copy"; then
  printf '%s\n' "feature console fixture drift detected:" "$canonical" "$frontend_copy" >&2
  exit 1
fi
