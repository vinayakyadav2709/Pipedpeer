#!/usr/bin/env bash
# build-version.sh [repo]: the version `make build` stamps into pipedpeer
# (-X main.version), so `pipedpeer --version`, the daemon's status line and
# every campaign row name the commit the binary was built from:
#   dev-<short commit>          src/ as committed
#   dev-<short commit>-dirty    src/ has uncommitted or untracked changes
#   dev                         not a git checkout (said on stderr)
# Release builds set their own version (.goreleaser.yaml).
set -uo pipefail
repo="${1:-$(dirname "${BASH_SOURCE[0]}")/..}"
if ! sha="$(git -C "$repo" rev-parse --short=7 HEAD 2>/dev/null)"; then
	echo "build-version.sh: $repo is not a git checkout; the version stays dev" >&2
	echo dev
	exit 0
fi
if ! changes="$(git -C "$repo" status --porcelain -- src 2>&1)"; then
	echo "build-version.sh: git status failed in $repo ($changes); marking the build dirty" >&2
	changes=unknown
fi
if [[ -z $changes ]]; then echo "dev-$sha"; else echo "dev-$sha-dirty"; fi
