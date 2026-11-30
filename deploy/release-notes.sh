#!/usr/bin/env bash
# Prints the CHANGELOG.md section for one version, which the release workflow uses as
# the GitHub release notes. Fails if the section is missing, so a release cannot go
# out without notes.
#
#   deploy/release-notes.sh 1.0.0
set -euo pipefail

version=${1:?usage: release-notes.sh VERSION}
changelog=${2:-CHANGELOG.md}

notes=$(awk -v heading="## [$version]" '
    index($0, heading) == 1 { found = 1; next }   # start after "## [1.0.0] - date"
    found && /^## \[/ { exit }                    # stop at the next version
    found && /^\[[^]]+\]: / { exit }              # or at the link definitions
    found { print }
' "$changelog")

if [[ -z "${notes//[[:space:]]/}" ]]; then
    echo "error: no section for $version in $changelog" >&2
    exit 1
fi
printf '%s\n' "$notes"
