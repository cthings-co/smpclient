#!/usr/bin/env bash
set -euo pipefail

if [[ "$GITHUB_REF_TYPE" != tag || "$GITHUB_REF_PROTECTED" != true ]]; then
    echo "Publishing requires a protected release tag" >&2
    exit 1
fi
git merge-base --is-ancestor HEAD refs/remotes/origin/main || {
    echo "Release commit must already be on main" >&2
    exit 1
}
if [[ "$GITHUB_REF_NAME" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    channel=pypi
elif [[ "$GITHUB_REF_NAME" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(a|b|rc)[0-9]+$ ]]; then
    channel=testpypi
else
    echo "Expected vX.Y.Z or vX.Y.Z{a,b,rc}N" >&2
    exit 1
fi
if [[ "$1" != "${GITHUB_REF_NAME#v}" ]]; then
    echo "Release tag must match the built wheel version" >&2
    exit 1
fi
echo "channel=$channel" >> "$GITHUB_OUTPUT"
