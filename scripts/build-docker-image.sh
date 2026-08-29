#!/usr/bin/env bash

set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
image_tag="${1:-shard-rt:latest}"
platforms="${2:-linux/amd64}"

output=(--load)
if [[ "$platforms" == *,* ]]; then
    if [[ "${PUSH:-0}" != "1" ]]; then
        echo "A multi-platform image must be pushed to a registry." >&2
        echo "Run with PUSH=1 and a registry-qualified image tag." >&2
        exit 2
    fi
    output=(--push)
fi

docker buildx build \
    --platform "$platforms" \
    --tag "$image_tag" \
    "${output[@]}" \
    "$repo_root"

echo "Built Docker image: $image_tag ($platforms)"
