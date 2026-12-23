#!/usr/bin/env bash
# The workflow serializes publishers for the same tag.
set -euo pipefail
ref="$IMAGE:$TAG"
error="$RUNNER_TEMP/inspect-error"
if ! report=$(docker buildx imagetools inspect "$ref" 2>"$error"); then
    if ! grep -Fq "$ref: not found" "$error"; then
        cat "$error" >&2
        exit 1
    fi
    docker buildx imagetools create --tag "$ref" \
        "$IMAGE:build-$GITHUB_RUN_ID-amd64" "$IMAGE:build-$GITHUB_RUN_ID-arm64"
    report=$(docker buildx imagetools inspect "$ref")
fi
echo "$report"
digest=$(awk '$1 == "Digest:" {print $2; exit}' <<< "$report")
[[ $digest =~ ^sha256:[a-f0-9]{64}$ ]]
manifest=$(docker buildx imagetools inspect --raw "$IMAGE@$digest")
jq -e '[.manifests[].platform | select(.os != "unknown") | .os + "/" + .architecture]
    | sort == ["linux/amd64","linux/arm64"]' <<< "$manifest"

for platform in amd64 arm64; do
    child=$(jq -er --arg p "$platform" '.manifests[] |
        select(.platform.os == "linux" and .platform.architecture == $p) | .digest' <<< "$manifest" | tr -d '\r')
    [[ $child =~ ^sha256:[a-f0-9]{64}$ ]]
    docker pull --platform "linux/$platform" "$IMAGE@$child"
    revision=$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$IMAGE@$child")
    if [[ $revision != "$GITHUB_SHA" ]]; then
        echo "::error::$ref ($platform) has an unexpected source revision. Leaving the tag unchanged."
        exit 1
    fi
    echo "Verified linux/$platform $child at $revision"
done

echo "Verified $ref at $GITHUB_SHA on Linux amd64 and arm64." >> "$GITHUB_STEP_SUMMARY"
echo "docker pull $IMAGE@$digest" | tee -a "$GITHUB_STEP_SUMMARY"
if docker --config "$(mktemp -d)" pull "$IMAGE@$digest"; then
    echo 'Anonymous pull succeeded.' | tee -a "$GITHUB_STEP_SUMMARY"
else
    echo '::warning::Anonymous pull failed. Check GHCR package visibility and registry access.'
    echo 'Anonymous pull unverified.' >> "$GITHUB_STEP_SUMMARY"
fi
