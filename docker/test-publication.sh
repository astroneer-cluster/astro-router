#!/usr/bin/env bash
# Simulate registry state and assert which operations can change the release tag.
set -euo pipefail
cd "$(dirname "$0")/.."
export IMAGE=ghcr.io/example/service TAG=v0.1.0 GITHUB_RUN_ID=314 GITHUB_SHA=abc123
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export RUNNER_TEMP="$tmp" GITHUB_STEP_SUMMARY="$tmp/summary"
index=$(printf 'sha256:%064d' 1)
amd=$(printf 'sha256:%064d' 2)
arm=$(printf 'sha256:%064d' 3)

docker() {
    case "$1 $2" in
        'buildx imagetools')
            if [[ $3 == create ]]; then
                echo "$*" >> "$tmp/writes"
            elif [[ $4 == --raw ]]; then
                [[ $5 == "$IMAGE@$index" ]]
                printf '{"manifests":[{"platform":{"os":"linux","architecture":"amd64"},"digest":"%s"}' "$amd"
                if [[ $state != incomplete ]]; then
                    printf ',{"platform":{"os":"linux","architecture":"arm64"},"digest":"%s"}' "$arm"
                fi
                echo ']}'
            elif [[ $state == denied ]]; then
                echo "unauthorized" >&2
                return 1
            elif [[ $state == missing && ! -f $tmp/writes ]]; then
                echo "ERROR: $IMAGE:$TAG: not found" >&2
                return 1
            else
                echo "Digest: $index"
            fi ;;
        'pull --platform') echo "$3 $4" >> "$tmp/pulls" ;;
        'image inspect')
            if [[ $state == mismatch && ${!#} == "$IMAGE@$arm" ]]; then
                echo other
            else
                echo "$GITHUB_SHA"
            fi ;;
        '--config '*) [[ $state != private ]] ;;
        *) echo "Unexpected command $*" >&2; return 2 ;;
    esac
}

for state in missing existing denied mismatch incomplete private; do
    rm -f "$tmp/writes" "$tmp/pulls" "$GITHUB_STEP_SUMMARY"
    set +e
    ( source docker/publish-image.sh ) > "$tmp/output" 2>&1
    status=$?
    set -e
    if [[ $state == missing ]]; then
        [[ $(cat "$tmp/writes") == "buildx imagetools create --tag $IMAGE:$TAG $IMAGE:build-314-amd64 $IMAGE:build-314-arm64" ]]
    else
        [[ ! -e $tmp/writes ]]
    fi
    case "$state" in
        denied|mismatch|incomplete) [[ $status != 0 ]] ;;
        *)
            if (( status != 0 )); then cat "$tmp/output"; exit 1; fi
            grep -Fxq "linux/amd64 $IMAGE@$amd" "$tmp/pulls"
            grep -Fxq "linux/arm64 $IMAGE@$arm" "$tmp/pulls"
            grep -Fq "$IMAGE@$index" "$GITHUB_STEP_SUMMARY"
            if [[ $state == private ]]; then
                grep -q '::warning::' "$tmp/output"
            else
                grep -q 'Anonymous pull succeeded' "$GITHUB_STEP_SUMMARY"
            fi ;;
    esac
    echo "PASS $state"
done
