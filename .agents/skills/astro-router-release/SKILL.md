---
name: astro-router-release
description: Prepare English release notes, publish the astro-router Docker image to GitHub Packages, or complete a new or interrupted astro-router GitHub Release. Use for requests such as “astro-router 릴리즈해주세요” or “라우터 릴리즈 노트 작성해 주세요”.
---

# Release astro-router

Set `repo=astroneer-cluster/astro-router` for GitHub operations and use `ghcr.io/astroneer-cluster/astro-router` for both `control` and `relay`. Follow [AGENTS.md](../../../AGENTS.md) and the [image publication contract](../../../docs/SPEC.md#image-publication).

- For questions, dry runs, notes drafts or edits to this skill, make no remote changes.
- For an image-only publication, verify main and look for a matching `workflow_dispatch` run and `sha-<full commit>` image. If a new build is needed, run `gh workflow run image.yml -R "$repo" --ref main`. Verify the selected commit and image as below. Skip the version tag and GitHub Release.
- A full release includes the versioned image and English GitHub Release notes. Keep cluster deployment, restarts and configuration changes separate.

## Select the commit and version

Check the worktree and SSH origin, fetch main and tags, and identify the reviewed `origin/main` commit and tracking issue. Preserve local changes. Confirm passing Rust checks and both native Docker builds for that commit. For an interrupted release verify the original tagged commit is still in main history.

Honor an explicit version. Otherwise inspect remote tags, releases including drafts, and [image workflow](../../../.github/workflows/image.yml) runs. Resume an unfinished version first. If this commit already has a complete release, verify and return it. For a new release use `v` plus the [Cargo version](../../../Cargo.toml) at the selected commit if newer than previous releases. If main advanced and the Cargo version is already released, use the next stable patch unless changes warrant a different increment. Resolve any material ambiguity before tagging.

## Publish or resume the image

Check the intended tag's peeled commit, GitHub Release and GHCR image. Never force a tag, replace an existing image or treat a registry access failure as proof of absence. Use the workflow's authenticated registry check when local access is unavailable. Stop on conflicts.

For a new version only, push an annotated tag from the router checkout with the verified `tag` and `sha`.

```sh
git tag -a "$tag" "$sha" -m "Astro Router $tag"
git push origin "refs/tags/$tag"
```

For new or existing tags, find the run with `gh run list -R "$repo" --workflow image.yml --event push --commit "$sha" --json databaseId,headBranch,headSha,status,conclusion`. Match both `headBranch` to the tag and `headSha` to the commit. Watch it with `gh run watch RUN_ID -R "$repo" --exit-status`. Investigate failures and inspect package state before retrying failed jobs. If a matching image already exists, verify it and resume missing notes without rebuilding.

Verify the published tag's index digest against the workflow report using Docker Buildx, the registry API or authenticated workflow evidence. Require Linux amd64 and arm64, each with the correct source revision and a passing `--help` smoke test. Check anonymous pull access separately with a clean Docker configuration. Disclose restricted or unverified access. Never announce success based on a skipped publication job or an intermediate image.

## Publish English notes

Review changes since the previous release and the [router configuration](../../../README.md). Describe actual changes to control, checker readiness and UDP forwarding, upgrade order and any relevant state or RBAC requirements. Include tagged and digest-pinned pull commands, platforms, source and workflow links, checks and limitations. Distinguish simulated traffic from live Steam joins and controller election from replicated-world recovery. Omit credentials.

Use `gh release create "$tag" -R "$repo" --verify-tag --title "Astro Router $tag" --notes-file "$notes"` only after verifying the image. Add `--prerelease` for prereleases. Preserve existing authored notes. Verify the published tag, body and URL with `gh release view`. Record the release URL, run, digest, access result and remaining checks in the issue and project and report them to the user.
