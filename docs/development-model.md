# target-ducklake Development Model

target-ducklake is developed in [paulcaron16k/target-ducklake](https://github.com/paulcaron16k/target-ducklake). It started as a fork of [definite-app/target-ducklake](https://github.com/definite-app/target-ducklake) (see [NOTICE](../NOTICE)) and left the fork network in DUCKLKD-186, keeping its full history. Nothing is synced from or offered to the Definite target any more; how the fork worked is in [fork-development-model.md](fork-development-model.md), kept for history.

Work is planned on the [Target DuckLake](https://github.com/users/paulcaron16k/projects/34) board (key DUCKLKD, managed with `gh agile`). A story or bug is Done when it is squash-merged into `main`.

## Remotes and branches

```mermaid
flowchart LR
    main["<b>main</b><br/><small>one squash commit per story or bug</small>"]
    story["story|bug/DUCKLKD-&lt;n&gt;_&lt;slug&gt;<br/><small>one story or bug, off main</small>"]
    deploy["Deployments<br/><small>pin a release tag vX.Y.Z</small>"]

    main -- branch --> story
    story -- "PR, squash merge" --> main
    main -- "tag and pin" --> deploy

    style main stroke-width:2px
```

The local clone has one remote, `origin`. `main` is the default branch (it was `xflow_dev` while this was a fork; GitHub redirects the old name). Upstream's last commit, `e9dc3f3` (its v0.0.2), is tagged `upstream-0.0.2`.

## Workflow for a story or bug

Every story starts from the current `main`, so it is built and tested against what is deployed next, and returns as one squash commit through a pull request. Nothing stacks: a story that needs another story's code waits until that story is merged.

1. Move the issue to In Progress and put it in the current sprint: `gh agile issue move <n> "In Progress"` and `gh agile set --issue <n> --field Sprint --value @current`.
2. Branch from the latest `main`: `git fetch origin && git worktree add -b story/DUCKLKD-<n>_<slug> <path> origin/main`. Use `bug/` instead of `story/` for a bug.
3. Make the change with tests.
4. Verify: the full test suite (`uv run pytest tests/`, with `TARGET_DUCKLAKE_TEST_POSTGRES` set to also run the Postgres catalog), ruff and mypy with no findings beyond `main`'s, `ruff format --check`, `uv run bin/render-admin-ui.py --check`.
5. `git push`, then open the pull request: `gh pr create --base main --title "DUCKLKD-<n> <title>" --body "Fixes #<n> ..."`. Move the issue to In Review.
6. **Independent review by Sonnet** (next section). The reviewer posts its findings on the PR.
7. Address every finding under the rules for review-driven changes, and reply to each on the PR. If code changed, Sonnet re-reviews the new commits; repeat until nothing blocking remains.
8. You approve, then **squash merge**. The squash commit takes the PR title and body; the branch is deleted automatically.
9. Close the issue with `gh agile issue move <n> "Done" --evidence "..."` and `gh issue close <n>`, citing the squash commit and the review outcome.
10. Record the merge and any dependency in `docs/issue_fixes.md`, as a separate docs commit on `main`.

Bug or story: an existing function that is clearly not correct is a bug (`type:bug`); a function that could be better or does not exist is a story.

## Independent review by Sonnet

Every PR into `main` is reviewed by Claude Sonnet 5.5 (`claude-sonnet-5-5`) before you approve it. The code is written by a different model, so the reviewer doesn't share the author's reasoning or blind spots. It runs as a separate agent and sees only what a human reviewer would: the PR diff and description, the issue's Intent and Acceptance, the repo at `main`, and `CLAUDE.md`.

What it checks:

- **Correctness:** bugs, edge cases and failure paths in the changed code.
- **Acceptance:** every Acceptance item is met and covered by a test.
- **Tests:** the new tests would fail without the change, and assert the behaviour rather than the implementation.
- **Regressions:** other load methods, catalog types, storage types and existing tables still behave as before.
- **Unintended consequences:** data already in tables, performance, secrets in logs or errors, behaviour of callers of changed functions.
- **Hygiene:** no new ruff or mypy findings against `main`.

It posts one PR review comment (`gh pr review --comment`). Findings are numbered, each with a severity (**blocking**, **should fix** or **nit**), a `file:line`, a concrete failure scenario and the test that would catch it. If it finds nothing, it says so. The reviewer never pushes code, approves or merges.

**Rules for changes made in response to a review:**

1. **Reproduce first.** Write a test (or record a check) that fails because of the finding before changing code. If it can't be reproduced, reply with the evidence instead of changing anything.
2. **Keep it minimal.** Change only what the finding needs, as its own commit on the PR branch: `review: <finding #> <summary>`.
3. **Re-verify everything.** Full test suite, ruff and mypy against `main`, format, and any real-DuckLake check the PR description relies on.
4. **Look for unintended consequences.** Re-read the callers of every changed function, confirm each Acceptance item still holds, and confirm the PR's earlier evidence still holds (tests still fail on the old code).
5. **Re-review.** Sonnet reviews the new commits before you approve; repeat until nothing blocking remains.
6. **Keep the record current.** Update the PR description and the issue's Evidence if behaviour changed.
7. **Declining a finding** needs a reply on the PR with reasoning and evidence; you make the final call.

## Releases and deployments

`main` changes only through squash-merged story PRs and small docs commits. It is never rebased or force-pushed, so a commit pinned in a deployment stays reachable.

**Versions:** the project's own series starts at 0.1.0 (DUCKLKD-186); the Definite target's 0.0.2 is not continued. Bump `version` in `pyproject.toml` and tag the commit `vX.Y.Z` on `main`.

**Pinning a deployment:** reference a release tag or an exact commit, never a moving branch:

```yaml
loaders:
- name: target-ducklake
  namespace: target_ducklake
  pip_url: target-ducklake[nats]@git+https://github.com/paulcaron16k/target-ducklake.git@<tag>
```

`plugin-declaration.yml` holds the full declaration (see the README).

**Meltano Hub and PyPI:** deferred. Neither a Meltano Hub variant nor a PyPI release (`target-ducklake` is unclaimed there) is published until DUCKLKD-185 decides whether a dlt-backed target takes this identity, so the listing and the package name change only once. Until then, install from git with a tag.

**Repository settings:** squash merging is on, using the PR title and body; merge commits and rebase merging are off; branches are deleted after merge.
