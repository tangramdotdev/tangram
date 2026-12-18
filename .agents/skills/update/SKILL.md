---
name: update
description: Update the Rust, JavaScript, and Python dependencies, including rebasing the tangramdotdev forks on their latest upstream. Use when asked to update, upgrade, or bump dependencies.
disable-model-invocation: true
---

# Update Dependencies

## 1. Rebase the forks

The workspace `Cargo.toml` depends on these forks by git URL without a branch, so Cargo uses each fork's default branch.

| Fork | Clone | Fork branch | Upstream | Upstream branch |
| --- | --- | --- | --- | --- |
| `tangramdotdev/heed` | `~/heed` | `main` | `https://github.com/meilisearch/heed.git` | `main` |
| `tangramdotdev/oxc` | `~/oxc` | `main` | `https://github.com/oxc-project/oxc.git` | `main` |
| `tangramdotdev/rquickjs` | `~/rquickjs` | `master` | `https://github.com/DelSkayn/rquickjs.git` | `master` |
| `tangramdotdev/ruff` | `~/ruff` | `main` | `https://github.com/astral-sh/ruff.git` | `main` |
| `tangramdotdev/tsrs` | `~/tsrs` | `main` | `https://github.com/oxc-project/tsrs.git` | `main` |
| `tangramdotdev/usage` | `~/usage` | `main` | `https://github.com/jdx/usage.git` | `main` |
| `tangramdotdev/virtiofsd` | `~/virtiofsd` | `main` | `https://gitlab.com/virtio-fs/virtiofsd.git` | `main` |

One fork is not in `Cargo.toml`, but is a git submodule of another fork.

| Fork | Clone | Fork branch | Upstream | Upstream branch | Submodule of |
| --- | --- | --- | --- | --- | --- |
| `tangramdotdev/lmdb` | `~/lmdb` | `mdb.master.nested-rtxns` | `https://git.openldap.org/openldap/openldap.git` | `mdb.master` | `heed` at `lmdb-master-sys/lmdb` |

The lmdb fork's commits include the nested read transactions patch from `meilisearch/lmdb`, so its upstream is OpenLDAP rather than `meilisearch/lmdb`, whose branch lags behind.

The rquickjs fork exists only to point its `sys/quickjs` submodule, which is upstream `https://github.com/quickjs-ng/quickjs.git`, at a commit that contains `39a6f2e`, "Add long async stack traces (#2044)", which tangram needs. Its one commit bumps the pointer and updates the bindings. If upstream's pointer (`git ls-tree upstream/master sys/quickjs`) contains `39a6f2e`, stop and tell the user that the fork can be dropped, so that `Cargo.toml` can depend on upstream rquickjs. Otherwise, rebase the commit, keep our pointer if it contains upstream's, and bump it to the latest quickjs-ng `master` only if the user asks.

rquickjs commits pre-generated bindings for every target in `sys/src/bindings`, and upstream bumps quickjs without regenerating them. After bumping quickjs, generate the host bindings at the old and new quickjs commits with `touch sys/build.rs && cargo build -p rquickjs-sys --features update-bindings`, diff the two, and apply only that difference to every target file, adjusting the struct layouts for the 32-bit targets. The old commit is the one the committed bindings were generated from, usually upstream's pointer rather than our previous commit, so confirm that its regenerated host bindings match the committed file. Then restore any unrelated changes the regeneration made. Check the `JS_ATOM_*` constants in particular, because added and removed atoms renumber the rest. Build quickjs with `make`, which requires cmake.

Rebase the submodule fork first. Then, in the parent fork, after rebasing it, point the submodule at the new commit with `git -C <submodule path> fetch ~/<submodule fork> <fork branch> && git -C <submodule path> checkout <new commit>`, fetching from the local clone because the submodule fork is not pushed until step 10, build it, and commit the bump with a message such as `Update LMDB fork to latest upstream`. The parent fork must be pushed after the submodule fork, so its pointer resolves.

Check the tables against the `git = "https://github.com/tangramdotdev/..."` entries in `Cargo.toml` and confirm the fork branch with `gh api repos/tangramdotdev/<fork> --jq .default_branch`.

Each fork's default branch is the upstream branch plus our commits. Some of those commits also live on their own feature branches, which back our pull requests to the upstream project. A feature branch contributes to the default branch when it has commits that are not in upstream, and every one of them has a patch-equivalent commit on the default branch.

The forks are independent except for the submodule chain. Start one subagent per chain and run them concurrently: `lmdb` then `heed`, and each of `oxc`, `rquickjs`, `ruff`, `tsrs`, `usage`, and `virtiofsd` on its own. Each subagent performs steps 1 to 9 for its chain, the submodule fork before its parent, and does not push. It reports the fork commits on top of upstream, the rebased feature branches, the conflicts it resolved, and its type check results. A subagent that reaches something these steps say to stop and ask about, such as uncommitted changes or an unclear conflict, reports it instead of deciding. Limit the heavy checks' jobs, such as with `CARGO_BUILD_JOBS`, so that seven run at once within the machine. The coordinating agent collects the reports, performs step 10 for every fork, and only then continues with section 2.

For each fork:

1. If the clone does not exist, run `git clone git@github.com:tangramdotdev/<fork>.git ~/<fork>` and `git -C ~/<fork> remote add upstream <upstream>`.
2. If the clone exists, make sure its working tree is clean and that it has the `upstream` remote. Stop and ask if there are uncommitted changes.
3. Run `git fetch --prune origin` and `git fetch upstream`, check out the fork branch, and reset it to `origin/<fork branch>` if it is behind, or if `git cherry -v origin/<fork branch>` shows that its only local commits are older versions of commits that were rebased and pushed from another clone. Do not create backup branches, because nothing reaches `origin` until the user confirms the push in step 10.
4. Find the contributing feature branches. For each `origin/<branch>` other than the fork branch, take the commits that are not patch-equivalent to upstream (`git rev-list --no-merges --cherry-pick --right-only upstream/<upstream branch>...origin/<branch>`). The branch contributes when that list is not empty and every commit's `git patch-id --stable` matches a commit in `upstream/<upstream branch>..origin/<fork branch>`. Leave the other branches alone, including mirrors of upstream branches whose commits upstream has already merged.
5. Rebase each contributing branch onto upstream with `git rebase --onto upstream/<upstream branch> $(git merge-base origin/<branch> upstream/<upstream branch>) <branch>`.
6. Rebase the fork branch with `git rebase upstream/<upstream branch>`. Resolve conflicts in commits from a feature branch the same way as on the feature branch.
7. If there are conflicts, resolve them when the intent of the fork commit is clear. Otherwise, stop and ask. Submodule pointer conflicts usually mean upstream bumped the submodule while our commit points it at our fork; keep our pointer if our fork's commit contains upstream's, and otherwise ask.
8. Check that the fork branch still contains every contributing branch's commits by rerunning the `--cherry-pick` count from step 4 against the local branches. Use `git range-diff` to compare each rebased branch with its `origin/` version.
9. Confirm that the rebased fork type checks, rather than running its tests and clippy, because our commits are small and unlikely to break the project beyond type errors. Run `cargo check` over the fork's workspace with `--all-targets` and the features that cover our commits, such as `--features heed/posix-sem` for heed, `--features full-async,loader,futures` for rquickjs, `--all-features` for oxc, `--features usage-rs/completions` for usage, and `--features postcopy` for virtiofsd. Check a submodule fork through its parent after bumping the pointer: heed compiles lmdb. When upstream reorganizes code, move our commits' code to match, such as unit tests that upstream moved into integration test binaries.
10. The coordinating agent shows the user, for every fork, the fork commits on top of upstream (`git log --oneline upstream/<upstream branch>..HEAD`) and the rebased feature branches. After the user confirms, push each one with `git push --force-with-lease origin <branch>`, each submodule fork before its parent. Pushing a feature branch updates its open pull request upstream.

## 2. Update the Rust dependencies

1. Run `cargo update -v` in the repository root. This also picks up the newly pushed fork commits.
2. In the verbose output, find the `Unchanged <crate> v<current> (available: v<latest>)` lines for crates declared in `[workspace.dependencies]` in `Cargo.toml`.
3. Bump those version requirements in `Cargo.toml`. Follow the existing style: use the major version for crates at 1.0 or later, such as `"5"`, and the major and minor version for crates before 1.0, such as `"0.11"`. Keep the features and other keys unchanged.
4. Run `cargo update -v` again, and repeat until no workspace dependency has an incompatible version available, or the remaining ones cannot be updated. Leave a crate at its current version if a newer release conflicts with another dependency's requirement, and note it for the user. Keep `vhost`, `vhost-user-backend`, and `vm-memory` at the versions the virtiofsd fork uses, because tangram shares their types with it. Keep the `foundationdb` crate's `fdb-7_3` feature, because production and the test databases run FoundationDB 7.3.

## 3. Update the JavaScript dependencies

Run `bun update --recursive --latest` in the repository root. This updates the root `package.json` and the workspace packages, and rewrites `bun.lock`.

## 4. Update the Python dependencies

1. Run `uv lock --upgrade` in the repository root. This updates `uv.lock` to the latest versions that the requirements allow.
2. Run `uv tree --frozen --outdated --all-groups --depth 1` to find the dependencies with a newer release outside their requirements. They are declared in the root `pyproject.toml` and `packages/clients/python/pyproject.toml`.
3. Raise the bounds of those requirements. Follow the existing style, such as `"h2>=4.3,<5"`. Keep the `maturin` requirements in the dependency group in the root `pyproject.toml` and in `build-system.requires` in `packages/clients/python/pyproject.toml` the same.
4. Run `uv lock --upgrade` again. Leave a package at its current version if a newer release conflicts with another requirement, and note it for the user.

## 5. Fix and verify

Run this section only after sections 1 to 4 are all complete, so that the check and tests cover every update at once.

1. Run `tg run .#check` and fix the errors and warnings caused by breaking changes in the updated dependencies. If a fix needs a large refactor, such as a new ownership model in a database crate, ask the user before doing it. When upstream makes an item that tangram uses private, prefer a public replacement, such as a getter or an `_exported` method in tsrs, over making the item public in our fork.
2. Run `tg run .#format`.
3. Run `tg run .#test`.
4. Summarize for the user the forks that were rebased, the major and minor version bumps, any crates that were left behind, and the code changes the updates required.
