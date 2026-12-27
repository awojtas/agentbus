# Releasing

Each push to `main` that changes more than docs is the next release: the `Publish` workflow tags it (see [Version numbers](#version-numbers)) and builds `@grainboxlimited/agentbus`, one npm package carrying `agentbus` for linux-x64, linux-arm64, win32-x64 and win32-arm64. It also puts the same binaries on the tag's GitHub Release, one archive per platform (`agentbus_X.Y.Z_<os>_<arch>`, `.tar.gz` for Linux, `.zip` for Windows), a `checksums.txt` of their SHA-256 sums, and the install scripts, `install.sh` and `install.ps1`, which install or upgrade from those archives without npm or Node.js. Every Release carries the scripts, so `releases/latest/download/install.sh` is always the latest's; `checksums.txt` covers only the archives, which is what the scripts check. Only a push to `main`, or a run started by hand on it (`gh workflow run publish.yml`), tags or publishes. Pull requests build the package and the archives but don't tag or publish either, and nor does editing one after it has merged, which starts another run of its tests. One merged before #223 still runs the old workflow from its own merge commit, which for #135, #138, #139, #143, #179 and #180 would publish that old code as the newest release. So never edit the title or description of a pull request merged before #223; comment on it instead (#224).

`scripts/build-release.sh vX.Y.Z` builds the same package locally, into `npm-dist/`, and the archives, with the install scripts, into `release-dist/`. It fails unless each archive's binary is byte-for-byte the one in the package. The archives are reproducible, so a re-run of `Publish` uploads only the assets the Release is missing and then checks the Release's `checksums.txt` matches its own.

To move a workstation or a host onto a release, see [`upgrading.md`](upgrading.md).

## Where the jobs run

In `Publish`, only `test` runs on the homelab runners, to conserve Actions minutes; the repository variable `RUNNER` moves it (see the comment in `publish.yml`). `test-windows`, `release` and `publish-npm` run on GitHub's. `release` does because the homelab runners send artifact uploads to a cache in the lab, so one lab machine being off stopped releases whose tests had passed. `release` still waits for `test`, so with no homelab runner up, a release waits until one is back or `RUNNER` is changed and the run started again.

## Newest harnesses

`Publish` tests against fakes, which only know how a harness used to behave. The `Newest harnesses` workflow runs agentbus against the newest release of the real one, daily and by hand (`gh workflow run newest-harnesses.yml`). It isn't a required check, so it holds up no pull request or release.

For Codex, on Linux, it checks that:

- `codex --no-daemon` starts, and the hooks `agentbus setup` writes register the session with its own title, group and roles;
- a message queued behind a running turn is rewritten with its age, then delivered once;
- a message for a session that has ended is taken back off Codex's queue;
- a message its sender withdraws behind a running turn never reaches Codex's model.

For Claude Code, on Linux and on native Windows, it checks that:

- the hook `agentbus setup` writes registers the session with its own title, group and roles;
- Claude Code's record of the session, `sessions/<pid>.json`, shows it busy in a turn and idle after one;
- a message waits for a busy session, is delivered once its turn ends, and is delivered to an idle one, and one withdrawn while it waits never arrives;
- a message Claude Code holds for its person shows `held`, then `delivered` once approved or `failed` once denied.

It runs on GitHub's runners with no sign-in and no secrets: the model is a stub on localhost (`internal/newest`), so nothing here says how a real model reads a message. Claude Code runs a turn against it with a placeholder token, and with its nonessential traffic off, so a change Anthropic switches on remotely isn't covered. Codex isn't covered on Windows.

When a scheduled run fails, it opens an issue, or comments on the one already open, naming the harness, its version and each check that failed. Then:

1. Read the failed run's `Check Codex` or `Check Claude Code` step, which ends with the harness's screen and the daemon's log.
2. Run it on Linux with `tmux`, or on native Windows for a Windows failure, with that version of the harness installed in a temporary folder and first on `PATH`: `AGENTBUS_NEWEST=codex go test -count=1 -v ./internal/newest`, or `AGENTBUS_NEWEST=claude`. In PowerShell, set the variable first: `$env:AGENTBUS_NEWEST = 'claude'`. It uses its own home, broker and daemon, and leaves yours alone. If it passes on the version before, the update caused it.
3. Fix agentbus, or the README's advice, so it works on both versions where it can. Fix the test instead only where agentbus doesn't rely on what changed, such as the stub model's answers or the words of Claude Code's question about a held message.
4. Run the workflow by hand on the fix's branch, and close the issue once it passes.

A run that fails before its `Check` step is npm's or the runner's trouble, not a break in agentbus.

## Proving the standalone setup

CI's tests stub the service manager. The `Standalone` workflow doesn't: weekly, and by hand (`gh workflow run standalone.yml`), it follows the README, [`api.md`](api.md#backing-up-and-restoring) and [`upgrading.md`](upgrading.md) with the **latest published release** on GitHub's own clean runners, with real systemd user services. It runs the documents' own commands, and fails when a document no longer gives one. The harness is a stand-in for Claude Code (`internal/fakeclaude/claude`), so it needs no sign-in and no secrets.

- `first-machine` has two new users stand for the broker's machine and a workstation. It installs an older release with `install.sh`, sets both up, sends a message and its reply, upgrades, changes the secret, backs up, restores in place, and runs `agentbus setup --undo`, checking what that leaves.
- `new-machine` restores that broker onto a second machine, where the workstation joins with the token it already had.
  It then restores a copy taken while sessions were running, as from a machine that died: a title of the dead machine's is refused as ambiguous until `agentbus broker end-host` ends its sessions, what waited for them fails and tells its sender, and a message for a workstation that is only off arrives.
- `npm` installs the package, then runs `setup broker` and `--undo`.

After each step, every earlier thread must read the same from both machines. It doesn't cover Windows, a second machine over a network, Codex or OpenCode beyond the files setup writes for them, or retention.

It holds up no pull request or release. As it tests what is published, a fix shows only once it is released: run it again after the merge's `Publish` run. When it fails, the failing step names the command or the document; `scripts/standalone-check.sh` is what it runs, only ever on a machine that is thrown away. A failed scheduled run opens an issue, or comments on the one already open.

## Version numbers

`scripts/nextversion` picks the tag. A push is the next **major** (`v1.0.0`, then `v2.0.0`) when either:

- its pull request is marked breaking, with a `!` in its conventional title (`feat(wire)!: ...`), which a squash merge makes the commit's subject; or
- the wire protocol's major (`wire.ProtocolVersion`) moved since the last tag.

Anything else is the next minor. Mark a pull request breaking when a host or a running workstation can't take it without changing too: a promised Go export changed (`scripts/apicheck` holds pull requests to this), a protocol major, or a change to what a release promises.

### From v2: the module path

Go requires a module tagged `v2.0.0` or later to end its path in `/vN`. The breaking pull request that makes the next major `vN.0.0` (N of 2 or more) also moves `go.mod`'s `module` line to `github.com/awojtas/agentbus/vN` and every import with it, and Spammy's pin bump changes its imports to match. `scripts/nextversion` refuses to tag a major whose path doesn't match, so the release fails rather than publishing a tag `go get` can't use.

## Publishing to npm

The `publish-npm` job publishes each release with npm trusted publishing (GitHub OIDC, no token), with a signed provenance statement. The package trusts the workflow `publish.yml` in `awojtas/agentbus` (`npm trust list @grainboxlimited/agentbus`). A re-run skips a version npm already has.

The repository variable `NPM_PUBLISH` switches it. To stop publishing, `gh variable set NPM_PUBLISH --body false -R awojtas/agentbus`: each release run then shows a warning and keeps the package as its `npm-package` artifact for 7 days, which a member of the `grainboxlimited` npm org can publish by hand with `npm publish ./grainboxlimited-agentbus-<version>.tgz --access public` (the `./` matters).

### Required checks

The repository ruleset `main: required checks` requires `test`, `test-windows` and `secret-scan` on `main` and blocks force-pushes and deletion. It doesn't require a branch to be up to date, so a merge doesn't re-run every open pull request. Auto-merge is on. To turn the gate off, find the ruleset's ID with `gh api repos/{owner}/{repo}/rulesets` and delete it with `gh api -X DELETE repos/{owner}/{repo}/rulesets/<id>`.
