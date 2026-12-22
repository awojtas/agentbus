# Releasing

Each push to `main` that changes more than docs is the next release: the `Publish` workflow tags it (see [Version numbers](#version-numbers)) and builds `@grainboxlimited/agentbus`, one npm package carrying `agentbus` for linux-x64, linux-arm64, win32-x64 and win32-arm64. It also puts the same binaries on the tag's GitHub Release, one archive per platform (`agentbus_X.Y.Z_<os>_<arch>`, `.tar.gz` for Linux, `.zip` for Windows), a `checksums.txt` of their SHA-256 sums, and the install scripts, `install.sh` and `install.ps1`, which install or upgrade from those archives without npm or Node.js. Every Release carries the scripts, so `releases/latest/download/install.sh` is always the latest's; `checksums.txt` covers only the archives, which is what the scripts check. Pull requests build the package and the archives but don't tag or publish either.

`scripts/build-release.sh vX.Y.Z` builds the same package locally, into `npm-dist/`, and the archives, with the install scripts, into `release-dist/`. It fails unless each archive's binary is byte-for-byte the one in the package. The archives are reproducible, so a re-run of `Publish` uploads only the assets the Release is missing and then checks the Release's `checksums.txt` matches its own.

To move a workstation or a host onto a release, see [`upgrading.md`](upgrading.md).

## Where the jobs run

In `Publish`, only `test` runs on the homelab runners, to conserve Actions minutes; the repository variable `RUNNER` moves it (see the comment in `publish.yml`). `test-windows`, `release` and `publish-npm` run on GitHub's. `release` does because the homelab runners send artifact uploads to a cache in the lab, so one lab machine being off stopped releases whose tests had passed. `release` still waits for `test`, so with no homelab runner up, a release waits until one is back or `RUNNER` is changed and the run started again.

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
