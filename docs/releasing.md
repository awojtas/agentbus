# Releasing

Each push to `main` that changes more than docs is the next release: the `Publish` workflow tags it (see [Version numbers](#version-numbers)) and builds `@grainboxlimited/agentbus`, one npm package carrying `agentbus` for linux-x64, linux-arm64, win32-x64 and win32-arm64. It also puts the same binaries on the tag's GitHub Release, one archive per platform (`agentbus_X.Y.Z_<os>_<arch>`, `.tar.gz` for Linux, `.zip` for Windows) and a `checksums.txt` of their SHA-256 sums, for a machine without npm or Node.js. Pull requests build the package and the archives but don't tag or publish either.

`scripts/build-release.sh vX.Y.Z` builds the same package locally, into `npm-dist/`, and the archives into `release-dist/`. It fails unless each archive's binary is byte-for-byte the one in the package. The archives are reproducible, so a re-run of `Publish` uploads only the assets the Release is missing and then checks the Release's `checksums.txt` matches its own.

To move a workstation or a host onto a release, see [`upgrading.md`](upgrading.md).

## Version numbers

`scripts/nextversion` picks the tag. A push is the next **major** (`v1.0.0`, then `v2.0.0`) when either:

- its pull request is marked breaking, with a `!` in its conventional title (`feat(wire)!: ...`), which a squash merge makes the commit's subject; or
- the wire protocol's major (`wire.ProtocolVersion`) moved since the last tag.

Anything else is the next minor. Mark a pull request breaking when a host or a running workstation can't take it without changing too: a promised Go export changed (`scripts/apicheck` holds pull requests to this), a protocol major, or a change to what a release promises.

### From v2: the module path

Go requires a module tagged `v2.0.0` or later to end its path in `/vN`. The breaking pull request that makes the next major `vN.0.0` (N of 2 or more) also moves `go.mod`'s `module` line to `github.com/awojtas/agentbus/vN` and every import with it, and Spammy's pin bump changes its imports to match. `scripts/nextversion` refuses to tag a major whose path doesn't match, so the release fails rather than publishing a tag `go get` can't use.

## Publishing to npm

The `publish-npm` job publishes with npm trusted publishing (GitHub OIDC, no token). npm only lets a package trust a workflow once the package exists, so the job stays off until the repository variable `NPM_PUBLISH` is `true`. Until then each release run shows a warning and keeps the package as its `npm-package` artifact for 7 days.

### One-time setup (owner)

1. Push to `main` and let `Publish` go green. It tags `v0.1.0`.
2. Download that run's package: `gh run download <run-id> -R awojtas/agentbus -n npm-package`.
3. Log in as a member of the `grainboxlimited` npm org (`npm login`) and publish it by hand: `npm publish ./grainboxlimited-agentbus-0.1.0.tgz --access public`.
4. On npmjs.com, open the package's **Settings**, add a **Trusted Publisher** for GitHub Actions: owner `awojtas`, repository `agentbus`, workflow `publish.yml`, no environment.
5. Turn the job on: `gh variable set NPM_PUBLISH --body true -R awojtas/agentbus`.

The next push to `main` publishes on its own. A re-run skips a version npm already has.

### Required checks

The repository ruleset `main: required checks` requires `test`, `test-windows` and `secret-scan` on `main` and blocks force-pushes and deletion. It doesn't require a branch to be up to date, so a merge doesn't re-run every open pull request. Auto-merge is on. To turn the gate off, find the ruleset's ID with `gh api repos/{owner}/{repo}/rulesets` and delete it with `gh api -X DELETE repos/{owner}/{repo}/rulesets/<id>`.
