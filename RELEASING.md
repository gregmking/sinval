# Releasing

The seven `@sinvaljs/*` packages are versioned together (a Changesets `fixed` group) and published
from GitHub Actions ([`release.yml`](.github/workflows/release.yml)) with npm provenance.
`@sinvaljs/verify` is private and never published.

## Every release

1. In each pull request that changes a package, run `pnpm changeset` and describe the change for
   users. Docs-only and test-only pull requests need none.
2. When those pull requests merge, the Release workflow opens or updates a **Version Packages**
   pull request that bumps versions and writes the changelogs.
3. Merging that pull request publishes the new version: the workflow packs the packages, runs
   `pnpm check:packages` on them, and publishes them to npm. The `npm` environment can require an
   approval first. It then tags the commit and creates GitHub releases.

`pnpm check:packages` runs in CI on every pull request too: publint and
[Are the Types Wrong?](https://arethetypeswrong.github.io) on each packed tarball, then a fresh
project outside the workspace installs the tarballs with npm, imports every package and
typechecks [the quick start](examples/quickstart) against them.

## Setup (once)

Publishing stays off until the repository variable `NPM_PUBLISH` is `true`.

1. Create the `sinvaljs` organization on npmjs.com (free, public packages).
2. In the repository settings:
   - **Actions → General**: allow GitHub Actions to create pull requests.
   - **Environments**: create `npm`, and optionally add yourself as a required reviewer.
3. First publish. npm can only attach a trusted publisher to a package that already exists, so
   0.1.0 goes out with a token:
   - Create a granular access token on npmjs.com with read and write access to the `@sinvaljs`
     scope, a short expiry, and "bypass 2FA" enabled (automation cannot answer a 2FA prompt).
   - Add it as the `NPM_TOKEN` secret of the `npm` environment, and set `NPM_PUBLISH` to `true`.
   - Run the Release workflow on `main` (Actions → Release → Run workflow). With no pending
     changesets and 0.1.0 not yet on npm, it publishes all seven packages.
   - Check that each package page on npmjs.com shows a provenance badge.
4. For each package on npmjs.com, under **Settings → Trusted publishing**, add GitHub Actions with
   repository `gregmking/sinval`, workflow `release.yml` and environment `npm`. Then set publishing
   access to require 2FA and disallow tokens.
5. Delete the `NPM_TOKEN` secret and revoke the token. Later releases authenticate with OIDC.
