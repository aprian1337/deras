+++
title = "Releases"
description = "How a release is cut, built, signed, and how to check a download."
weight = 4
+++

Deras has no release yet. The first one, 0.0.2, ships with milestone M1. This page describes the pipeline it will go through, which already runs end to end without publishing anything.

## How a release is cut

1. A maintainer starts the release workflow when a milestone is done or a fix is due. It opens one pull request, `chore: release vX.Y.Z`, with the next version and a changelog built from the commit messages.
2. Merging that pull request is the decision to release. The workflow creates the `vX.Y.Z` tag and the GitHub Release, and publishes the crates to crates.io through trusted publishing, so no registry token is stored anywhere.
3. From M1, the new tag builds the binaries and attaches them to the same release.

No tag is ever created by hand, and a merge to `main` releases nothing on its own.

## What each binary gets

The node is built with [dist](https://github.com/axodotdev/cargo-dist) for three targets:

| Target | Archive |
|---|---|
| Linux x86_64 | `deras-server-x86_64-unknown-linux-gnu.tar.xz` |
| Linux aarch64 | `deras-server-aarch64-unknown-linux-gnu.tar.xz` |
| macOS on Apple silicon | `deras-server-aarch64-apple-darwin.tar.xz` |

Every archive comes with three files you can check:

- a SHA-256 checksum (`.sha256`),
- a build provenance attestation stored by GitHub, which records the workflow, commit, and runner that built it,
- a Sigstore signature bundle (`.sigstore.json`), signed with the workflow's identity, not a stored key.

The workflow verifies all three before it keeps an archive. The dry run workflow, `release-dry-run.yml`, runs the same steps by hand and keeps the archives for seven days instead of publishing them.

## Check a download

Once a release exists, check an archive before you run it. With the [GitHub CLI](https://cli.github.com/):

```sh
gh attestation verify deras-server-x86_64-unknown-linux-gnu.tar.xz --repo aprian1337/deras
```

With [cosign](https://docs.sigstore.dev/cosign/system_config/installation/):

```sh
cosign verify-blob deras-server-x86_64-unknown-linux-gnu.tar.xz \
  --bundle deras-server-x86_64-unknown-linux-gnu.tar.xz.sigstore.json \
  --certificate-identity-regexp '^https://github\.com/aprian1337/deras/\.github/workflows/' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

Either command fails if the archive was changed after it was built, or if it was built anywhere other than this repository's workflows.
