+++
title = "Releases"
description = "How a release is cut, built, signed, and installed, and how to check a download."
weight = 4
+++

Deras has no release yet. The first one, 0.0.2, ships with milestone M1. This page describes the pipeline it goes through, which runs on every change to it without publishing anything.

## How a release is cut

1. A maintainer starts the Release workflow (`release-plz.yml`) when a milestone is done or a fix is due. It opens one pull request, `chore: release vX.Y.Z`, with the next version and a changelog built from the Conventional Commits since the last release. Merge commits and release commits are left out, and each entry is only a commit's subject line.
2. Merging that pull request is the decision to release. The workflow publishes the crates to crates.io through trusted publishing, so no registry token is stored anywhere, then creates the `vX.Y.Z` tag and a draft GitHub Release with the changelog.
3. It then starts `release-binaries.yml` on the tag. That workflow builds every archive, installer, and the Homebrew formula, installs each one, signs and attests every file, attaches them to the draft, and publishes it. Then it pushes the container image, writes the apt and dnf repositories, adds the release to the [signed release list](#how-programs-learn-about-a-release), and pushes the new formula to the Homebrew tap.

Until every file is attached, the release stays a draft that only maintainers can see, so nobody downloads a release without its binaries. No tag is ever created by hand, and a merge to `main` releases nothing on its own.

If a run fails part way, a maintainer fixes the cause and starts it again on the same tag: `gh workflow run release-binaries.yml --ref vX.Y.Z`. Every step can run twice.

## What a release contains

A release ships one program, `deras`, which is both the node and the command line. It is built with [dist](https://github.com/axodotdev/cargo-dist) on the oldest supported runners, so the Linux binaries need the oldest glibc:

| File | What it is |
|---|---|
| `deras-cli-x86_64-unknown-linux-gnu.tar.xz` | Linux x86_64 |
| `deras-cli-aarch64-unknown-linux-gnu.tar.xz` | Linux aarch64 |
| `deras-cli-aarch64-apple-darwin.tar.xz` | macOS on Apple silicon |
| `deras_0.0.2-1_amd64.deb`, `deras_0.0.2-1_arm64.deb` | Debian 12, Ubuntu 22.04, and newer |
| `deras-0.0.2-1.x86_64.rpm`, `deras-0.0.2-1.aarch64.rpm` | Rocky Linux 9, Fedora 44, and newer |
| `deras-cli-*.cdx.json` | What each program was built from, as a CycloneDX SBOM |
| `deras-cli-installer.sh` | The install script |
| `deras.rb` | The Homebrew formula, also pushed to the tap |
| `source.tar.gz` | The source the binaries were built from |
| `sha256.sum` | SHA-256 checksums of the archives and the source |

Every file comes with a Sigstore signature bundle (`.sigstore.json`) and a build provenance attestation stored by GitHub, which records the workflow, the tag, the commit, and the runner that built it. Each archive and package also has its own `.sha256` file. The workflow verifies every signature and attestation before it publishes anything.

## Install

The install script downloads the archive for your machine, checks it against the release's SHA-256 checksum, and stops without installing anything if they differ. It installs to `~/.cargo/bin`:

```sh
curl --proto '=https' --tlsv1.2 -LsSf https://github.com/aprian1337/deras/releases/download/v0.0.2/deras-cli-installer.sh | sh
```

With [Homebrew](https://brew.sh), on macOS or Linux:

```sh
brew install aprian1337/tap/deras
```

With [cargo-binstall](https://github.com/cargo-bins/cargo-binstall). The program is not on crates.io, so binstall reads where to download it from the repository at the release tag:

```sh
cargo binstall --git https://github.com/aprian1337/deras --tag v0.0.2 deras-cli
```

On a server, use a package or the container image; [Self-hosting](@/docs/get-started/self-hosting.md) shows both.

## Upgrade

`deras version --check` says whether there is a newer release, how much it matters, and whether yours is still supported. `deras upgrade` installs the newest one if the install script put the program there. Otherwise it changes nothing and prints the command for Homebrew, your package manager, or your container image. A running node keeps the version it started with until you restart it.

When you use `deras` at a terminal, it looks for a newer release at most once a day and prints one line after your command if there is one. It never does in CI, in a pipe, or with `--quiet` or `--output json`, and it never installs anything by itself. The request is a plain `GET` that carries the version of the program and nothing about you or your machine.

| Variable | What it does |
|---|---|
| `DERAS_NO_UPDATE_CHECK=1` | Turns the daily check off |
| `DERAS_UPDATE_URL` | Reads the release list from another address or a file. The files of each release are expected next to it, in a directory such as `v0.0.2` |

## How programs learn about a release

They read one file, [`releases.json`](https://deras.aprian1337.dev/releases.json), which lists every release with its date, its support end, how much it matters, and the checksum of each of its files. The list is signed with an Ed25519 key whose public half is in every build, so it can come from a mirror you do not trust:

- **A list that was changed is not used.** Nothing in it is read before its signature is right.
- **An old list is refused.** Each has a higher number than the one before, and the program remembers the highest it has seen.
- **A list that is held back is noticed.** It is signed again every week and runs out after 30 days. Past that, the program warns that newer releases may be missing.
- **The installer is checked too.** `deras upgrade` runs the install script of the new release only if its checksum is the one in the list, and the script checks the archive.

[ADR 0015](https://github.com/aprian1337/deras/blob/main/docs/adr/0015-release-list-and-self-update.md) has the format and the reasons.

## Check a download

Check an archive before you run it. Both commands below fail if the file was changed after it was built, or if it was built anywhere other than the release workflow on that tag. With the [GitHub CLI](https://cli.github.com/):

```sh
gh attestation verify deras-cli-x86_64-unknown-linux-gnu.tar.xz --repo aprian1337/deras \
  --signer-workflow aprian1337/deras/.github/workflows/release-binaries.yml \
  --source-ref refs/tags/v0.0.2
```

With [cosign](https://docs.sigstore.dev/cosign/system_config/installation/):

```sh
cosign verify-blob deras-cli-x86_64-unknown-linux-gnu.tar.xz \
  --bundle deras-cli-x86_64-unknown-linux-gnu.tar.xz.sigstore.json \
  --certificate-identity https://github.com/aprian1337/deras/.github/workflows/release-binaries.yml@refs/tags/v0.0.2 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

The container image is signed the same way, for the index and for each platform, and every platform carries its SBOM as a signed attestation:

```sh
cosign verify ghcr.io/aprian1337/deras:0.0.2 \
  --certificate-identity https://github.com/aprian1337/deras/.github/workflows/release-binaries.yml@refs/tags/v0.0.2 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

`cosign verify-attestation --type cyclonedx` with the same options and the digest of a platform's image prints the SBOM. The programs name the crates they were built from, so `cargo audit bin deras` works on any of them.

The apt and dnf repositories are signed with an OpenPGP key, and apt and dnf check that by themselves.

## How the pipeline is tested

- `release-build.yml` builds every archive and installer, serves them from a local web server laid out like GitHub Releases, and installs the program with the install script, `cargo binstall`, and Homebrew. It also gives the install script an archive with one changed byte and checks that it refuses to install it. CI runs it on every pull request that changes the release configuration, the toolchain, or the dependencies.
- The same workflow packs the `.deb` and `.rpm` files, writes repositories signed with a key made for the test, and installs from them in clean containers of the oldest and newest supported Debian, Ubuntu, Fedora, and Rocky Linux (`packaging/test-packages.sh`). It writes records to a node, upgrades, reads them back, and removes the package. A repository signed with another key has to be refused.
- `packaging/container/test-image.sh` runs the container image with the compose file on every pull request, and again on the image that was pushed.
- `release-binaries.yml`, started by hand on a branch, is the dry run: the same build, installs, signatures, and attestations, all verified, with the files kept as workflow artifacts for seven days and nothing published.
- The update check runs in the tests against lists that are changed, signed by someone else, older, expired, too large, or never arrive, and the upgrade against an installer with a changed byte.

## Setting up the release (maintainers)

Publishing needs a few things set up once in the repository settings:

- A GitHub App with write access to contents, installed on this repository and on `aprian1337/homebrew-tap`, with its ID in the `RELEASE_APP_ID` variable and its private key in the `RELEASE_APP_PRIVATE_KEY` secret. The Homebrew step uses it to push the formula; it is the only credential that reaches another repository, and each token it issues lasts an hour. With it, CI also runs on the release pull request.
- The `aprian1337/homebrew-tap` repository, which Homebrew users tap as `aprian1337/tap`. It needs at least one commit, such as a README, because the Homebrew job checks it out.
- The `release-binaries` environment, limited to `v*` tags, which the publish and Homebrew jobs run in.
- The keys that sign the release list. Run `cargo run -p deras-release -- key` twice. Put the two public keys in `crates/deras-cli/release-keys.txt`, before the first release is built. Put both private keys, with a space between them, in the secret `RELEASE_MANIFEST_KEYS` of a new environment `release-manifest`, limited to `main` and `v*` tags, and keep a copy offline. Without them releases work, but `deras version --check` and `deras upgrade` do not.
- The key that signs the packages. Run `packaging/signing-key.sh Deras deras.asc private.asc`. Commit `deras.asc` as `site/public/deras.asc`, which publishes it. Put the contents of `private.asc` in the secret `PACKAGE_SIGNING_KEY` of a new environment `packages`, limited to `main` and `v*` tags, delete the file, and keep a copy of the whole key offline: `private.asc` holds only the subkey, which signs for two years. Before it runs out, add another with `gpg --quick-add-key FINGERPRINT rsa4096 sign 2y`, export both files again, and replace them. Without the key, releases work and there are no repositories.
- The container package `deras` on ghcr.io, which is private when the first release makes it. Make it public in the package's settings, then remove `publish = false` from `crates/deras-testcontainers/Cargo.toml`, so that the crate that runs it in tests is published too.
- The repository has to be public for the list and the package repositories to be readable, since the site redirects to branches of it.
- The crates.io trusted publishers for `deras` and `deras-proto`, bound to `release-plz.yml` and the `release` environment.
