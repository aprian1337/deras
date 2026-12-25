+++
title = "Install"
description = "One program, for your machine or a server: the install script, Homebrew, a package, a container, or from source."
weight = 1
needs_release = true
+++

Deras is one program, `deras`, which is both the node and the command line. It needs nothing else: no virtual machine, no database, no service beside it.

| You have | Use |
|---|---|
| A laptop with Linux, or a Mac with Apple silicon | [The install script](#install-script) or [Homebrew](#homebrew) |
| A Linux server | [A package](#debian-and-ubuntu), which also installs the service |
| Docker | [The container image](#container) |
| Anything else that Rust builds for | [Source](#from-source) |

In production a node runs on Linux 6.1 or newer, on x86_64 or aarch64. macOS and Windows are for development.

## Install script

On Linux and macOS. The script downloads the archive for your machine, checks it against the SHA-256 checksum of the release, and installs to `~/.cargo/bin`:

```sh
curl --proto '=https' --tlsv1.2 -LsSf https://github.com/aprian1337/deras/releases/download/v0.0.2/deras-cli-installer.sh | sh
```

## Homebrew

On macOS or Linux:

```sh
brew install aprian1337/tap/deras
```

## Debian and Ubuntu

Debian 12, Ubuntu 22.04, and newer. apt checks the signature of the repository and of the package, and the service starts right away:

```sh
sudo curl -fsSLo /etc/apt/keyrings/deras.asc https://deras.aprian1337.dev/deras.asc
sudo curl -fsSLo /etc/apt/sources.list.d/deras.sources https://deras.aprian1337.dev/deras.sources
sudo apt update && sudo apt install deras
```

## Fedora and Rocky Linux

Fedora 44, Rocky Linux 9, and newer. dnf shows the signing key and asks before it trusts it:

```sh
sudo curl -fsSLo /etc/yum.repos.d/deras.repo https://deras.aprian1337.dev/deras.repo
sudo dnf install deras
sudo systemctl enable --now deras
```

## Container

A node to try things on, reachable from this machine only:

```sh
docker run --rm -p 127.0.0.1:7400:7400 ghcr.io/aprian1337/deras:0.0.2 dev --listen 0.0.0.0:7400
```

For a node that keeps its data, use the compose file in [Deploy one node](@/docs/guides/single-node.md#in-a-container).

## cargo-binstall

[cargo-binstall](https://github.com/cargo-bins/cargo-binstall) reads from the repository where the release is, because the program is not on crates.io:

```sh
cargo binstall --git https://github.com/aprian1337/deras --tag v0.0.2 deras-cli
```

## From source

With Git and [rustup](https://rustup.rs). The repository names its own toolchain, and rustup installs it:

```sh
git clone https://github.com/aprian1337/deras.git
cd deras
cargo install --locked --path crates/deras-cli
```

## Check it, and keep it current

`deras version --check` prints the version and whether there is a newer one. `deras upgrade` installs that one if the install script put the program there, and otherwise prints the command that does. [Releases](@/docs/internals/releases.md) says how to verify a download by hand and what the check sends.

Next: [write and read your first messages](@/docs/get-started/quickstart.md).
