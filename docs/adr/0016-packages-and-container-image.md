# 0016. The package repositories are an index over the GitHub Releases, and the image only packs their binaries

- Status: Accepted
- Date: 2026-12-25
- Issue: #186

## Context

PLAN 5.16 asks for `.deb` and `.rpm` packages from signed apt and dnf repositories, and for a container image for amd64 and arm64: distroless, not root, a read-only file system, signed, with an SBOM. Open were where the repositories are hosted, who holds the key that signs them and how it is replaced, which distributions the packages work on, and how the image is built for two architectures.

Three facts matter:

- A release already has a place for files, the GitHub Release, and a program for each architecture, which `dist` builds on Ubuntu 22.04.
- Clients of apt and dnf ask for fixed paths under one address, and follow redirects. The site already redirects one file to a branch of the repository (ADR 0015).
- Docker's default seccomp profile refuses `io_uring`, and has since 2023. Without it a node runs on its slower polling driver.

## Decision

**The repositories are only an index.** The packages are files of the GitHub Release. The indexes of apt and dnf are on a branch of their own, `packages`, and `https://deras.aprian1337.dev/apt` and `/rpm` redirect to one or the other. A release adds a few kilobytes to the branch, no server or bucket has to be paid for or looked after, and the addresses stay if the files ever move.

**They are written anew each time**, from the packages of the ten newest releases (`packaging/repositories.sh`). There is no state to repair: running the workflow again gives the same repositories. The index before is kept one release longer, because a client that has just read it still asks for its files, and apt fetches indexes by hash.

**One suite for every distribution.** The packages hold one program, a unit, a user and a configuration file, and need only glibc 2.34, which is Ubuntu 22.04, Debian 12, Rocky Linux 9 and everything newer. CI installs, upgrades and removes them on the oldest and the newest of each.

**One OpenPGP key signs the repositories and each `.rpm`.** Its primary half certifies and stays offline. A subkey signs for two years and is the secret `PACKAGE_SIGNING_KEY` of the environment `packages`, which only `main` and `v*` tags can use. A new subkey under the same primary key replaces it: the published key file then holds both, and nobody has to trust anything new. It is RSA with 4096 bits, which every supported version of rpm checks. Setup instructions name the key for this repository only (`Signed-By`, `gpgkey`) and never turn a check off.

**Removing the package keeps the data.** So does purging it: only whoever runs the node knows that nobody needs the streams any more. On Debian and Ubuntu the service starts when it is installed, on Fedora and Rocky Linux when it is enabled, as each distribution does it. Until `/etc/deras/deras.toml` says otherwise, it listens on the machine itself only.

**The image packs the binaries of the release** onto distroless `cc-debian13`, so both architectures build on one machine without emulation, and what runs in the container is the file that was tested and signed. It holds no shell. The node runs as user 65532 and writes to `/var/lib/deras` only.

**The image is signed the way the files are**, with the workflow's identity, for each platform and for the index over them. The SBOM comes from the image itself: `cargo-auditable` has the compiler note in the program which crates it was built from, and `syft` reads that and the packages of the base. Each platform's SBOM is attached to it as a signed attestation, and the ones of the archives are files of the release.

**The compose file comes with a seccomp profile**, Docker's own plus the three calls of `io_uring`. Without it the node runs on the polling driver and logs a warning that says why.

## Alternatives

- **A hosting service for packages** (Packagecloud, Cloudsmith) or an object store. It works, and costs an account, money past a limit, and a credential that can publish.
- **GitHub Pages, or the site's own files, with the packages inside.** Ten releases are half a gigabyte that every clone or deployment carries.
- **The Open Build Service, Launchpad or COPR.** They build from source on their machines, so the program is not the one that was tested, and each has its own rules for what it takes.
- **A suite for each distribution.** The packages would be the same files under other names.
- **`Valid-Until` in the apt index**, so that nobody can hold back an update by serving an old one. It would have to be signed every week. `deras version --check` notices a list that is held back (ADR 0015).
- **An Alpine or scratch image with a static binary.** musl's allocator and resolver are slower and behave differently from what the tests run on.
- **`seccomp=unconfined`** in the compose file. It gives away far more than three system calls.

## Consequences

- A maintainer has to make the key once and put it in place (`docs/internals/releases` on the site). Until then releases carry unsigned `.rpm` files, and there are no repositories.
- The first push of the image makes a private package on ghcr.io, which a maintainer has to make public once.
- For up to five minutes after a release, GitHub's cache can serve the new index of dnf with the old signature. dnf then refuses the repository, says so, and works the next time.
- Whoever can publish a GitHub Release cannot change what apt and dnf install: the index holds the checksum of each package.
- Docker's profile changes with its releases. Dependabot does not watch it; it is compared by hand when a base image moves.
