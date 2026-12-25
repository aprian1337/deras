# 0015. One signed list tells every tool about releases, and `deras upgrade` runs the release's own installer

- Status: Accepted
- Date: 2026-12-25
- Issue: #185

## Context

PLAN 18.2 asks for one file that every tool learns about releases from, signed with an Ed25519 key, protected against being replaced by an old copy, and served from the documentation site. PLAN 18.3 asks for `deras upgrade`, for programs that the Deras installer put there. Open were the format of the file, where it lives, who can sign it, and how the new program gets onto the disk.

Three facts about the surroundings matter:

- The site deploys from `main`. A release happens on a tag, and the list has to be signed again every week whether or not anything changed.
- `dist` builds the archives and a shell installer for each release. The installer holds the checksum of every archive and refuses one that does not match. It leaves a receipt that says where it installed.
- Releases are also signed with Sigstore and have build provenance. Checking either takes a client that is larger than the rest of the CLI, and a network service.

## Decision

**The signed part is a string.** `releases.json` holds a `payload`, which is JSON inside a string, and `signatures` over the bytes of that string. A reader checks exactly the bytes it then parses, so no rule about writing JSON the same way twice is needed, and nothing in the list is parsed before its signature is right. `crates/deras-release` reads and writes it and touches neither a clock nor the network.

**Two keys can sign, and either is enough.** The public halves are compiled into the program (`crates/deras-cli/release-keys.txt`). To replace a key, the next release carries the new one beside the old one, the workflow signs with both for a while, and then the old one goes.

**The list has a number and a day it runs out.** The number goes up with every signature. The CLI remembers the highest it has seen and refuses a lower one. Past the day, 30 days after the last signature, it still answers and warns that newer releases may be missing. The workflow signs every week, so three runs can fail before anyone sees the warning.

**The list lives on a branch of its own**, `release-manifest`, one commit for each version of it. The site redirects `/releases.json` there. A signature is a push of one file, not a change to `main` and not a deployment of the site, and the history of the branch shows every list there ever was.

**The keys are a secret of the environment `release-manifest`,** which only `main` and `v*` tags can use. PLAN 18.2 asked for a maintainer's approval of each use. That would make a person sign every Monday, and the first holiday would show every user a warning. Merging the release pull request is the approval; it takes the same person.

**`deras upgrade` runs the installer script of the new release.** It downloads the script, checks it against the checksum in the signed list, and runs it with the directory from the receipt. The script checks the archive against the checksum it holds. So the signature covers the list, the list covers the script, and the script covers the program. A mirror needs only the files of the release beside the list.

**Whoever installed the program upgrades it.** Without a receipt for the running program, `deras upgrade` changes nothing and prints the command for Homebrew, the system's packages, a container or cargo, whichever put it there.

**The notice is quiet.** After a command, the CLI prints one line if it knows of a newer release, only to a terminal and only for a person: not in CI, not with `--quiet` or `--output json`. It looks at most once a day, beside the command, and a command that is done waits half a second for it at most. The request holds the version as its `User-Agent` and nothing else. `DERAS_NO_UPDATE_CHECK=1` turns it off.

**How much a release matters comes from its changelog** (features, or only fixes), and a maintainer can say otherwise by running the workflow by hand. Whether a fix is for a vulnerability or for lost data is for a person to say.

## Alternatives

- **`axoupdater`, the library behind dist's own updater.** It asks the GitHub API for the newest release, which PLAN 18.2 rules out, it has no signed list, and it brings its own HTTP client. What it does after that is run the same installer script.
- **Unpacking the archive in the CLI.** It needs a decoder for `.tar.xz` and a second copy of what the installer knows about where things go.
- **The list in the site's repository folder.** Every signature would be a commit on `main` and a deployment, and a failed deployment would hold back a security release.
- **A file attached to the newest GitHub Release.** It cannot be found without asking the API which one that is, and signing it again would change a published release.
- **The Update Framework as it stands**, with its roles and four files. It protects against more, such as a stolen online key, and has no maintained Rust client that fits. The number, the day it runs out and two keys cover the attacks that matter to a single file.

## Consequences

- A maintainer has to make the keys once and put them in place before the first release (`docs/internals/releases` on the site). Until then the CLI says that it trusts no key, and nothing else changes.
- Whoever has a signing key can name any installer script. The environment and the audit log of the repository are what protects it. Losing it means a release with new keys that users install by hand.
- The CLI trusts the installer script to do as `dist` writes it. CI installs with it on every change to the release, and gives it an archive with a changed byte.
- The node does not check for updates itself; that comes with the control plane in M3, from the same list.
