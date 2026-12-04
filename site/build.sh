#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Builds the site into public/: Zola for the pages, Pagefind for the search
# index. Cloudflare Workers Builds runs this script; CI and `cargo xtask site`
# run the same two tools at the same versions.
#
# Usage: ./build.sh [base-url]

set -euo pipefail
cd "$(dirname "$0")"

zola_version=0.23.6
# SHA-256 of the x86_64 musl release archive, as recorded by taiki-e/install-action.
zola_sha256=7d77a4220a4f699cba2fc0e0c7859f780e887e269159ad4fab90e11ea16c906f
pagefind_version=1.6.0
# Production is served at deras.aprian1337.dev. Workers Builds sets
# WORKERS_CI_BRANCH; a branch other than main deploys as a preview at
# <branch>-deras.dwikyapriyan.workers.dev, so its pages must link there and
# not to production.
default_url=https://deras.aprian1337.dev
branch="${WORKERS_CI_BRANCH:-main}"
if [ "$branch" != main ]; then
  slug=$(printf '%s' "$branch" | tr '[:upper:]' '[:lower:]' | tr -cs 'a-z0-9' '-' | sed 's/^-*//; s/-*$//' | cut -c1-57)
  default_url="https://$slug-deras.dwikyapriyan.workers.dev"
fi
base_url="${1:-$default_url}"

zola=zola
if ! command -v zola >/dev/null || [ "$(zola --version)" != "zola $zola_version" ]; then
  mkdir -p .tools
  archive=".tools/zola-$zola_version.tar.gz"
  if [ ! -f "$archive" ]; then
    curl --proto '=https' --tlsv1.2 -sSfL -o "$archive.part" \
      "https://github.com/getzola/zola/releases/download/v$zola_version/zola-v$zola_version-x86_64-unknown-linux-musl.tar.gz"
    echo "$zola_sha256  $archive.part" | sha256sum -c --quiet
    mv "$archive.part" "$archive"
  fi
  tar -xzf "$archive" -C .tools zola
  zola=.tools/zola
fi

"$zola" build --base-url "$base_url"
npx --yes "pagefind@$pagefind_version" --site public
