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
# WORKERS_CI_BRANCH; any other branch deploys as a preview, reachable at both
# <branch>.deras.aprian1337.dev and a per-deployment URL. A preview is built
# with root-relative links so it works on either host: absolute links to one
# host would be blocked by the other's Content-Security-Policy.
default_url=https://deras.aprian1337.dev
preview=false
if [ "${WORKERS_CI_BRANCH:-main}" != main ]; then
  default_url=/
  preview=true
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
# Cloudflare marks only workers.dev previews noindex, so custom-domain previews
# say it themselves.
if [ "$preview" = true ]; then
  printf '\n# Preview build: keep it out of search engines.\n/*\n  X-Robots-Tag: noindex\n' >> public/_headers
fi
npx --yes "pagefind@$pagefind_version" --site public
