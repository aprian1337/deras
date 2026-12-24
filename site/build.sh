#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Builds the site into dist/: Astro and Starlight for the pages, Pagefind for the search index,
# then scripts/postbuild.mjs for the Content-Security-Policy and the link check. Cloudflare
# Workers Builds runs this script; CI and `cargo xtask site` run the same steps.
#
# Usage: ./build.sh

set -euo pipefail
cd "$(dirname "$0")"

# Production is served at deras.aprian1337.dev. Workers Builds sets WORKERS_CI_BRANCH; any
# other branch deploys as a preview, reachable at both <branch>.deras.aprian1337.dev and a
# per-deployment URL. A preview carries no absolute site URL and no canonical link, so it
# works on either host.
preview=false
if [ "${WORKERS_CI_BRANCH:-main}" != main ]; then
  preview=true
fi

npm ci --no-audit --no-fund
if [ "$preview" = true ]; then
  DERAS_PREVIEW=1 npm run build
  # Cloudflare marks only workers.dev previews noindex, so custom-domain previews say it
  # themselves.
  printf '\n# Preview build: keep it out of search engines.\n/*\n  X-Robots-Tag: noindex\n' >> dist/_headers
else
  npm run build
fi
