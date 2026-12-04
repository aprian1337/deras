<!-- SPDX-FileCopyrightText: 2026 The Deras Authors
SPDX-License-Identifier: Apache-2.0 -->

# Documentation site

The Deras website and documentation, built with [Zola](https://www.getzola.org) and searched with [Pagefind](https://pagefind.app). The visual design follows [DESIGN.md](../DESIGN.md).

## Build and run

```sh
cargo xtask site          # build into site/public, with the search index
cargo xtask site serve    # live reload at http://127.0.0.1:1111 (search needs a full build)
cargo xtask site check    # check internal links and anchors
```

`cargo xtask site` runs [`build.sh`](build.sh), which uses Zola 0.23.6 from your `PATH` or downloads it and checks its SHA-256, then runs Pagefind 1.6.0 through `npx`. You need `curl` and Node.js.

## Layout

| Path | Holds |
|---|---|
| `content/` | Pages in Markdown. `docs/` has one folder per section: get started, how it works, guides, reference, internals |
| `templates/` | Tera templates. `index.html` is the landing page; `partials/` holds the sidebar, the table of contents, and the diagrams |
| `static/` | CSS, JavaScript, the display font, logos, and `_headers` (security headers and caching) |
| `wrangler.jsonc` | Cloudflare Workers config: static assets from `public/`, no script |

No inline scripts or styles: the Content Security Policy in `static/_headers` forbids them.

## Deploys

Cloudflare Workers Builds builds and deploys the site; no Cloudflare token is stored in GitHub. Its settings live in the Cloudflare dashboard (Workers, `deras`, Settings, Build) and are recorded here:

| Setting | Value |
|---|---|
| Git repository | `aprian1337/deras` |
| Production branch | `main` |
| Root directory | `site`, for production and previews |
| Build command | `./build.sh`, for production and previews |
| Deploy command | `npx wrangler deploy` |
| Preview builds | enabled |
| Preview command | `npx wrangler preview` |
| Build watch paths | include `site/*` |

Production is served at <https://deras.aprian1337.dev>, a Workers custom domain on the `aprian1337.dev` zone in the same Cloudflare account. Cloudflare manages its DNS record and TLS certificate. `wrangler.jsonc` declares the domain under `routes` with `previews_enabled: true` and sets `workers_dev: false` and `preview_urls: false`, so nothing is served on `workers.dev`. Every production page names its canonical URL on the custom domain. A push to any other branch that changes `site/` builds a preview at `https://<branch>.deras.aprian1337.dev`, with every character other than a letter or digit in the branch name replaced by `-`; Cloudflare creates the wildcard DNS record and certificate for `*.deras.aprian1337.dev`, and posts the URL as a comment on the pull request. Each preview deployment is also reachable at `https://<deployment>-<branch>.deras.aprian1337.dev`. Cloudflare adds `X-Robots-Tag: noindex` only to `workers.dev` previews, so `build.sh` appends it to `_headers` in preview builds. `build.sh` reads `WORKERS_CI_BRANCH` and builds previews with root-relative links (`base_url = "/"`), so a preview works on both URLs; absolute links to one host would be blocked by the other's Content-Security-Policy. Previews carry no canonical link. Previews need the `previews` block in `wrangler.jsonc`, even though it is empty.

CI builds the site and checks its internal links on every pull request (the "Documentation site" job).

External links are checked once a week by `.github/workflows/links.yml`, with [lychee](https://github.com/lycheeverse/lychee) on the built HTML. External sites fail now and then for reasons outside this repository, so the check never blocks a pull request. Instead it keeps one issue, "Broken external links on the documentation site", up to date: opened or updated while a link is broken, closed by the first run where every link works. Links to this repository's files (`github.com/<owner>/<repo>/blob/main/...`) are checked against the checkout, so they work while the repository is private and catch a renamed or deleted file. To run it now, start the workflow from the Actions tab, or locally:

```sh
zola build
lychee --exclude '^https://deras\.aprian1337\.dev' 'public/**/*.html'
```
