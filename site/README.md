<!-- SPDX-FileCopyrightText: 2026 The Deras Authors
SPDX-License-Identifier: Apache-2.0 -->

# Documentation site

The Deras website and documentation, built with [Astro](https://astro.build) and [Starlight](https://starlight.astro.build) and searched with [Pagefind](https://pagefind.app) ([ADR 0013](../docs/adr/0013-website-on-astro-and-starlight.md)). The visual design follows [DESIGN.md](../DESIGN.md).

## Build and run

You need Node.js 22.23.4 or later (`.node-version` names the major version CI and Cloudflare use).

```sh
cargo xtask site          # build into site/dist, as Cloudflare does (runs build.sh)
cargo xtask site serve    # live reload at http://localhost:4321 (search needs a full build)
cargo xtask site check    # test the landing page's model, build, and check every link and anchor
```

Or from `site/`: `npm ci`, then `npm run dev`, `npm test`, or `npm run build`.

`npm run build` runs `astro build`, then [`scripts/postbuild.mjs`](scripts/postbuild.mjs), which fails the build if any internal link or anchor is broken, if a page loads anything from another origin, or if a page has an inline event handler. It then writes the Content-Security-Policy into `dist/_headers`, allowing inline scripts and style attributes only by their SHA-256 hash.

## Layout

| Path | Holds |
|---|---|
| `content/docs/` | Pages in Markdown, one folder per section: get started, how it works, guides, reference, internals. A section's own page is its `_index.md`. Front matter is TOML (`+++`) and links between pages are written `@/docs/section/page.md`, the format the reference generators in `crates/` write; `src/plugins/zola-links.mjs` turns those links into URLs |
| `src/pages/index.astro` | The landing page |
| `src/components/landing/` | The landing page's live diagram (`LogStage.astro`) and the GitHub mark (`GitHubMark.astro`) |
| `src/scripts/logsim/` | The landing page's model of one partition (`sim.ts`, seeded and deterministic), the diagram's geometry shared by the server and the browser (`flat.ts`), and the player that animates it (`stage.ts`) |
| `src/styles/` | `tokens.css` (the tokens in DESIGN.md), `fonts.css` (Fira Sans, Source Serif 4 and Fira Code from Fontsource), `docs.css` (Starlight in those tokens), `landing.css` |
| `art/` | The source of the rendered pictures: `gauges.mjs`, three rain gauges, rendered to `public/img/` with the `make-ui-images` skill's `render-object.mjs` (see below) |
| `src/lib/sidebar.mjs` | Builds the docs sidebar from the sections and the `weight` in each page's front matter |
| `tests/` | Tests of the model, run with Node's test runner (`npm test`) |
| `public/` | Files served as they are: the favicon, the pictures in `img/`, and `_headers` (security headers and caching) |
| `wrangler.jsonc` | Cloudflare Workers config: static assets from `dist/`, no script |

To render the pictures again, with Node 20, three and Playwright with Chromium in a scratch folder outside the site:

```sh
node render-object.mjs site/art/gauges.mjs --out site/public/img/gauges.webp --turn -30 --tilt 24 --width 1600
node render-object.mjs site/art/gauges.mjs --out site/public/img/gauges-front.webp --turn 0 --tilt 10 --width 1400 --height 1000
```

`render-object.mjs` comes from [ui-skills](https://github.com/aprian1337/ui-skills) (`skills/make-ui-images/scripts/`). The site does not ship three.js; the pictures are plain WebP files.

To add a page, put a Markdown file in a section's folder with `title`, `description`, and `weight` in its front matter. The sidebar orders a section's pages by `weight`.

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

Production is served at <https://deras.aprian1337.dev>, a Workers custom domain on the `aprian1337.dev` zone in the same Cloudflare account. Cloudflare manages its DNS record and TLS certificate. `wrangler.jsonc` declares the domain under `routes` with `previews_enabled: true` and sets `workers_dev: false` and `preview_urls: false`, so nothing is served on `workers.dev`. Every production page names its canonical URL on the custom domain. A push to any other branch that changes `site/` builds a preview at `https://<branch>.deras.aprian1337.dev`, with every character other than a letter or digit in the branch name replaced by `-`; Cloudflare creates the wildcard DNS record and certificate for `*.deras.aprian1337.dev`, and posts the URL as a comment on the pull request. Each preview deployment is also reachable at `https://<deployment>-<branch>.deras.aprian1337.dev`. Cloudflare adds `X-Robots-Tag: noindex` only to `workers.dev` previews, so `build.sh` appends it to `_headers` in preview builds. `build.sh` reads `WORKERS_CI_BRANCH` and builds previews without an absolute site URL, so every link is root-relative and a preview works on both URLs; absolute links to one host would be blocked by the other's Content-Security-Policy. Previews carry no canonical link and no sitemap. Previews need the `previews` block in `wrangler.jsonc`, even though it is empty.

CI tests the landing page's model, builds the site, and checks its internal links on every pull request (the "Documentation site" job).

External links are checked once a week by `.github/workflows/links.yml`, with [lychee](https://github.com/lycheeverse/lychee) on the built HTML. External sites fail now and then for reasons outside this repository, so the check never blocks a pull request. Instead it keeps one issue, "Broken external links on the documentation site", up to date: opened or updated while a link is broken, closed by the first run where every link works. Links to this repository's files (`github.com/<owner>/<repo>/blob/main/...`) are checked against the checkout, so they work while the repository is private and catch a renamed or deleted file. To run it now, start the workflow from the Actions tab, or locally:

```sh
npm ci && npm run build
lychee --exclude '^https://deras\.aprian1337\.dev' 'dist/**/*.html'
```
