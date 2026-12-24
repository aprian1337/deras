# 0013. Build the website with Astro and Starlight

- Status: Accepted
- Date: 2026-12-24
- Issue: #181
- Supersedes: the "Site generator" and "Search" rows of PLAN 17.1, and the "Docs website" row of PLAN 6.1

## Context

PLAN 17.1 chose Zola for the website and Pagefind for search, and PLAN 6.1 ruled out JavaScript site frameworks because they "break the native-Rust toolchain". That reasoning came from the product. The pure-Rust rule ([0004](0004-pure-rust-rule.md)) is about what ships in the Deras binary and what a contributor needs to build it; the website ships nothing in the binary, and its build already needed Node.js, because Pagefind ran through `npx`.

The maintainer asked on 2026-12-24 for the website to be rebuilt: a landing page that shows what Deras does, with motion that is not monotone, using modern libraries and frameworks if they help, while still reading as an open source project.

What the Zola site could not do well:

- **Interactive pages.** The landing page's main idea is one log read three ways. A static diagram can only describe it. A live model, which a visitor can pause, replay from a seed, and disturb by stopping a worker, needs bundled, typed client code with tests. Zola copies static files and has no bundler, no type checking, and no test runner.
- **Docs features we would otherwise build by hand.** The Zola site had hand-written templates and scripts for the sidebar, the table of contents, search, the theme toggle, and the mobile menu, about 1,400 lines in all. Each one needed its own accessibility work.

Facts this decision relies on:

- Astro 7 builds static HTML and ships JavaScript only for the parts of a page that need it. Starlight 0.43 is its documentation theme, with an accessible sidebar, table of contents, previous and next links, a theme switch, and Pagefind search built in.
- Astro reads TOML front matter, so the pages the reference generators in `crates/` write (`+++` front matter and `@/docs/...md` links) build without changes to the generators. A small Markdown plugin rewrites those links.
- The built site is still plain static files on Cloudflare Workers static assets, with the same URLs as before.

## Decision

**The website is built with Astro and Starlight.** `site/` keeps its content in `site/content/` in the existing format. The landing page is an Astro page with its own components; the docs are Starlight pages, styled with the tokens in [DESIGN.md](../../DESIGN.md).

- **Client code is TypeScript, small, and tested.** The landing page's log model (`site/src/scripts/logsim/sim.ts`) is deterministic and seeded, like `deras-sim`, and its invariants are tested with Node's test runner in CI. Motion is CSS and small animation loops over SVG and canvas; a motion library is added only where those cannot express it.
- **The Content-Security-Policy stays strict.** No inline code runs unless its SHA-256 hash is in the policy. `site/scripts/postbuild.mjs` computes the hashes from the built pages and writes the policy into `_headers`, then checks every internal link and anchor and that no page loads anything from another origin. A failure fails the build.
- **Dependencies are pinned in `site/package-lock.json`,** installed with `npm ci`, and audited by `npm audit` before they are added.

## Alternatives

- **Keep Zola and add a bundler for the landing page.** Two build tools for one site, and the docs features would stay hand-written.
- **A Rust framework (Leptos) for the website.** Leptos is the console's framework (PLAN 6.1). A static documentation site would need its own Markdown pipeline, search, and docs layout, which is the work Starlight already does. The console decision is unchanged.
- **Docusaurus or VitePress.** Both are mature. Docusaurus ships React to every page; VitePress ships Vue as a single-page app. Astro ships no framework runtime to pages that need none.

## Consequences

- A contributor needs Node.js 22.23.4 or later to build the site, as Astro requires. Nothing else in the repository needs it.
- Dependabot keeps `site/package-lock.json` current; a dependency update that breaks the build fails the "Documentation site" check.
- Starlight's own markup changes with its releases. Styling goes through its documented CSS custom properties and component overrides, not its internal class names, wherever it can.
- Revisit if the site needs server-side code, if Starlight stops being maintained, or if Pagefind's search no longer covers what the docs need.
