# Deras design

A visitor should first see a real object, three rain gauges filling at their own pace, and a headline that says what Deras is in one sentence. Then the log works in front of them: one partition, simulated in the browser, that they can break. Everything else is plain type on aluminium grey and stays quieter than those two pictures.

This is the design system for the website and, from M3, the web console. It was made with the [ui-skills](https://github.com/aprian1337/ui-skills) workflow (`find-ui-references`, `build-ui`, `make-ui-images`, `add-ui-motion`, `check-ui`), the [ui-ux-pro-max](https://github.com/nextlevelbuilder/ui-ux-pro-max-skill) skill's data on open source project pages, and the repository's `ui-taste` skill. Read it before any UI work. `site/src/styles/tokens.css` holds the tokens below; a change to a token changes this file in the same pull request.

## Why this direction

Three earlier designs from December 2026 were dropped. Night rain (charcoal, Unbounded, glass panels), a river staff gauge (yellow and black, Barlow), and a dark Linear-style page with a gradient serif headline, light rays, an isometric slab and bento cards. The maintainer called the last one AI slop, the type above all: it was the default pairing of a display serif with Inter on near-black.

A fourth round kept that design's picture and model and made the page read as a serious open source project: sentence-case headings, the commands to try it in the first screen, an argument for why Deras exists, what CI checks on every pull request, and a section on contributing. That structure comes from ui-ux-pro-max's "Open Source Project Landing" profile (Hero + Install + Contribute, Minimalism and Swiss style, and its anti-patterns: no install command, weak contributor proof, marketing fluff).

The design starts from type and objects that belong to Deras. The name means a downpour in Indonesian, and a log that fills and is read back is what a rain gauge does, so the main picture is rain gauges. The type is the type every Rust developer reads daily in rustdoc. The grey, the black ink, the headings that end in a full stop and the object photographed on a plain ground come from teenage engineering, whose product pages show one well-made object and then explain it in short, plain sentences.

## References

Copy how these solve a problem. Never copy their logos, artwork or text.

| Reference | What we took | Where it is used | How we know |
| --- | --- | --- | --- |
| [teenage engineering, OP–1 field](https://teenage.engineering/products/op-1) | The page ground #d0d1d3, black ink and one small warm signal colour (their red record key; ours is the logo's orange); one product object photographed large on that ground, then short captions under pictures; short headlines of about 72px ending in a full stop ("the beauty of evolution."); a plain specifications list in two columns of label and value | The canvas and ink, the hero picture and its caption, the full stop on every heading, the read modes and the list of checks | Opened at 1440 x 900 on 24 Dec 2026; colours sampled from the screenshot, sizes estimated from it, not measured from CSS |
| [rustdoc](https://doc.rust-lang.org/std/) | Fira Sans for headings and the interface, Source Serif 4 for reading text, at about 16px with 1.5 line height (17px here) | Headings everywhere; the docs' reading text | Read from `src/librustdoc/html/static/css/rustdoc.css` in rust-lang/rust on 24 Dec 2026 (`--font-family: "Source Serif 4"`, `--font-family-code: "Source Code Pro"`, headings in `"Fira Sans"`) |
| [Bartosz Ciechanowski, Moon](https://ciechanow.ski/moon/) | An explorable explanation: a narrow column of plain prose beside a live demo that the reader can change, each paragraph naming what the demo shows; demos on their own plain panel | The section "watch one log do both jobs." | Opened at 1440 x 900 on 24 Dec 2026 |
| [ui-ux-pro-max](https://github.com/nextlevelbuilder/ui-ux-pro-max-skill), product profile "Open Source Project Landing" | The page's order (hero with the commands to run, value, how it works, proof, roadmap, contributing); Minimalism and Swiss style: one accent, no shadows or gradients, a grid, clear type hierarchy; its "Dashboard Data" pairing of Fira Sans with Fira Code; one primary button per screen | The whole landing page; code everywhere | Its `search.py --design-system` and `--domain product`, `style` and `typography` results, run on 24 Dec 2026 at commit 813772f |
| [Antithesis](https://antithesis.com/) | How a testing product proves itself: a short claim about deterministic simulation followed by the thing working, not by logos or numbers | The section "built to be broken on purpose." and its real terminal output | Opened at 1440 x 900 on 24 Dec 2026 |

Looked at and not taken: Dribbble's "rain weather website" results (glass weather cards, blurred bokeh, gradient phones), which are weather apps, not a broker; Antithesis's plum and salmon colours and its typewriter serif, which are its own brand.

Pictures: the gauges were rendered (a three-quarter view for the landing page, a front view for the docs' front page) for this site with `make-ui-images` from `site/art/gauges.mjs`. The free photo and archive hosts that skill searches (Openverse, Wikimedia Commons, Unsplash, Pexels) could not be reached from the build machine on 24 Dec 2026, so there are no photos.

## Principles

1. **Show how to run it before anything else.** The first screen has the commands that work today, and every claim links to the page that backs it.
2. **One object, one working model.** The hero shows a real object that stands for the log; the second section shows `site/src/scripts/logsim/sim.ts` running. No orb, glow, gradient or stock illustration stands in for the product.
3. **Grey, ink and one orange.** The page is aluminium grey with black ink. Orange, from the logo, marks the one action on a screen, what is committed, and what needs attention (dead letters). The water blue from the picture marks a record in flight, and nothing else.
4. **Type does the layout.** Sections are separated by space and a size change, not by cards, shadows or icons. A rule above a group, or one hairline between the rows of a list, is the most a section gets.
5. **Say what is real.** No release yet, no benchmark yet. Planned features carry the milestone that builds them, in the same sentence or tag.
6. **Sentence case everywhere.** Headings are short statements that end in a full stop; buttons and labels are sentence case, never capitals.

## Color

| Token | Light | Dark | Use |
| --- | --- | --- | --- |
| `canvas` | #d0d1d3 | #141516 | Page; a record that is ready |
| `raised` | #e4e5e7 | #1d1f21 | The diagram's panel, command blocks |
| `muted` | #c3c5c8 | #1d1f21 | Quiet buttons on hover, tags |
| `ink` | #141516 | #e8e9ea | Text, outlines, the diagram's lines |
| `ink-secondary` | #45484d | #aab0b8 | Supporting text, captions, numbers in the diagram |
| `line` | #a9acb1 | #2f3235 | Dividers between list rows |
| `accent` | #e8590c | #e8590c | The main button, the rings in the picture, the current milestone, dead letters. Ink text on it (5.1:1) |
| `accent-hover` | #d24f0a | | The main button on hover |
| `accent-ink` | #8a3406 | #ff8a4c | Links inside text (5.3:1 on canvas, 7.8:1 on dark) |
| `water` | #5193ba | | A record or a worker in flight. Ink text on it (5.4:1) |
| `water-deep` | #2a6a93 | | Its outline; the falling drops |
| `settled` | #b4b7bb | | An acknowledged record |

Docs only: the dark theme's lines and greys use #dcdee0, #c3c7cc, #6f757d, #2f3235, #26292c, #3a1c0b and #ffc7a6; the light theme's use #222427, #55595f, #7d8187, #bfc1c4, #f3c9b1 and #5c2304.

Where the colors come from: the grey and ink were sampled from teenage engineering's OP–1 field page (#d0d1d3 ground, #090909 ink); the orange is the logo's #e8590c; the water blue was sampled from the rendered gauges (#5193ba), whose water is dyed, as in a demonstration gauge, so the level reads at a glance.

How much: on the first screen at 1440 x 900, grey covers about 80%, the picture about 35% of the width with its black caps and blue water, black text about 6%, orange under 2% (the button and three rings).

Two palettes considered: warm paper with ink and orange, which is the usual escape from dark pages and reads like many AI-built sites; and aluminium grey, which is cool, rarely used by message brokers (Kafka and its rivals are white or dark navy) and matches the gauges' metal tray. Grey was chosen.

## Picture

The hero is `public/img/gauges.webp`: three clear 10 cm rain gauges (the common plastic kind, 36 cm tall) on one aluminium tray, labelled p0, p1 and p2, filled with blue-dyed water to 74%, 46% and 60%, each with an orange ring a little under or at the water line. It stands for one stream with three partitions; the ring is the committed offset, and water above it has arrived but is not yet safe. It is rendered from `site/art/gauges.mjs` with `make-ui-images`' `render-object.mjs` at turn −30°, tilt 24°, 1501 x 1600, and shown at most 720px wide, running off the right edge.

The second picture is the live diagram, an SVG built from `site/src/scripts/logsim/flat.ts`. The server draws the first frame from the model after a fixed warm-up of 260 steps of seed 7, and `stage.ts` plays on from the same seed, so the diagram is complete without JavaScript and identical with it. Drops fall from the top into the head; the row slides one record left as each lands; a triangle marks the stream reader; three workers below hold one record each; dead letters collect in the corner. Visitors can stop a worker or pause.

## Type

| Role | Family | Size | Weight | Line height | Tracking |
| --- | --- | --- | --- | --- | --- |
| Display | Fira Sans | 44 to 76px (`clamp(2.75rem, 1.5rem + 4vw, 4.75rem)`) | 500 | 1.02 | −0.022em |
| Heading | Fira Sans | 30 to 44px for sections, 17px for items | 500; 600 for items | 1.08; 1.35 | −0.022em; 0 |
| Body | Fira Sans on the landing page; Source Serif 4 for the docs' reading text | 18px (20px for the hero's lede, 16px in lists); 17px in the docs | 400 | 1.6 | 0 |
| Control | Fira Sans | 15 to 16px; 12 to 14px for captions and the diagram | 500 | 1.2 | 0 |
| Code | Fira Code | 14px | 400 | 1.65 to 1.7 | 0 |

Fira Sans is bundled at 400, 500 and 600; Source Serif 4 and Fira Code as variable fonts, all from Fontsource with no other host.

## Shape and layout

- Radius by size of the thing: 6px for buttons, keys, command blocks and the diagram's records; 14px for the diagram's panel and the terminal; a full pill for tags (the 0.0.2 tag, milestone states, the current milestone's ring).
- Page width and side padding: 1240px with 40px sides on desktop, 20px on phones. Sections are 128px apart (80px on phones).
- What changes on a phone: the hero stacks as text, command and picture, and the picture is cropped by the right edge; the header's links move under the logo; the four reasons, the checks and the rules become one column; the diagram's panel runs nearly edge to edge, and its words are drawn twice as large with short worker names (`w2 040`); the read modes put the release tag beside the name; the roadmap's milestone ids sit above their names.

## Motion

| Duration | Easing | Use |
| --- | --- | --- |
| 120ms | ease-out | Hover and press on buttons and keys (press moves 1px) |
| 240ms | ease-out | A record or worker changing colour in the diagram |
| 380ms | cubic-bezier(0.22, 1, 0.36, 1) | The signature moment: the row sliding one record left as a drop lands in the head |

Drops accelerate as they fall (position goes with the square of time). Nothing on the page moves on scroll. With reduced motion: drops are hidden and the row does not slide, but the diagram still updates once per step, so it still shows the log working.

## Words

Plain, short, second person, using the glossary's terms. Headings are sentence-case statements with a full stop ("Where it stands."). Buttons name the result ("Run it from source", "Read the docs"). Planned work says which milestone builds it. Never: "blazing", "next-generation", "seamless", invented numbers, customer logos.

## Docs

Starlight in the same tokens. Light theme on the aluminium grey, dark theme on #141516; the interface in Fira Sans and reading text in Source Serif 4, as in rustdoc; page titles in the landing page's heading style; the current page in the sidebar marked with a short orange tick, like the roadmap's scale.

The sections, in order: Getting started (run from source today, self-hosting), How it works (the design, guarantee by guarantee), Guides, Reference (generated from the code) and For contributors. The front page says where to start by goal. Each section's own page ends with its pages and their descriptions.

## Console (from M3)

The console uses these tokens at a higher density: Fira Sans for the interface, Fira Code for offsets and counts with tabular figures, Source Serif 4 only for longer help text. Water blue marks in flight, settled grey marks done, orange marks what needs attention. Each screen starts from its task (find the lagging consumer, redrive the dead letters), and every data view has empty, loading and error states that name the cause and the next step.

## Verification

- Each UI pull request has screenshots at 1440 x 900 and about 400px wide from the Cloudflare preview of its branch, the `check-ui` source scan and page check, and a keyboard pass: Tab in visual order, visible focus, the diagram's keys work from the keyboard.
- No generated target image exists for this design, so nothing claims a 1:1 match with a reference. The references above set structure, type, colour and timing.
