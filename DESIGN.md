# Deras design

A visitor should first see a chart: a river on buff land, its water in three blues that deepen towards the channel, offsets running down it like soundings, and an orange buoy moored where the log is committed. Beside it, a headline that says what Deras is in one sentence and the commands that run it today. Below, the page alternates between the chart by day (white, buff land, blue shallows) and the chart at night (navy), so every section has its own ground.

This is the design system for the website and, from M3, the web console. It was made with the [ui-skills](https://github.com/aprian1337/ui-skills) at commit b23a098 (`build-ui`, the `find-ui-references` library, `add-ui-motion`, `make-ui-images` and the `check-ui` scans), [ui-ux-pro-max](https://github.com/nextlevelbuilder/ui-ux-pro-max-skill), [unslop](https://github.com/heydamir/unslop) by Damir Sokolovsky, and the repository's `ui-taste` skill. Read it before any UI work. `site/src/styles/tokens.css` holds the tokens below; a change to a token changes this file in the same pull request.

New work on the site, the console, charts and images uses the UI skills in this repository, which came after the ones above: [AGENTS.md](AGENTS.md#agent-skills) says which and when.

## Why this direction

Six earlier designs from December 2026 were dropped. The last, a dark slate page with one orange accent and a current drawn in offsets, kept its structure and words but read as monotonous: one dark ground from top to bottom, one accent, no picture, every section laid out the same way. The maintainer asked for something modern and lively, on the newest ui-skills.

`find-ui-references` searched its library for a message broker that keeps one log and serves it as a stream and a queue. It matched the station clock, batik and Bauhaus worlds, and for "river" the Minard flow map and the nautical chart. The nautical chart won because in that world our concepts already exist: soundings are numbers written on water (our offsets), a buoy marks a fixed point in a moving channel (the committed offset, and on the roadmap the milestone in progress), and depth contours step from shallows to channel. Batik indigo and cream was the other palette considered and dropped: it is beautiful but says nothing about logs.

unslop's direction, kept from the last design and sharpened:

- **Product.** An open source message broker in Rust that keeps one replicated log and serves it both as a stream and as a queue, for engineers who run event pipelines and job queues.
- **Character.** Exact, unhurried, stubborn about durability.
- **World.** A chart of a swift river, which is what "deras" means in Indonesian.
- **Moments.** The river and the buoy in the hero; the live partition in its night window; the simulator's terminal on buff land, where green means every invariant held.
- **Signature.** Offset pins: a small mono number on a white tag with a stem, pointing at the water like a sounding.

## References

| Reference | What we took | Where it is used | How we know |
| --- | --- | --- | --- |
| Nautical chart, from the `find-ui-references` library (world `nautical-chart`, sources on Wikipedia) | Buff land, shallow water in light blue, deep water in white or deeper blue, magenta and ink for marks; soundings as tiny numbers on the water; depth contours | The palette, the hero's river with its three depth steps and contour lines, the offsets as soundings, the buoy | `library.mjs search "river"` and `show nautical-chart` at ui-skills commit b23a098 on 24 Dec 2026 |
| GitLab, from the library's products | One brand orange used in three heats (fill, deep text, light text on dark), never as a gradient | `accent`, `accent-deep`, `accent-text` | `library.mjs search` with `--in products` on 24 Dec 2026 |
| MongoDB, from the library's products | A bright colour only on dark ground, a darker variant on light; blue-black text instead of black | Orange text is `accent-deep` on light sections and `accent-text` on night ones; `ink` is navy | Same search |
| [Zajno, "Landing Page Design for an Open-Source AI Tool"](https://dribbble.com/shots/27331769-Landing-Page-Design-for-an-Open-Source-AI-Tool) (Superlinked) on Dribbble | A visual drawn from what the product works on; computer-style animation over a still ground | The river of offsets over the still chart | Opened at 1440 x 813 on 24 Dec 2026 |
| [Silas UI, "Tidewater – Developer Tool Website UI in Motion"](https://dribbble.com/shots/27993348-Tidewater-Developer-Tool-Website-UI-in-Motion) on Dribbble | A dark console as the hero piece; long lists separated by hairlines with quiet metadata in a column | The night window rising out of the hero; the modes table; the promise list | Watched at 1440 x 813 on 24 Dec 2026 |
| [TigerBeetle](https://tigerbeetle.com/) | Each claim followed by how it is kept; the install command and the licence next to the release | The promise section and the hero's status line | Opened at 1440 x 813 on 24 Dec 2026 |
| [unslop references](https://github.com/heydamir/unslop/tree/main/skills/unslop/references/refs) | A hero made of the product's own material with small notes pinned to it, text on calm space, the product rising from the bottom edge | The hero's composition and the pins | Read at commit 7b01aa9 on 24 Dec 2026 |
| [ui-ux-pro-max](https://github.com/nextlevelbuilder/ui-ux-pro-max-skill) | Page order (Hero + Install + Contribute), the documentation pattern, JetBrains Mono with IBM Plex Sans, its checklist (pointer cursor, 150 to 300ms hovers, visible focus, reduced motion, 375 to 1440 widths) | The page order, the docs' front page, type, checks | Run at commit 813772f on 24 Dec 2026 |
| [Aperiodic, market message broker benchmarks](https://github.com/aperiodic-io/market-message-broker-benchmarks), "End-to-end latency over the run" | One strip for each system on a shared time axis, the warm-up shaded, the same scale for all | The seconds of a run in the comparison | Opened at 1440 x 900 on 31 Dec 2026 |
| Surf forecast, from the `find-ui-references` library (world `surf-forecast`) | Time runs sideways, with the conditions stacked above one another | The columns of measures over one time axis | `library.mjs` on 31 Dec 2026 |

Looked at and not taken: the chart's magenta, which fights the logo's orange, so orange does the marking; Bauhaus primaries, which read as a toy next to infrastructure.

## Principles

1. **Show it working before explaining it.** The first screen has the commands that work today and, rising from its bottom edge, the live partition.
2. **The picture is made of the product.** The river is offsets on water; the buoy is the committed offset; the window is the log model in `site/src/scripts/logsim/sim.ts`. No orb, glow, gradient or stock picture.
3. **Each section has its own ground.** Hero on land, the window at night over white, the reading modes on white with three coloured panels, the promise at night, testing on land, the roadmap on white, contributing on shallows, the footer at night. Two neighbours never share a ground.
4. **Three colours with jobs, plus ink.** Blue is water and what has been read; buff is land and ground to stand on; orange marks the one primary action, the buoy, dead letters and the current milestone. Green means an invariant held, and nothing else.
5. **Say what is real.** No release yet, and numbers only from the published benchmark. Planned features carry the milestone that builds them.
6. **Sentence case, no full stop on short strings.** Headlines, labels, buttons and captions end without a period; paragraphs keep theirs.

## Color

By day:

| Token | Value | Use |
| --- | --- | --- |
| `paper` | #ffffff | White sections, buttons, pins |
| `land` | #f2e6c6 | The hero, the testing section, the queue panel |
| `land-2` | #e6d4a4 | Darker land |
| `sand` | #faf5e6 | The ground of a diagram in the docs |
| `shallow` | #d6eaf5 | The river's first step, the stream panel, the contributing section |
| `shallow-2` | #b7d9ec | The river's second step, roadmap segments still to come |
| `shallow-3` | #93c3e0 | The river's channel, records already read |
| `ink` | #0d2236 | Headings and primary text |
| `ink-2` | #34506b | Body text |
| `ink-3` | #50677d | Captions and meta (4.75:1 on shallow) |
| `rule` | ink at 12% | Hairlines between rows |
| `rule-strong` | ink at 22% | Borders of controls |

At night:

| Token | Value | Use |
| --- | --- | --- |
| `deep` | #071628 | The window's title bar, the terminal, the footer |
| `page` | #0b2036 | The promise section, the copy panel, command boxes |
| `card` | #102a45 | The promise quote, the docs' dark surface |
| `raised` | #17375a | Buttons and tags on night |
| `text` | #f1f5f9 | Headings and primary text |
| `text-2` | #bccada | Body text |
| `text-3` | #93a6bb | Captions (6.6:1 on page) |
| `line`, `line-strong` | text at 10%, 18% | Hairlines and borders |

Shared:

| Token | Value | Use |
| --- | --- | --- |
| `accent` | #f26b21 | The primary button, the buoy, dead letters, the current milestone; navy text on it |
| `accent-deep` | #b23d0a | Orange text and links on light ground (5.9:1 on white, 4.7:1 on land) |
| `accent-text` | #ffb066 | Orange text and links on night |
| `held`, `held-deep` | #4ade80, #157a3f | "all invariants held" on night and on light |

Hover shades: `accent` #ff7c33 for the primary button, `raised` #21476f for night buttons.

The diagram in the window: ready records #1d2740 with a #3a4763 outline; in flight #33507a with #6f8fbf; waiting for another try, the ready fill with the in-flight outline; acknowledged #141c2e with #2a3550 (also the outline of an empty slot); falling records #a7b8d0; the workers' lines #5d7091.

Docs only, for Starlight's grey and accent steps. By day: #1c3550, #8094a8, #c9d8e4, #ecf5fa, and accent shades #fde3d1 and #6b2405. At night: #e2e8f0, #6a8099, #24456a, and accent shades #3b1d0c and #ffd0b3. What is done in a diagram at night: #2c5f8d.

The river's glyphs, from faint to bright: #7fb2d6, #5f97c2, #3f78a6, #2a5d88, #1a4469, #0d2236. Its contour lines are #4f86b3 at 55%.

How much on the first screen at 1440 x 900: land about 55%, water about 30%, ink text about 8%, orange under 4% (the button, the buoy, the pins' numbers).

## Picture

- **The river.** An SVG in a 1000 x 1000 box draws the water in three depth steps with a contour line on each bank, from the same river function (`riverPath` and `bankPath` in `site/src/scripts/current.ts`) that a canvas uses to draw the moving soundings on top. Brightness is smooth noise stretched along the flow and moving downstream; it picks a glyph (`·` and `:` for water, the digits 1, 7, 4, 0 and 8 for the fastest streaks) and a tint. Glyphs are baked once into an atlas and drawn ten times a second, only while the hero is on screen. Three pins sit on the banks, placed on the server from the same function, so they stay on the water without JavaScript.
- **The buoy.** A pillar buoy rendered in 3D with `make-ui-images` from `site/art/buoy.mjs` (orange float, white bands, the number 7 for the seed): `--turn 30 --tilt 14 --width 1100 --no-shadow`, saved as `site/public/img/buoy.webp`. It is moored on the river where the committed pin points, and reused small on the roadmap at the milestone in progress.
- **The ways to read.** Each panel has a small SVG drawn from the same cells as the window: read records in blue with the reader's triangle, records held by two workers in orange, two readers on one copy.
- **The window.** The live diagram, an SVG built from `site/src/scripts/logsim/flat.ts`, first drawn on the server after 260 steps of seed 7 and played on in the browser from the same seed. Visitors can stop a worker or pause.

## Diagrams

A page gets a diagram where a picture explains what a paragraph cannot: what moves when, who has what, what happens after a failure. Facts to look up stay in tables, and terminal output and directory trees stay text.

- **Where they are.** One SVG for each in `site/src/diagrams/`, written into a page as an image in a paragraph of its own: `![what it says, in words](@/diagrams/queue-message.svg)`. The build puts the SVG into the page, so it takes the page's fonts and theme. It has classes from `site/src/styles/diagrams.css` and no colors, styles or ids of its own, which `npm test` checks.
- **Size.** 400 wide, text at 14 and 13, shown at most 480px wide in a panel of sand, so the same drawing reads on a phone and on a desk. A phone's panel runs from edge to edge. Only the architecture is wider, and has a second drawing for phones, `architecture-narrow.svg`.
- **Colors.** The chart's: white boxes, shallow water for a place that holds things, `shallow-3` for what is read, done or on the disk, navy for a fixed part or the end of the way, a dashed outline for what is gone. Orange marks the one thing the picture is about, and a lost answer or a refusal.
- **Words.** Names as the program prints them in JetBrains Mono, everything else in IBM Plex Sans, short enough to read at a glance. Every label is checked against the code, and a picture of something planned stands beside a sentence that says so.
- **The README's.** `node scripts/readme-diagram.mjs` in `site/` writes `assets/architecture-light.svg` and `-dark.svg` from the one on the site. GitHub can choose the wrong one of two pictures, since it may go by the device and not by the theme of the page. So every picture in the README brings its own ground and reads on a light page and on a dark one, and the logo is one picture, `assets/logo.svg`, on a plate in the night colour.

## Type

| Role | Family | Size | Weight | Line height | Tracking |
| --- | --- | --- | --- | --- | --- |
| Display | JetBrains Mono | 40 to 64px | 500 | 1.04 | −0.03em |
| Section heading | JetBrains Mono | 28 to 40px; 20 to 24px in the docs | 500 | 1.12 | −0.02em |
| Item heading | IBM Plex Sans | 17px | 500 | 1.35 | 0 |
| Body | IBM Plex Sans | 16px, 17px for ledes, 19px for the hero's | 400 | 1.6 to 1.7 | 0 |
| Caption and meta | IBM Plex Sans | 13 to 14px | 400 | 1.4 | 0 |
| Code and offsets | JetBrains Mono | 13 to 14px | 400; 500 for offsets | 1.7 | 0 |

Numbers use tabular figures everywhere. IBM Plex Sans is bundled at 400, 500 and 600, JetBrains Mono as a variable font, both from Fontsource with no other host.

## Shape and layout

- Radius by size: 6px for the copy button, keycaps and pins; 8px for buttons; 12px for command boxes and list rows; 16px for the window, the terminal and the promise quote; 24px for the three reading panels. A control inside a box keeps the box's radius minus its padding.
- Page width 1200px with 40px sides on desktop, 20px on phones. A coloured section runs edge to edge (a `band` with its colour spread past the content box) and has 128px above and below its content, 96px on phones.
- Layouts vary on purpose: the hero splits text and river; the window is full width; the reading modes are three panels then a table; the promise is a quote beside a list; testing tilts the terminal one degree beside its checks; the roadmap is a channel of segments; contributing is a command beside white rows.
- What changes on a phone: the header's links move under the logo; the river moves under the hero's words at 320px tall without pins; the window runs nearly edge to edge with short worker names (`w2 040`); every two-column section becomes one column.

## Motion

Two easings: `cubic-bezier(0.22, 1, 0.36, 1)` for everything, and an overshoot `cubic-bezier(0.34, 1.56, 0.64, 1)` for the buoy only.

| Duration | Use |
| --- | --- |
| 140ms | Hover and press on buttons and links (press scales to 0.98) |
| 200ms | A record or worker changing colour; a panel lifting 4px on hover |
| 380ms | The row sliding one record left as a record lands in the head |
| 1.4s, once | The river's contour lines drawing themselves in on load |
| 600ms after load | The buoy dropping onto the water with a small overshoot |
| 100ms steps | The soundings moving downstream, ten steps a second |
| Tied to scroll | Panels, roadmap segments and contributing rows rise 24px as they enter; the roadmap's buoy bobs in. Only where the browser supports `animation-timeline: view()`; the resting state is the finished one |

"Pause the current" under the hero stops the soundings. With reduced motion the soundings are still and the button is hidden, the contours and buoy appear without moving, nothing rises on scroll, falling records are hidden and the row does not slide, but the diagram still updates once per step.

## Words

Plain, short, second person, using the glossary's terms. Headlines are sentence-case statements without a full stop ("Where it stands"). Buttons name the result ("Run it from source", "Read the docs"). Planned work says which milestone builds it. Never: "blazing", "next-generation", "seamless", invented numbers, customer logos.

## Docs

Starlight in the same tokens, by day by default and at night when the visitor's system or the theme menu asks for it. Headings in JetBrains Mono, reading text in IBM Plex Sans. By day the header sits on land and the current sidebar item on shallow with an orange edge; at night both use the night tokens. The header carries the sections as links (Start here, Concepts, Reference, Contributing) beside the search; the current section is underlined in orange.

The sections, in order: Start here, Concepts, Guides, Reference (generated from the code) and Contributing. The front page follows ui-ux-pro-max's documentation pattern: a search box first ("/" opens it), the goals to start from, every section as a card with its page count, the questions people ask first, and where to report a problem. By day the section cards take shallow, land and night in turn.

**The comparison charts.** `cargo xtask compare publish` writes them as SVG. Bars start at zero, one to a system, best first, with a line from the lowest run to the highest; a system that fell behind has words in place of a bar. Seconds are strips: a row for each system, a column for each measure, one time axis for all and one scale for each column, with what is measured shaded and the middle round drawn strongly. Deras is blue, the system beside it orange, and everything else a quiet grey, so colour never has to tell eight systems apart. The table under each chart has its numbers. The README shows the same charts as files, one by day and one at night.

**The benchmark figure.** One line for each load, acknowledgement latency on a log scale over percentiles that get rarer to the right, as HdrHistogram's own plots draw it. Each line carries its name at its end, so no legend and no colour is needed to read it: W1 #1f5fa8, W2 #d9560f, W3 #1a9a86 by day, #4a86d8, #e0692c, #1fa58f at night, told apart under every colour-vision deficiency; the higher rates of a workload are dashed, then dotted. Text stays in the ink ramp. On a phone the figure scrolls sideways like the tables, which hold the same numbers.

## Console (from M3)

The console uses these tokens at a higher density, at night by default: IBM Plex Sans for the interface, JetBrains Mono for offsets and counts with tabular figures. Blue marks read or in flight, orange marks what needs attention, green marks healthy. Each screen starts from its task (find the lagging consumer, redrive the dead letters), and every data view has empty, loading and error states that name the cause and the next step.

## Verification

- Each UI pull request has screenshots at 1440 x 900 and about 400px wide from the Cloudflare preview of its branch, the `check-ui` source scan and page check, a Playwright run of the page's main job (stop a worker, pause, copy a command, pause the current, open search), unslop's checklist, and a keyboard pass: Tab in visual order, visible focus.
- No generated target image exists for this design, so nothing claims a 1:1 match with a reference. The references above set structure, type, colour and timing.
