# Deras design

A visitor should first see a current: a river drawn from the log's own offsets, running from the top right corner down into a window where one partition is working live. Beside it, a headline that says what Deras is in one sentence and the commands that run it today. Everything else is plain type on dark slate and stays quieter than those two things.

This is the design system for the website and, from M3, the web console. It was made with the [ui-ux-pro-max](https://github.com/nextlevelbuilder/ui-ux-pro-max-skill) skill (its design system, style, typography and landing data, and its pre-delivery checklist), [unslop](https://github.com/heydamir/unslop) by Damir Sokolovsky (its direction, nine passes and checklist), the [ui-skills](https://github.com/aprian1337/ui-skills) `check-ui` scans, and the repository's `ui-taste` skill. Read it before any UI work. `site/src/styles/tokens.css` holds the tokens below; a change to a token changes this file in the same pull request.

## Why this direction

Five earlier designs from December 2026 were dropped: night rain (charcoal, Unbounded, glass panels), a river staff gauge (yellow and black, Barlow), a dark Linear-style page with a gradient serif headline, and two rounds on aluminium grey with rendered rain gauges (Fira Sans, Source Serif 4). The maintainer asked for a total rebuild of the site and the docs, following ui-ux-pro-max in full and unslop, and based on real shots from Dribbble and similar.

unslop's audit of the last grey design found the usual signs of a page nobody decided: headlines ending in a full stop, a hero picture that stands for the product instead of showing it (rain gauges for a log), the working model far down the page, four lines of lede, three actions in the first screen. Its direction for Deras:

- **Product.** An open source message broker in Rust that keeps one replicated log and serves it both as a stream and as a queue, for engineers who run event pipelines and job queues.
- **Character.** Exact, unhurried, stubborn about durability.
- **World.** A swift current, which is what "deras" means in Indonesian, measured the way an engineer measures a log: by offset.
- **Moments.** The current in the hero, drawn in offsets and dots; the live partition in its window; the simulator's terminal, where green means every invariant held.
- **Signature.** Offset pins: a small mono number on a raised tag with a hairline stem, pointing at a place in a log. Used in the hero, and in the diagram's offsets.

ui-ux-pro-max's design system for "open source infrastructure developer tool message broker" (variance 7, motion 4, density 4) gave the style, Dark Mode (OLED), its slate background and card colours, and its typography, JetBrains Mono headings with IBM Plex Sans; its product profile "Open Source Project Landing" gave the page's order (Hero + Install + Contribute) and its anti-patterns (no install command, weak contributor proof, marketing fluff); its documentation pattern (search first, then categories, then a FAQ, then where to ask) gave the docs' front page. Its accent for that profile is "run green" (#22C55E); unslop says to keep a real brand colour, so the logo's orange stays the one accent and green only means "held".

## References

| Reference | What we took | Where it is used | How we know |
| --- | --- | --- | --- |
| [Zajno, "Landing Page Design for an Open-Source AI Tool"](https://dribbble.com/shots/27331769-Landing-Page-Design-for-an-Open-Source-AI-Tool) (Superlinked) on Dribbble | Restrained greyscale with one warm orange accent; a visual drawn from what the product works on (their vector machine, our current of offsets); "computer-style animations layered over a static grid" for live, processing data | The palette's restraint, the current in the hero | Opened at 1440 x 813 on 24 Dec 2026; the designer's own notes read on the shot page |
| [Silas UI, "Tidewater – Developer Tool Website UI in Motion"](https://dribbble.com/shots/27993348-Tidewater-Developer-Tool-Website-UI-in-Motion) on Dribbble | A dark console as the hero piece; long lists separated by hairlines with small quiet metadata in a column (date, kind, author) | The log window rising over the hero; the read modes table; the promise list; the contributing list | Watched at 1440 x 813 on 24 Dec 2026 |
| [TigerBeetle](https://tigerbeetle.com/) | An open source database page that argues with its design: each claim followed by how it is kept, with links to the paper or source; the install command and "Apache 2.0, Open Source" next to the release | The promise section (PLAN.md 5.18 item by item, with the milestone that ships it) and the hero's status line | Opened at 1440 x 813 on 24 Dec 2026 |
| [unslop references](https://github.com/heydamir/unslop/tree/main/skills/unslop/references/refs) by Damir Sokolovsky | Its finished hero: the visual made of the product's own material with small notes pinned to it, text on calm space, and the product rising from the bottom edge. Its qualities, not its subject, palette or layout | The hero's composition and the pins | Read from the repository at commit 7b01aa9 on 24 Dec 2026 |
| [ui-ux-pro-max](https://github.com/nextlevelbuilder/ui-ux-pro-max-skill) | The style, colours, typography, page order and documentation pattern above; its checklist (no emoji icons, pointer cursor, 150 to 300ms hovers, visible focus, reduced motion, 375 to 1440 widths) | The whole site | `search.py --design-system`, `--domain product`, `style`, `typography` and `landing`, run on 24 Dec 2026 at commit 813772f |

Looked at and not taken: TigerBeetle's mascot and its yellow, which are its own brand; the Dribbble "developer tool landing page" results built on purple glass shapes and glowing laptops.

No image is generated or photographed: the current is computed in the browser from noise, so the page loads no picture at all.

## Principles

1. **Show it working before explaining it.** The first screen has the commands that work today and, rising from its bottom edge, the live partition.
2. **The visual is made of the product.** The current is offsets and dots, the window is the log model in `site/src/scripts/logsim/sim.ts`. No orb, glow, gradient or stock picture stands in for the product.
3. **Slate, light text and one orange.** Orange, from the logo, marks the one primary action, the current milestone and dead letters. Blue-grey marks a record in flight. Green means an invariant held, and nothing else.
4. **Space separates, hairlines only between rows.** Sections are 128px apart; a list gets one hairline between rows; only the window, the terminal and the command boxes are fully framed.
5. **Say what is real.** No release yet, no benchmark yet. Planned features carry the milestone that builds them in the same sentence or column.
6. **Sentence case, no full stop on short strings.** Headlines, labels, buttons and captions end without a period; paragraphs keep theirs.

## Color

| Token | Value | Use |
| --- | --- | --- |
| `deep` | #0a1120 | The window's title bar, the terminal |
| `page` | #0f172a | Page (ui-ux-pro-max's Dark Mode background) |
| `card` | #151e31 | The window, command boxes, the docs' section cards |
| `raised` | #1d2740 | Buttons, the current sidebar item, a ready record |
| `raised` hover | #26324d | Buttons on hover |
| `text` | #f1f5f9 | Headings and primary text (16.5:1 on page) |
| `text-2` | #b6c0cf | Body text (9.8:1) |
| `text-3` | #8a96a9 | Captions and meta (6:1 on page, 5:1 on raised) |
| `line` | text at 9% | Hairlines between rows |
| `line-strong` | text at 16% | Borders of controls, the window and the pins |
| `accent` | #f26b21 | The primary button, dead letters, the current milestone. Page-coloured text on it (5.9:1) |
| `accent` hover | #ff7c33 | The primary button on hover |
| `accent-text` | #ff9a5c | Links and the pins' offsets (8:1) |
| `held` | #4ade80 | "all invariants held", a worker back |

The diagram: ready records #1d2740 with a #3a4763 outline; in flight #33507a with #6f8fbf; acknowledged #141c2e with #2a3550 (also the outline of an empty slot); falling records #a7b8d0; the workers' lines #5d7091.

The current, from faint to bright: #34445f, #46597a, #5f7697, #8299b8, #adc0d8, #e2eaf4.

Docs only, for Starlight's greys: #e2e8f0, #5f6b80, #2a3550; and its accent shades #3b1d0c and #ffd0b3.

How much: on the first screen at 1440 x 900, slate covers about 85%, the current about a third of the width in blue-greys, text about 6%, orange under 2% (the button and the pins' numbers).

## Picture

The hero's current is a canvas drawn by `site/src/scripts/current.ts`. A river's centre and width are a function of height; its brightness is smooth noise stretched along the flow and moving downstream; brightness picks a glyph (`·` and `:` for water, the digits 1, 7, 4, 0 and 8 for the fastest streaks) and a tint from the ramp above. Glyphs are baked once into an atlas and copied, at ten steps a second, only while the hero is on screen. With reduced motion it draws one still frame. Three pins sit on its banks, placed on the server from the same river function, so they stay on the water without JavaScript.

The window is the live diagram, an SVG built from `site/src/scripts/logsim/flat.ts`. The server draws the first frame from the model after 260 steps of seed 7, and `stage.ts` plays on from the same seed, so the diagram is complete without JavaScript and identical with it. Records fall into the head; the row slides one record left as each lands; a triangle marks the stream reader; three workers below hold one record each; dead letters collect in the corner. Visitors can stop a worker or pause.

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

- Radius by size: 6px for the copy button, keycaps and pins; 8px for buttons; 12px for command boxes, the terminal and the docs' cards; 16px for the window. A control inside a box keeps the box's radius minus its padding.
- Page width 1200px with 40px sides on desktop, 20px on phones. Sections are 128px apart (96px on phones). The hero has 128px from the header to the headline; the window rises 136px into it.
- What changes on a phone: the header's links move under the logo; the current moves under the hero's words at 320px tall without pins; the window runs nearly edge to edge with the diagram's words drawn twice as large and short worker names (`w2 040`); the diagram's counts and events move under it; the modes table becomes rows with the release beside the name; every two-column section becomes one column.

## Motion

One easing for everything, `cubic-bezier(0.22, 1, 0.36, 1)`.

| Duration | Use |
| --- | --- |
| 140ms | Hover and press on buttons and links (press scales to 0.98) |
| 200ms | A record or worker changing colour in the diagram |
| 380ms | The row sliding one record left as a record lands in the head |
| 100ms steps | The current moving downstream, ten steps a second |

Nothing moves on scroll and nothing enters on load. With reduced motion the current is still, falling records are hidden and the row does not slide, but the diagram still updates once per step.

## Words

Plain, short, second person, using the glossary's terms. Headlines are sentence-case statements without a full stop ("Where it stands"). Buttons name the result ("Run it from source", "Read the docs"). Planned work says which milestone builds it. Never: "blazing", "next-generation", "seamless", invented numbers, customer logos.

## Docs

Starlight in the same tokens and one theme, dark slate. Headings in JetBrains Mono, reading text in IBM Plex Sans. The header carries the sections as links (Start here, Concepts, Reference, Contributing) beside the search; the current section is underlined in orange. In the sidebar each section opens with its overview and the current page has an orange edge.

The sections, in order: Start here (run from source today, self-hosting), Concepts (the design, guarantee by guarantee), Guides, Reference (generated from the code) and Contributing. The front page follows ui-ux-pro-max's documentation pattern: a search box first ("/" opens it), the goals to start from, every section as a card with its page count, the questions people ask first, and where to report a problem. Each section's own page ends with its pages and their descriptions.

## Console (from M3)

The console uses these tokens at a higher density: IBM Plex Sans for the interface, JetBrains Mono for offsets and counts with tabular figures. Blue-grey marks in flight, orange marks what needs attention, green marks healthy. Each screen starts from its task (find the lagging consumer, redrive the dead letters), and every data view has empty, loading and error states that name the cause and the next step.

## Verification

- Each UI pull request has screenshots at 1440 x 900 and about 400px wide from the Cloudflare preview of its branch, the `check-ui` source scan and page check, unslop's checklist, and a keyboard pass: Tab in visual order, visible focus, the diagram's keys work from the keyboard.
- No generated target image exists for this design, so nothing claims a 1:1 match with a reference. The references above set structure, type, colour and timing.
