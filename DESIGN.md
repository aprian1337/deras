# Deras design

The design system for the documentation site and, from M3, the web console. Read this before any UI work; it is the direction, not a suggestion. When a choice here conflicts with a request, raise it instead of picking one silently.

`site/static/css/site.css` holds the tokens below as CSS custom properties. A change to a token changes this file in the same pull request.

Dial: ENERGY 2 / RHYTHM 2 / MOTION 1

## Thesis

Deras is Indonesian for a downpour. The design is rain at night under a streetlight: a warm charcoal ground, vertical streaks of amber light falling through it, and the logo's orange as the one accent where the light lands. The palette comes from the logo, so the mark and the interface read as one brand.

It avoids the default developer-tool page: a centered headline over a gradient glow, a fake terminal, a row of identical feature cards, and invented numbers. Deras has no release yet, so the pages explain the design and show the real state of the project instead of selling a finished product.

## Design read

A documentation and project site for engineers who evaluate and run a message broker, in a night-rain visual language.

| Dial | Value | Meaning here |
|---|---|---|
| ENERGY | 2 | The landing page says hello once, in the hero. Docs pages stay calm for long reading |
| RHYTHM | 2 | Landing sections change composition: diagram beside text, a weighted grid, a timeline. Docs pages share one layout on purpose, because readers move between them |
| MOTION | 1 | Hover and focus states only. The rain is still and nothing loops |

## Authority

- **Mode: create.** The project had no visual system before this file.
- **Preserved:** the logo in `assets/` (wordmark and mark), unchanged. Its colors set the palette: orange `#E8590C` is the accent, cream `#F5EFE9` is the dark theme's text, stone `#1C1917` is the light theme's text.
- **References:** five images the maintainer chose (dark grounds, a light-streak curtain behind the hero, a wide geometric display face, dark cards with thin borders, a bright primary button beside an outlined one). They set the model: dark, quiet, one bright action. Their navy, purple, and pink are not used, because the logo already owns a color.
- **Departures from the references, on purpose:**
  - No pill badge above the headline. The project status is a sentence under the actions, because it is a fact the visitor needs, not a label.
  - Cards only where content has different weights. Equal cards in a mosaic say nothing about which promise matters most.
  - No orbiting icons or world map. Deras has no customers or regions to show; the hero diagram shows the product's actual idea instead.

## Visual world

### Color

Both themes ship. The site follows the reader's system setting and a header toggle overrides it. Dark is the reference look; light exists because people read docs in daylight. The landing hero keeps its night scene in both themes, since the streaks only read on a dark ground.

One grey family, tinted warm toward the logo's stone. The accent is spent in four places only: the primary action, links, the current page in navigation, and focus rings.

| Token | Role | Dark | Light |
|---|---|---|---|
| `--ground` | Page background | `#0E0C0B` | `#FAF7F4` |
| `--surface` | Cards, sidebar | `#171412` | `#FFFFFF` |
| `--raised` | Code, hover, table header | `#211D1A` | `#F1ECE7` |
| `--divider` | Decorative lines | `#2E2925` | `#E2DBD4` |
| `--control` | Borders of inputs and outlined buttons | `#6F655D` | `#8F857C` |
| `--text` | Body and headings | `#F5EFE9` | `#1C1917` |
| `--text-2` | Secondary text | `#CBC2B9` | `#4F4842` |
| `--text-3` | Captions, metadata | `#A69B91` | `#635A53` |
| `--accent` | Primary button fill | `#E8590C` | `#E8590C` |
| `--on-accent` | Text on the accent | `#1C1917` | `#1C1917` |
| `--link` | Links, current nav item, focus ring | `#FF8A4C` | `#B4430B` |

The primary button is the logo's exact orange in both themes. Links use a lighter orange on dark and a deeper one on light, because the logo orange itself is too close to mid-grey to pass as text on either ground.

Semantic colors for notes and warnings come later with the first page that needs them, and each will carry a text label, never color alone.

### Contrast

Target: WCAG 2.2 Level AA everywhere, in both themes. Ratios are computed with the WCAG 2.x formula on the worst background each color sits on. A new pair gets a row here before it ships.

| Pair | Dark | Light | Needed |
|---|---|---|---|
| Text on ground | 17.10 | 16.39 | 4.5 |
| Text on raised | 14.66 | | 4.5 |
| Secondary text on ground | 11.11 | 8.42 | 4.5 |
| Secondary text on raised | 9.52 | | 4.5 |
| Muted text on raised | 6.15 | 5.74 | 4.5 |
| Link on ground | 8.36 | 5.25 | 4.5 |
| Link on raised | 7.16 | 4.77 | 4.5 |
| Text on accent (button label) | 4.88 | 4.88 | 4.5 |
| Accent on ground (button edge) | 6.41 | | 3.0 |
| Control border on ground | 3.43 | 3.38 | 3.0 |
| Control border on surface | 3.23 | 3.61 | 3.0 |

Text never sits on the streaks. The streak layer fades out before it reaches the headline and copy.

### Type

| Use | Face | Why |
|---|---|---|
| Display: landing headings, docs page titles | Unbounded, variable, OFL-1.1, self-hosted | The logo is drawn from circles and round-capped strokes; Unbounded's wide, round geometry carries that to headline size |
| Body and interface | System sans (`system-ui` stack) | Long reading in a face the reader's system renders well, and no extra download |
| Code | System monospace (`ui-monospace` stack) | Monospace only for code, commands, and values, never as decoration |

- Unbounded at weights 500 to 700, never below 1.25rem. It is too wide for body text.
- Body text 1.0625rem, line height 1.65, measure about 70 characters.
- Headings step down by size and weight, not color. Emphasis uses the same family's weight or italic.
- No uppercase labels with wide tracking.

### Shape and depth

- Radius: actions are pills, cards 16px, code blocks and inputs 8px. Nothing else is rounded.
- Borders separate surfaces. A shadow appears only on the open mobile menu, the one element that floats over content.
- Glass (backdrop blur) on one element: the landing header while it sits over the hero.
- No glow. The streaks are the light.

### Motif

Vertical streaks of amber light, thin and uneven, brighter at the top and fading downward. They appear in two places only:

1. The landing hero, as a curtain behind the diagram.
2. A 3px band at the top of every docs page.

### Icons and imagery

- No icon set in the skeleton. Text labels carry every control. When icons arrive, they come from one set chosen for this design, with consistent stroke, and each icon has a reason it is there.
- No emoji in interface text.
- No stock illustrations or people. Imagery is diagrams of how Deras works.

### Diagrams

Hand-made SVG with `<title>` and `<desc>`. They draw with `currentColor` and the tokens, so one file serves both themes. Color marks a role (the log, a reader, an acknowledgement), and every role also has a text label.

## Story

What a visitor understands, believes, and does, using only true claims:

1. **Understands:** Deras is a message broker in Rust where streams and queues read the same log.
2. **Believes:** the design is serious about not losing data, because the pages explain how, and say plainly what is not built yet.
3. **Does:** reads how it works, or follows the roadmap. There is nothing to install until 0.0.2, so no page shows an install command before then.

Numbers appear only with a source: benchmark figures come from a published report, and nothing else is counted.

## First viewport (landing)

- **Header:** the logo on the left; Docs, Roadmap, the theme toggle, and search on the right. Glass over the hero.
- **Left column, on the ground:** the headline in Unbounded, one paragraph saying what Deras is, then two actions: "Read how it works" (pill, accent fill) and "See the roadmap" (pill, outlined). Under them, one line of status: no release yet, and what the first release will contain.
- **Right column, over the rain:** the log diagram. One row of numbered log entries, and three readers below it: a stream reader at an offset, a share group taking single messages and acknowledging them, and a live tail at the head.
- **Below 960px:** the diagram moves under the text and the curtain shortens to fit it.

## Layout

### Landing

Sections size to their content; none is a full viewport tall. Order:

1. Hero (above).
2. **Why Deras:** a weighted grid. "No acknowledged message is lost" takes the large cell; the other four promises share the rest.
3. **Inside a node:** a shard diagram beside a short explanation of thread per core.
4. **Where it stands:** the milestones as a vertical timeline, with the finished ones marked done in text.
5. **Close:** one sentence and the link to the docs, then the footer with the project links that exist.

### Docs

- Sidebar with Get started, How it works, Guides, Reference, and Internals; reading column; on-page table of contents.
- Every page ends with previous and next links within its section.

### Breakpoints

Set where the content breaks, not by device:

| Width | Docs | Landing |
|---|---|---|
| Under 600px | One column; sidebar folds into a "Menu" disclosure; tables scroll inside their own box | One column; actions stack full width |
| 600 to 959px | Same as above with wider margins | Why grid in two columns |
| 960 to 1199px | Sidebar and reading column | Hero in two columns |
| 1200px and up | Adds the on-page table of contents | Full layout |

### Spacing

Scale: 4, 8, 12, 16, 24, 32, 48, 72, 112px. Section padding is 112px on desktop and 48px on phones. Tap targets are at least 44px tall with at least 8px between neighbors. No horizontal scrolling at 320px.

## Components

| Component | Rule |
|---|---|
| Primary button | Pill, `--accent` fill, `--on-accent` label, one per screen |
| Secondary button | Pill, transparent, `--control` border, `--text` label |
| Link | `--link`, underlined in body text, underline offset 0.2em |
| Focus | 2px `--link` outline with 2px offset, on every interactive element |
| Code block | `--raised`, 8px radius, scrolls inside itself, never the page |
| Table | Header row on `--raised`, rows separated by `--divider`, wrapped in a scroll box on narrow screens |
| Theme toggle | A button labeled with the theme it switches to |
| Search | Opens from the header, `/` focuses it, results grouped by section |
| Mobile menu | A native disclosure (`<details>`), works without JavaScript, labeled "Menu" |

### States

- **Search:** while the index loads it says "Loading search". With no match it says so and suggests the docs index. If the index fails to load it says search is unavailable and links to the docs index.
- **Missing page (404):** says the page does not exist, links to the docs index and the home page.
- **No JavaScript:** every page reads and navigates; only search and the theme toggle need scripts.

## Motion

Hover and focus only, under 150ms, ease-out. Buttons change fill or border on hover. Nothing fades in on scroll, floats, or pulses. With `prefers-reduced-motion`, transitions are removed.

## Voice

- Short sentences, active voice, second person. The product's own terms from the glossary.
- Actions name what happens: "Read how it works", not "Learn more". One label per intent across the site.
- No em dashes, no buzzwords, no claims without a source. "Not built yet" is said plainly.

## Console (from M3)

The console is a working surface, so it uses the same tokens, type, and shape at a higher density:

- System sans for everything except page titles; tabular numerals for counts and offsets.
- The streak motif appears only as the top band, as in the docs.
- Layout starts from the task on each screen (find the lagging consumer, redrive the dead letters), not from a sidebar plus stat cards.
- Every data view has empty, loading, and error states that name the cause and the next action.

## Target and verification

- **Target:** the reference images set the mood only. No generated UI image was made, because no image tool is set up, so there is no 1:1 target and no claim of one.
- **Each UI pull request** includes screenshots at 1440px and 390px wide in both themes, the antislop delivery gate with the reason for each visual choice, and a keyboard pass: Tab in visual order, visible focus, Escape closes what opens.
- **Contrast** for any new pair is computed and added to the table above.
- **From M3**, automated accessibility checks run in the console's browser tests (PLAN 16.10).

## Decisions

| Decision | Reason |
|---|---|
| Rain under a streetlight | The project's name means downpour, and warm light fits the logo's orange |
| Palette from the logo | The mark and the interface are one brand with one accent |
| Warm charcoal, not pure black | Pure black makes the orange vibrate; a warm dark keeps it calm and matches the stone in the logo |
| Unbounded for display | Continues the logo's round geometry |
| System faces for body and code | Comfortable reading, no extra download |
| Both themes | Docs are read in daylight as well as at night |
| Hero stays dark in light theme | The streaks only read on dark |
| Weighted grid for "why" | Durability is the promise the others rest on |
| Diagrams instead of illustrations | They explain the product; decoration would not |
| Motion 1 | Docs are for reading; nothing should compete with the text |
