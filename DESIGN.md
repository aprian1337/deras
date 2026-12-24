# Deras design

A visitor should first notice the log working: a yellow river gauge, read from the bottom up, with water rising one record at a time and the readers of the log marked on it. Everything else on the page is quieter than the gauge.

This is the design system for the website and, from M3, the web console. It was made with the [ui-skills](https://github.com/aprian1337/ui-skills) workflow (`build-ui`, `find-ui-references`, `add-ui-motion`, `check-ui`, `make-ui-images`) and the repository's `ui-taste` skill. Read it before any UI work. `site/src/styles/tokens.css` holds the tokens below; a change to a token changes this file in the same pull request.

## Why a river gauge

Deras is Indonesian for a downpour, the kind that makes rivers rise. A river gauge (a staff gauge, *papan duga* in Indonesian, *peilschaal* in Dutch) is how people beside a river read that rise: a yellow board with black E-shaped marks, numbered from the bottom, fixed where the water is. A Deras partition reads the same way. Records arrive at the next offset and never move; the water line is the head of the log; every reader has its own mark on the board. The gauge is the product's own model drawn in a form people already know, not a decoration next to it.

It replaces the first design of December 2026 (night rain, charcoal, Unbounded, glass panels). The maintainer asked for every part of the UI, its content and its style to be redone, so nothing of the first look carries over except the logo, which is unchanged.

## References

Copy how these solve a problem. Never copy their logos, artwork or text.

| Reference | What we took | Where it is used | How we know |
| --- | --- | --- | --- |
| [SEBA water level staff gauges](https://www.environmental-expert.com/products/seba-water-level-staff-gauges-576408) | Black E-scale on a yellow board, graduation every 2 cm, numbered in 1 m sections read from the bottom | The hero gauge, the replica gauges, the roadmap scale, the docs header ruler | Manufacturer's product page |
| [The Secret Lives of Data: Raft](https://thesecretlivesofdata.com/raft/) | The model fills the screen; one sentence of about 28px names what is happening now; the reader moves on with Continue and can replay a step. The explanation and the running model are one thing | The step caption under the hero gauge: five steps with Back and Next, while the model keeps running | Opened and stepped through in a browser, 24 Dec 2026 |
| [Oxide Computer](https://oxide.computer/) | One large object cropped by the right edge of the first screen, beside a headline of about 64px; figures carry a boxed "FIG. 1" caption in small capitals | Hero layout, the caption on every figure | Screenshot at 1440 x 900, 24 Dec 2026 |

Looked at and not taken: [WarpStream](https://www.warpstream.com/), whose isometric boxes, blue button and logo wall are the generic streaming-vendor page this design avoids; Oxide's palette, which is the black and acid green that every infrastructure page uses; and the first design's TigerBeetle, Ghostty and Iggy references, which belonged to the night-rain look.

## Principles

1. **The gauge is the picture.** The hero, the durability section and the roadmap are each read off a gauge. No illustration, orb, gradient or stock photo stands in for the product.
2. **One number per thing, large.** An offset, a replica's level, a milestone: the figure is the biggest text in its block, in Barlow Condensed with tabular figures.
3. **Color by surface, not by speck.** Yellow, river green and ink each fill whole sections. Orange from the logo is the only small color, and it means "this changed just now".
4. **Say what is real.** No release yet, no benchmark yet. Planned features carry the milestone that builds them, in the same sentence.

## Color

| Token | Value | Use |
| --- | --- | --- |
| `gauge` | `#F2C230` | The gauge board, the hero, the docs header in light mode |
| `gauge-deep` | `#D9A815` | Pressed buttons and lines on yellow |
| `ink` | `#1B1A10` | Text on yellow and paper; the E-marks; the footer and terminal surfaces |
| `ink-2` | `#4D4731` | Secondary text on yellow, concrete and paper |
| `water` | `#173B33` | Water in every gauge; the durability section |
| `water-deep` | `#0E2621` | Water below the surface band; the docs header in dark mode |
| `surface` | `#4F9A82` | The water line, never text |
| `foam` | `#D5E6DA` | Text on water and ink |
| `concrete` | `#E8E4D8` | Reading sections on the landing page |
| `paper` | `#FBFAF5` | Docs canvas in light mode |
| `spark` | `#E8590C` | The logo's orange: the record that just landed, a lease that ran out, a dead letter. Never text on yellow |

Docs in dark mode use `#0E1714` for the canvas, `#15211D` for raised surfaces, `foam` for text, `#A7B5AC` for secondary text and `gauge` for links and the current page. Links in light mode are `#6B4E00` with a yellow underline.

Shades, each a step of a color above and nothing new: `#2B5246` for record marks seen under water; `#27362F` for lines on the dark docs canvas; `#343220` and `#F7D35C` for hover on ink and yellow buttons; `#2A2A1C` for chips in the node diagram; `#DCD7C6`, `#CFC9B8`, `#DDD8C8`, `#E4DFD0` for rules on paper and concrete; `#F1EEE4` and `#F6F4EC` for raised and inline-code surfaces on paper; `#FBEAB2` and `#2C2A12` for the current page in the docs sidebar (light and dark); and the Starlight gray steps `#EEF4EF`, `#C3CFC6`, `#6D7D74` (dark) and `#2B2919`, `#5B553D`, `#8B8468` (light).

Where the colors come from: the gauge board and its marks (SEBA), river water after heavy rain, the concrete pier a gauge is bolted to, and the orange already in the logo.

How much, first screen at 1440 x 900: yellow about 60 percent (the page and the board are one surface), river green about 25 percent (the water in the gauge), ink about 10 percent (headline, marks, buttons), orange under 1 percent.

Two palettes considered: river green as the page with a yellow gauge on it, and yellow as the page with green water. Yellow won. It is the color the real object has, nothing in the message-broker field uses it (Kafka is black and white, Confluent blue, Redpanda red, RabbitMQ orange, NATS green), and shrunk to 240px wide the page is still a yellow field with black stripes and green water.

Contrast, computed: ink on gauge 10.4:1, ink-2 on gauge 5.5:1, ink on concrete 13.7:1, ink-2 on concrete 7.3:1, foam on water 9.5:1, gauge on water 7.3:1, foam on ink 13.4:1, ink on spark 4.9:1, gauge on the dark docs canvas 10.9:1, `#A7B5AC` on it 8.6:1, link on paper 7.4:1. Spark on water is 3.4:1, so orange on water is only ever a shape, never text.

## Picture

The hero gauge is drawn on a canvas from `site/src/scripts/logsim/sim.ts`, the seeded model of one partition. One E-mark is one record, alternating sides as on a real board, and the offset is printed every five records. The water rises one mark for each record that lands. To the left of the board, the stream reader's mark sits at the offset it read last. To the right, each share group worker hangs a tag on the record it holds; a lease that runs out flashes orange; a record that failed four times turns orange and is listed as a dead letter with its reason. When the water nears the top, the board slides down so the surface stays in view. Everything the canvas shows also exists as text in the caption and legend around it.

The durability section shows three small gauges, one per replica, and the roadmap is a gauge too: the milestones are its marks, and the water stands at M1.

## Type

All three families are free (SIL Open Font License) and come from Fontsource packages, bundled with the site.

| Role | Family | Size | Weight | Line height | Tracking |
| --- | --- | --- | --- | --- | --- |
| Display | Barlow Condensed | 56 to 112px | 800 | 0.9 | -0.01em |
| Heading | Barlow Condensed | 40 to 72px | 700 | 0.95 | 0 |
| Gauge figure | Barlow Condensed | 28 to 44px | 700 | 1 | 0, tabular |
| Body | Barlow | 18px landing, 17px docs | 400 | 1.55 | 0 |
| Control | Barlow | 16px | 600 | 1 | 0.01em |
| Caption, FIG. labels | Barlow | 13px, capitals | 600 | 1.2 | 0.08em |
| Code | JetBrains Mono | 14px | 400 and 600 | 1.6 | 0 |

Barlow was drawn after the lettering of California highway signs, the same family of road and works signage that the numbers on river gauges belong to. The condensed cut fits large offsets on a narrow board.

## Shape and layout

- Radius: 2px on tags and gauge boards (they are sheets of metal), 6px on buttons and code blocks, 10px on panels. Nothing is a pill.
- Page width 1240px, side padding 56px on desktop and 20px on a phone. The hero gauge ignores the width and runs to the right and bottom edges of the first screen.
- Sections change background and composition down the page: yellow hero with the gauge; water with three replica gauges; concrete with a terminal in ink; ink with the node diagram; concrete with the roadmap gauge; an ink footer.
- On a phone the hero gauge moves under the headline, full width and 520px tall, with the reader and worker marks still on the board and the step caption under it. The replica gauges stay side by side at a third of the width each.
- Docs keep Starlight's three columns. The header carries the identity: yellow in light mode and water-deep in dark mode, with a black E-scale ruler along its bottom edge. The reading column stays plain. The current page in the sidebar has a gauge tick beside it.

## Motion

| Duration | Easing | Use |
| --- | --- | --- |
| 120ms | ease-out | Hover and press |
| 260ms | `cubic-bezier(0.22, 1, 0.36, 1)` | Water rising one mark, a marker sliding to its offset, the board sliding down |
| 320ms | the same | The step caption changing; replica levels catching up |
| 900ms, once per record | the same | The signature moment: a landed record's mark turns from orange to ink as the water covers it |

The hero runs only while it is on screen and the tab is visible, and has a Pause button. The replica gauges play once when they scroll into view. With `prefers-reduced-motion: reduce`, the hero shows a still frame of the model and starts paused, the replica gauges show their end state, and the steps still change on Back and Next, without animation. Nothing else moves.

## Words

Plain, short, second person, using the glossary's terms. Buttons name the result ("Read the docs", "Run the simulator"). Planned work says which milestone builds it. Never: "blazing", "next-generation", "seamless", invented numbers, customer logos.

## Console (from M3)

The console uses these tokens at a higher density: Barlow for text, Barlow Condensed only for page titles and the one large figure on each screen, tabular figures for offsets and counts. Water green marks a healthy level, orange marks what changed or needs attention, and the header carries the same E-scale ruler as the docs. Each screen starts from its task (find the lagging consumer, redrive the dead letters), and every data view has empty, loading and error states that name the cause and the next step. The sign-in page is the logo, one panel and the sign-in choices; errors say what happened and what to do.

## Verification

- Each UI pull request has screenshots at 1440 x 900 and 390px wide from the Cloudflare preview of its branch, the `check-ui` source scan, and a keyboard pass: Tab in visual order, visible focus, every control usable without a mouse.
- No generated target image exists for this design, because no image tool is set up, so nothing claims a 1:1 match. The references above set structure, color and timing.
