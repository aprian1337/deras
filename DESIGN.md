# Deras design

A visitor should first see the log working: one partition drawn as an isometric slab of records, with producers writing at the head and readers in front of it, all moving because the page runs the same model the docs describe. Everything else on the page is quieter than that picture.

This is the design system for the website and, from M3, the web console. It was made with the [ui-skills](https://github.com/aprian1337/ui-skills) workflow (`build-ui`, `find-ui-references`, `add-ui-motion`, `check-ui`) and the repository's `ui-taste` skill. Read it before any UI work. `site/src/styles/tokens.css` holds the tokens below; a change to a token changes this file in the same pull request.

## Why this direction

The maintainer asked for a homepage built from real, highly rated developer-tool pages rather than from a concept of our own. Two earlier designs from December 2026 were dropped: night rain (charcoal, Unbounded, glass panels) and a river staff gauge (yellow and black, Barlow). Neither carries over, except the logo.

The page follows the current shape of the best infrastructure homepages: a dark, quiet shell, a large display headline, one rich product picture that is alive, then cards that each prove one claim. What makes it Deras is that the product picture is the real model, not an illustration of one.

## References

Copy how these solve a problem. Never copy their logos, artwork or text.

| Reference | What we took | Where it is used | How we know |
| --- | --- | --- | --- |
| [Linear](https://linear.app/) | A light announcement strip above a dark shell with rounded top corners; a hairline header with quiet 14px links and one light pill; a large product frame under the headline; two-tone section headings ("Statement. Muted second line."); footer link columns | The strip, the shell, the header, the stage frame, every section heading, the footer | Opened at 1440 x 900, 24 Dec 2026 |
| [Resend](https://resend.com/) | A serif display headline of about 96px with a white-to-grey gradient over soft drifting light rays; a tabbed code block; two-up cards with a live UI on top, a thin highlight on the top edge, and icon, title, text and link below; a grid of eight features with an icon each | The hero headline and rays, the read-mode tabs, the bento cards, the rules grid | Opened at 1440 x 900, 24 Dec 2026 |
| [SaaS Landing Page, Developer Cloud and Data Extraction](https://dribbble.com/shots/27536559-SaaS-Landing-Page-Developer-Cloud-Data-Extraction) by Kris Anfalova on Dribbble | An isometric infrastructure picture: a slab with a bright edge, cubes connected by thin solid and dashed lines, small mono labels written as `// comments`, and a code panel beside it | The hero picture and its event panel | The shot and its full image, 24 Dec 2026 |
| [Raycast](https://www.raycast.com/) | A soft coloured glow under the last call to action | The closing section | Opened at 1440 x 900, 24 Dec 2026 |

Looked at and not taken: the Dribbble search results for "developer tool landing page" with neon glass, gradients without a subject and fake dashboards; Raycast's keyboard illustration, which is its own product.

## Principles

1. **The model is the picture.** The hero shows `site/src/scripts/logsim/sim.ts` running; no stock image, orb or decorative gradient stands in for the product.
2. **Dark and quiet, one warm colour.** The page is near-black with hairlines. Spark orange, from the logo, marks the head of the log, the stream reader and what changed just now. Green, amber and red mean acknowledged, in flight and dead-lettered, and nothing else.
3. **Say what is real.** No release yet, no benchmark yet. Planned features carry the milestone that builds them, in the same sentence or badge.
4. **Every section proves one thing.** A card shows the thing working (a terminal with real output, the acknowledgement path, the cores) and names the doc that explains it.

## Color

| Token | Value | Use | Contrast on `--bg` |
| --- | --- | --- | --- |
| `--bg` | `#08090a` | The shell | |
| `--bg-2` | `#0d0e10` | Frames and cards | |
| `--panel`, `--panel-2` | `#111214`, `#17181b` | Raised parts inside cards | |
| `--line`, `--line-2` | white at 8% and 14% | Hairlines and control borders | |
| `--text` | `#f4f5f6` | Headings and body | 18.3:1 |
| `--text-2` | `#a4a8b0` | Secondary text | 8.4:1 |
| `--text-3` | `#8a8f98` | Muted text, second half of headings | 6.1:1 (5.8:1 on `--panel`) |
| `--spark` | `#ff6a1f` | Head, reader, now | 7.0:1 |
| `--spark-deep` | `#e8590c` | The logo's orange; accents in the light docs | |
| `--ack` | `#4cc38a` | Acknowledged, done | 9.0:1 |
| `--lease` | `#f5b544` | In flight, leased | 11.0:1 |
| `--dead` | `#ff5c63` | Failed, dead letters | 6.6:1 |
| `--cool` | `#7aa2ff` | Hashes, seeks, recoveries | 8.0:1 |
| `--paper-2`, `--ink`, `--ink-2` | `#f2f2ef`, `#16171a`, `#4a4d55` | The announcement strip; the docs in light mode | ink 16.0:1, ink-2 7.5:1 on paper-2 |
| `--link-light` | `#b0400a` | Links in the docs, light mode | 5.7:1 on `--paper` |

Shades used only inside the isometric faces and fills (all derived from the tokens above, darker for the faces that turn from the light): `#121316`, `#1a1b1f`, `#1b1c20`, `#1d1f23`, `#1f130d`, `#214437`, `#22242a`, `#24262b`, `#26282d`, `#2a1609`, `#2a1a12`, `#2a2c31`, `#2e5a49`, `#351214`, `#3a2418`, `#44181a`, `#4a1c1f`, `#4a3a1c`, `#5a2023`, `#6b7079`, `#8e929b`, `#96262b`, `#9c3e0b`, `#a06c14`, `#b5b8bf`, `#c4383e`, `#c4c7cd`, `#c8500f`, `#c98a22`, `#e2e4e7`, `#e9eaec`, `#ececea`, `#e3e4e6`, `#f7f7f5`, `#fbfbfa`, `#ff8a4a`, `#ff9a5f`, `#ffb07a`, `#ffb48a`, `#ffd2b3`, `#ffe6d6`, `#8a3007`, `#9ea1a8`, `#5c6069`, `#8c9099`, `#26282d`, `#0f1012`, `#131417`, `#141518`, `#14261f`, `#16171a`, `#1d2a25`, `#1b2620`.

## Picture

The hero is an SVG built from `site/src/scripts/logsim/iso.ts`. The server draws the first frame from the model after a fixed warm-up, and `stage.ts` plays on from the same seed, so the picture is complete without JavaScript and identical with it.

- The slab holds the newest twelve records. White is ready, amber is leased to a worker, green is acknowledged, red is dead-lettered. When a record lands, every record slides one place toward the back and the new one drops in at the head.
- Three producers on the right send packets along dashed routes; each packet is a record the model has in flight, and it lands when the model says it does.
- The stream reader is the orange cube in front, with a line to the record it reads next. The three share group workers have dashed lines to the records they hold. The dead letters stack on the left.
- Labels are mono `// comments`, as in the Dribbble reference. The event panel beside the picture lists what the model just did, in words.
- Stop buttons stop a worker so a visitor can watch its lease run out and the record go to someone else.

## Type

All three families are free (SIL Open Font License) and come from Fontsource packages, bundled with the site.

| Role | Family | Size | Weight | Line height | Tracking |
| --- | --- | --- | --- | --- | --- |
| Display | Instrument Serif, with italics for the key words | 54 to 120px | 400 | 0.95 | -0.02em |
| Section heading | Inter | 28 to 44px | 560 | 1.12 | -0.025em |
| Card title | Inter | 19px | 560 | 1.3 | -0.015em |
| Body | Inter | 16 to 17px | 400 | 1.6 | 0 |
| Labels, code, figures | JetBrains Mono | 11 to 13px | 400 and 600 | 1.6 | 0 |

## Shape and layout

- Radius: 24px on the shell, 16px on frames and cards, 12px on panels inside them, 8px on small chips, full pills for buttons.
- Content width 1240px with 40px sides on desktop and 20px on a phone. Sections are 128px apart on desktop and 96px on a phone.
- From the top: the announcement strip; the header; the hero (eyebrow, headline, lede beside the buttons) with the stage under it; a facts row; six read modes as tabs; three proof cards; eight rules; the roadmap; the last call; the footer.
- On a phone the headline wraps, the lede and buttons stack, the event panel moves under the picture, cards become one column and the rules a single list.
- Docs keep Starlight's three columns in the same palette: near-black or paper, a translucent header with a hairline, Instrument Serif page titles, Inter headings, and the current page marked with a spark bar.

## Motion

| Duration | Easing | Use |
| --- | --- | --- |
| 140ms | ease | Hover and press |
| 280ms | `cubic-bezier(0.22, 1, 0.36, 1)` | Event lines arriving, small transitions |
| 420ms | ease-out cubic | The slab sliding one record along; the new record dropping in |
| 520ms | `cubic-bezier(0.22, 1, 0.36, 1)` | Sections rising into place once; tab panels changing |
| 22 to 30s, alternating | the same | The light rays drifting behind the headline |

The stage runs only while it is on screen and the tab is visible, and has a Pause button. The simulator output types itself out once when it scrolls into view. The acknowledgement path and the core bus loop slowly. With `prefers-reduced-motion: reduce` nothing slides, drifts or loops: the stage still updates its state, the sections are in place, and the terminal is shown whole.

## Words

Plain, short, second person, using the glossary's terms. Buttons name the result ("See how it works", "Read the docs"). Planned work says which milestone builds it. Never: "blazing", "next-generation", "seamless", invented numbers, customer logos.

## Console (from M3)

The console uses these tokens at a higher density: Inter for text, JetBrains Mono for offsets and counts with tabular figures, Instrument Serif only for the sign-in page title. Green marks healthy, amber marks in flight or lagging, red marks failed, and orange marks what changed. Each screen starts from its task (find the lagging consumer, redrive the dead letters), and every data view has empty, loading and error states that name the cause and the next step.

## Verification

- Each UI pull request has screenshots at 1440 x 900 and about 400px wide from the Cloudflare preview of its branch, the `check-ui` source scan, and a keyboard pass: Tab in visual order, visible focus, the read-mode tabs work with the arrow keys.
- No generated target image exists for this design, so nothing claims a 1:1 match with a reference. The references above set structure, type, colour and timing.
