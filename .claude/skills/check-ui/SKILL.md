---
name: check-ui
description: Check a web interface before calling it finished. Scripts open it at phone, tablet and desktop widths in light and dark mode, find broken things (sideways scroll, faint text, clipped text, dead links, missing focus, fonts that never load, motion that ignores reduced-motion, phone overload) and the signs of generic AI design, then you compare the screenshots with the references. Use after building or changing any UI, or when asked to review, audit, critique or polish a page, or whether it looks like AI slop.
license: MIT
compatibility: Needs Node 20 or newer and Playwright with Chromium. Set CHROME_PATH to use another Chrome.
---

# Check UI

**First, read [no-slop](../no-slop/SKILL.md) and follow it for everything you make and say in this task.**

Run the scripts, then look. The scripts catch what you overlook, and they cannot tell whether the result is any good.

## 1. Run the scripts

From the project folder, with the site running:

```bash
node <this skill>/scripts/scan-source.mjs src    # or the one file, such as index.html
node <this skill>/scripts/check-page.mjs http://localhost:3000 http://localhost:3000/pricing
```

- `scan-source` reads code and `DESIGN.md`: missing references, colors nobody declared, too many radii, removed focus outlines, clickable divs.
- `check-page` takes about a minute per page and saves screenshots to `.ui/shots/`. If dark mode is a class or attribute, add `--dark ".dark"` or `--dark "[data-theme=dark]"`. An HTML file path works in place of a URL. It checks the view that opens, so pass each view of an app as its own address, such as `index.html#members`.
- Add `--json` for output you want to process. For time-dependent pages, use `--at 2026-12-24T12:00:00Z` to reproduce a fixed date and time in UTC; omit it to use the live clock.

**The scripts only load pages. They never press anything.** Write a short Playwright script that does the main job from start to finish on desktop and phone: fill in, submit, undo, reload, one wrong input, one very long name. Drag every draggable thing with the mouse, because an invisible box over a handle is not reported. For a microphone, camera or upload, feed the browser a file with a known answer. If the page depends on the date or on data, open it on other dates (`--at`) and with the bad state too: cloudy, sold out, empty. Take a screenshot of each dialog and state it passes. This is where the real bugs are. Pages behind a login need the same.

## 2. Handle the findings

| Level | Meaning | What to do |
| --- | --- | --- |
| Broken | Someone cannot use or read it | Fix it. If the script is wrong, show why in your report |
| Tell | Careless, untrue, or many common looks at once | Change it, or write the reason down |
| Style | One common look: a gradient, a cream page, centered headings | A question, not an order. If it won your style study, keep it and move on |
| Note | The script cannot decide | Look at it |

**Never change a color, font or material to please the script.** It counts pixels and has no eyes. You decide by looking (`../build-ui/references/style.md`). To keep a tell, record the reason in `ui-check.json` in the project root, or in `.ui/` when the result must stay a single file:

```json
{
  "allow": [{ "rule": "all-centered", "reason": "Single-column poem reader; every line is centered in print too" }],
  "ignore": ["src/illustrations"]
}
```

"It looks nice" is not a reason, and neither is "calm" or "the user can change it later". Do not dodge a rule by changing the CSS until it stops matching: the visitor sees the page, not the script.

Do not replace one common look with the next one. If the palette, the type or the layout is the problem, choose again: from the references (`../find-ui-references/SKILL.md`) or from your own idea, compared on screen with at least one alternative. A page does not have to match its references. Judge it by whether it suits the product.

## 3. Look

Open the screenshots, phone first. Look for text that touches or overlaps something, at 360px and at the widths between the checked ones, because the scripts do not measure that. Then put your page next to the reference:

```bash
node <this skill>/scripts/side-by-side.mjs .ui/references/<site>/desktop-1.png .ui/shots/<page>/1440-light-1.png
```

Without a picture of the reference, skip this comparison, say so in the report, and be stricter with the questions below.

Answer in writing, with what you see and not what you intended:

0. What are the three cheapest-looking things on the first screen? Fix them before the rest ("Finish" in `../build-ui/references/craft.md`).
1. Could someone finish the main task here in a few taps, without instructions and without the special interaction? Count them on the phone (`../build-ui/references/ux.md`).
2. What do I notice first? Is it what the visitor came for, and is the main action visible without scrolling at 1440 x 900 and on a phone?
3. Cover the logo. What does this product do, and for whom? Then look at the logo and the tab icon alone: is there an idea behind them, or was a shape from the page reused (`../make-brand/SKILL.md`)?
4. Where does the reference look more confident, in a way that would suit this product too? Compare size of type, area of images, empty space and number of things on screen.
5. Which section would nobody miss?
6. On the phone, is this a design or a stack of leftovers?
7. Would it look at home next to an app released this year, and does it look like its own subject?
8. Shrunk to 240px wide, does it have a color and a shape you would remember, or is it a gray rectangle?

Name the single biggest gap, fix it, run the check again. Do at most three rounds, and keep the best version, which may not be the last. If the gap is the whole direction, stop polishing and choose new references.

You made this, so you will be kind to it. If the user allows another agent or model, give it only the screenshots, the references and these questions.

## 4. Use it

Go through the main task as a visitor: with the mouse, with only the keyboard, and at phone size. Try a long name, an empty field, a slow connection and the back button.

## 5. Report

Say what you ran and at which widths, what you fixed, which tells you allowed and why, and what you did not check. Do not write "passes all checks" if you skipped some.
