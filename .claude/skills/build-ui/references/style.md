# Choosing a style yourself

Color, type, material, shape, picture and motion are your decision, made by looking, unless the user chose a style. Then that style is fixed and your job is the best version of it. Nothing in these skills is a style to follow. Every world, palette, font, layout, product and example in them is extra reference only: search and decide first, then use them to compare, or not at all. They stand next to everything else on the internet: any site, app, poster, game, film, magazine or shop.

No style is forbidden and none is required. Gradients, glass over a gradient, flat color, 3D, photos, drawings, pure type, brutalist, soft, dark, loud, quiet: each is right for some product. A gradient that suits the product beats a "safe" flat color, and the other way round.

## Offer styles

Ask the user before you design. Some want it flat, some want glass, some have a picture in their head, and some want you to decide. All four are good answers.

**Make the options for this app.** Think about who uses it, where, and what they look at longest, and do a quick search if you can. Then write three styles that would each really work for it. There is no fixed menu: "flat, glass, 3D" for every app is a template too. The three differ in how the surface is made (flat shapes, glass over color, photos, drawn or rendered objects, pure type, paper and ink), not only in color.

**Write what they will see, in their language.** Each option has a short plain name and one sentence about this app in that style. People know the word "flat", but not what you would do with it. No option is there to lose. Everything goes in the language the user writes in, and as casual or formal as they are: the question, the names, "recommended", the reason and "you choose". If they mix languages, follow the main one. The example below is in English only because this file is.

**Recommend one** and put it first, with a reason that comes from the app and not from fashion. Also say honestly what another one does better.

**An option may combine styles,** the recommended one too, when each part has its own job: "flat screens for the daily work, one rendered object on the first screen" or "photo behind, glass only for the player". Name what leads and where the other one appears. Two is usually enough. Do not combine because you cannot decide: if both want the same surface, pick one. The user may combine as well ("1 with the numbers of 3"). If the parts fight, say so and offer the nearest mix that works.

**Always leave two ways out:** "you choose", and describing it themselves in their own words, with a link or a screenshot. If the question tool has its own free text field, that is the second one, so do not spend an option on it. Say in the question that they can use it.

Example, for an app that tells fishermen when the tide turns:

> Which style do you want? Pick one, or describe your own in your own words. A link or screenshot works too.
>
> 1. **Flat and bold (my recommendation).** Two strong colors, sea and sand, with the next tide in huge numbers. Easiest to read in full sun on a wet phone.
> 2. **Glass over water.** The real color of the sea at that hour fills the screen and the times float on clear panels. The most beautiful of the three, harder to read outdoors.
> 3. **Printed tide table.** Ink on paper with thin curves, like the booklet they already know. Shows the whole week best.
> 4. **You choose.** I go with 1, unless I find something better on the way.

**Then keep to it.** Their choice outranks the habits listed in no-slop, the questions of the check script, and your own taste. If they chose flat and `check-page` reports `flat`, write "the user chose a flat style" as the reason in `ui-check.json`. Readable text and a working main task stay yours to protect: when the style gets in the way, as glass often does with contrast, solve it inside the style and say what you changed. Write the style and their own words in `DESIGN.md`.

If nobody can answer, take your recommendation and say so.

## Make a style study

Do this when the content and the layout of the first screen are known, and before you build the rest. Until then the color, type and material rows in `DESIGN.md` may stay open; fill them from the result. If the user already chose a preview, its style is decided: skip the study and improve that one.

1. **Collect widely, from the internet first.** Look at six or more things that feel right for this product, from at least three kinds of place, and not only its own trade. For each, note one thing: this palette, that lettering, this light, that rhythm.
2. **Dress the real first screen in three styles.** Same content and layout idea, real headline, one HTML file each in `.ui/styles/`. If the user chose a style, make three versions of it that differ in palette, type, picture and density. If not, they must differ in at least four of these: color and how it is applied (flat, gradient, picture, light), typeface, material (paper, glass, glossy, matte, ink), shape, picture, density. If you like gradients for it, one has a gradient. If all three share a mood, replace one. Finish the first so far that you would show it, then change what carries the style for the others: a rough sketch loses for being rough.
3. **See them together:** `node <build-ui>/scripts/preview-options.mjs .ui/styles/a.html .ui/styles/b.html .ui/styles/c.html`
4. **Judge what is in the picture**, not what you meant. Score each from 1 to 5 and write one sentence of evidence per score:
   - **Suits it:** would the people who use this product feel it is for them, and is the mood right for the moment they are in?
   - **Color:** do the colors look chosen together and lit by the same light? Does the main action stand out? Is anything muddy, chalky or shrill?
   - **Type:** does the headline have a voice in these exact letters? Do the two families belong together?
   - **Easy:** is the answer and the next step found at once?
   - **Alive:** is there contrast in size, light and texture, or is it even everywhere?
   - **Memorable:** would you recognize it tomorrow among ten others from this trade?
5. **Take the best and improve it with the best part of the others.** If none reaches 4 for "suits it", "color" and "alive", make new ones. Write the choice, the scores and what lost in `DESIGN.md`.

If you can start another agent or model, let it score the picture without knowing your favorite.

## Color that looks rich

- **Gradients** look good when neighboring hues meet, when lightness changes as well as hue, and when they have a direction, like light. Mix in OKLCH or OKLab (`linear-gradient(in oklch, …)`) so the middle does not turn gray. Two to four colors.
- **Soft fields of color** (several large radial gradients) need one dominant color, uneven sizes and a dark or light area to rest. Equal pastel blobs in the corners are what everybody has. A little grain hides stripes.
- **Glass over a gradient** works when there are clear differences of color and light behind the panel, so that people can see it is glass. Let shapes pass behind it, or let the field move slowly. Over an almost even tint it is only a pale box.
- **Text on a gradient** has to be readable at the worst spot. Check the lightest and the darkest place behind it.
- **Gradient in letters, icons or lines** can be the best thing on the page when it means something or repeats the light of the scene. Use it in one place.
- **Purple, blue, cream and black** are colors like others. They are common because they come first to mind, so let them win against something else in the study, and make them your own: an unusual partner, a different lightness, a texture.

## Not monotonous

- Scroll through the finished page at 25% zoom. If three sections in a row have the same background, the same width and the same arrangement, change the middle one: another color or picture, full width, a very large word, a dense part after an empty one.
- Repeat two or three things on purpose (a color, a shape, a way of moving) so that the variety still looks like one product.
- Give each section its own reason to look: something to try, a picture, a number, a piece of real output.
- Do not repeat your last page. If an earlier project here had the same font, palette or layout, pick others.
