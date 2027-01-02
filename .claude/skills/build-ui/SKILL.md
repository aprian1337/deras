---
name: build-ui
description: Design and build web interfaces that look like a real product team made them, by learning from how real products solve the same problem and making deliberate choices of its own instead of falling back on defaults. Use for any landing page, website, dashboard, editor, web app screen, component or redesign, and whenever someone says the UI looks generic, boring, AI-generated or like "AI slop", asks for a beautiful, modern or premium design, or wants better UX, even if they never say "design". This is the main skill and brings in the others by itself when a step needs them (references, brand and logo, pictures, motion, checks). Puts UX first and looks up what is current. Shows at least three previews to choose from before writing the real code, or goes with its own recommendation if the user prefers.
license: MIT
compatibility: The scripts need Node 20 or newer and Playwright with Chromium.
---

# Build UI

**First, read [no-slop](../no-slop/SKILL.md) and follow it for everything you make and say in this task.**

Generic UI is what you get when nobody chooses. Asked for "something modern", a model returns the average of everything it has seen. Banning the average only moves it: forbid purple gradients and you get cream paper with a serif, black with acid green, or warm gray with nothing on it. More taste words do not help either.

What works is choosing on purpose. Find products that already solved this problem, work out the mechanism, and build that with the user's own content. References inform you, they do not bind you. Fonts, accent colors, palettes, layouts, motion and pictures are yours to choose, from anywhere, including your own idea. Drop any reference that does not fit this product, even all of them. The only bad choice is the one you did not notice making.

When things pull in different directions, this is the order:

1. **What the user wants.** Their taste, brand and words.
2. **UX.** People finish the main task quickly, on a phone, the first time.
3. **Fit.** The look belongs to the subject.
4. **Current.** It looks made this year, next to the apps people use every day.
5. **Surprise.** One thing worth remembering.

Never trade a higher one for a lower one. Being different is last on purpose. The obvious picture of a subject is often the right one: an observatory may have a dark night sky, a bakery may show bread. Do it better than others do, with real data, light, depth and care, before you do something else. A strange color or metaphor chosen only because nobody else has it is as unchosen as a template.

## Workflow

This is the main skill. The user never has to name another one: when a step below needs it, open its file, do its part, and come back to the next step here.

| Step | Skill | When |
| --- | --- | --- |
| Always | [no-slop](../no-slop/SKILL.md) | Before the first line |
| 2 | [make-brand](../make-brand/SKILL.md) | There is no logo or brand yet and the user wants one, or asks to change it. Before references and style, because those follow the brand |
| 3 | [find-ui-references](../find-ui-references/SKILL.md) | Every new page or redesign |
| 6, 7 | [make-ui-images](../make-ui-images/SKILL.md) | The page needs a picture, object or drawing |
| 7 | [add-ui-motion](../add-ui-motion/SKILL.md) | Anything moves |
| 8 | [check-ui](../check-ui/SKILL.md) | Always, before you hand over |

Questions are asked once. What the user answered here counts in the other skills too, and what they decided there (colors, type, idea) is fixed here. If a file is missing because only some skills are installed, say which one and go on without it.

### 1. Understand the job

Read the code, any `DESIGN.md`, the brand assets and the user's words. Then answer in a sentence each:

- Who opens this, and what do they want done in the first ten seconds?
- What can this product show that no competitor could? That is the hero, not a sentence about it. A working piece of the product beats a picture of it, and this answer is worth more than any direction from a library, so write it down before you look for one.
- What are the steps from opening it to done, and what can go wrong? Read [references/ux.md](references/ux.md) now, before you think about the look, and keep its four answers for `DESIGN.md`.
- What must stay? An existing design system wins over everything below when the task is an extension or a fix. Redesign only what the user asked to redesign.

For a small fix, skip to step 6, follow the existing system, then run step 8 on what you changed.

### 2. Ask the user

For a new page or a redesign, ask before you design. The user knows things no search will find, and a wrong direction costs them a whole round. Ask once, in one message, in their language, using the question tool if you have one. Skip whatever they already told you.

1. **How to choose:** "Shall I first show you at least three previews to pick from, or go straight ahead with the one I recommend?" Always ask this one, unless they already said it.
2. **Style:** "Which style do you want?" Offer three made for this app, one of them recommended (an option may combine two styles when that serves the app), plus "you choose", and say that they can also describe their own. Always ask this one too, unless they already said it. How to write the options: [references/style.md](references/style.md), "Offer styles".
3. **References:** "Which sites or apps should this feel like? Links or screenshots are best. If you have none, I will look for some that fit."
4. **Logo, only if the project has none:** "There is no logo yet. Shall I set the name in type for now, or make a real logo or brand first?" Recommend one: type for now when they want the page soon, the brand first when this is a new product that will stay. If they choose the logo or brand, leave the style question out of this message. It is asked after the brand, which settles part of it.
5. **Limits:** logo, colors, fonts, photos or content that must be used, and anything they dislike.
6. **Feeling, only if the style does not settle it and it changes the work:** light or dark, how much motion, phone or desktop first.

Then follow the answers:

| They gave | You do |
| --- | --- |
| "Show me previews" | Steps 3 and 4, then wait for their choice |
| "Go with your recommendation", "up to you", or nobody is there to answer | Find out what good products of this kind look like this year ([references/current.md](references/current.md)), then compare at least two directions: the natural look of the subject done very well, and one less expected. Take the one that serves the task and the subject best, and the natural one when it is close. Say what you chose and why, skip step 4, and go on |
| A style from your options | It is decided. Research, previews and the style study stay inside it: compare three good versions of that style, not three other styles |
| A style in their own words | Same, and their words win over your options. Repeat it in one sentence with what they will see, and go on. Ask one question back only if it could mean two different looks |
| "You choose" for the style | Use the one you recommended, unless the research or the style study shows a better one. Then say so |
| "Make a logo" or "make a brand" | Do it now with `make-brand`, from its step 1, with everything you know already. Let them choose a direction and then a drawn one. Come back here with the files and `BRAND.md`, and offer only styles that suit it |
| "Name in type for now" | Step 6 does that. Mention once at the end that `make-brand` can make a real one |
| References | Those lead. Measure them first, and search only for what they do not cover |
| A preference but no references | Search for products that already look and work that way, and show which you picked |

What the user says about their own taste outranks every guideline in these skills. After that comes what this product needs, in your judgment. References and the numbers in these skills are there to help with that, and give way when they do not fit. The defaults these skills warn about are only a problem when nothing led to them.

### 3. Get references

**Browse before you design. This step is not optional for a new page or a redesign,** and it comes before the library. Search the web with this year in the query, open at least three recent products or pages close to this task, and look at at least one thing from outside software: an object, a place or a printed piece. Write the links in `DESIGN.md` with what each one gave. If you have no way to browse, say so to the user and in `DESIGN.md`; never describe a page you did not open.

No preference from the user means that recent products lead, not that anything goes. Read [references/current.md](references/current.md) for how to find them and how to use glass, depth and other current ingredients well.

Use the `find-ui-references` skill (`../find-ui-references/SKILL.md`). You need two to four real products and, from each, mechanisms you can build, with numbers. The user's own references go first. The rest can be any site or app on the internet, and need not be in the library.

**Then settle the style.** If the user chose or described one, that is it, and you find the best version of it. If they left it to you, decide yourself: color, fonts, material, pictures, mood. Take it from what you saw and from this product, not from a list in these skills. Write two or three directions of your own, a sentence each.

Only after that, if you want more to compare with, open the library that comes with that skill. It is a shelf of extra references. It names no fonts and no palette for your page, and using none of it is a normal result:

```bash
node <find-ui-references>/scripts/library.mjs brief "what it is and who it is for, in English"
```

Choose with this rule: the direction must explain the product and make the main task easier to see or do. A theme painted over a normal page does neither, and a clever idea that slows people down fails too. The idea has to shape the structure: picture the page in black and white with one plain font. If nothing of the world is left (a plain list, a grid of equal boxes), it was only paint. Rebuild the part that does the main job as that object works, or drop the direction. If the plain subject beats every direction, use the plain subject. Then look on the internet for how good products handle the core task.

Look before you start on layout, because a direction invented first will quietly bend every reference to fit it. After looking, your own direction comes first, and one from the library has to beat it by the same rule. Never force a reference in just because you found it.

### 4. Show previews and let them choose

Do this before any real code, if they want to choose. Sketch at least three different directions, each as one HTML file with the first screen and its one special interaction, and put them side by side:

```bash
node <this skill>/scripts/preview-options.mjs .ui/options/a.html .ui/options/b.html .ui/options/c.html --recommend 2
```

Show the picture, link the page where they can try them, recommend one with a reason, and always offer "none of these". Then stop and wait. If they reject all, make new ideas and not repairs. How to make sketches worth choosing from, and what to do with each answer: [references/previews.md](references/previews.md).

### 5. Write DESIGN.md

Copy [assets/DESIGN.template.md](assets/DESIGN.template.md) to the project root and fill it in. Every value has a reason: a reference, the brand, the content, or your own judgment in a few words. Do not credit a reference for a choice you made yourself. Fill the blanks before you write components (color, type and material may wait for the style study in step 7): later screens stay consistent only because this file exists. If the user asked for a single file, keep it in `.ui/DESIGN.md` instead and say it is there.

Then read it as a stranger. If the product name were removed, could you still tell what the product is, and what to press? If not, return to "what can only this product show" and to the steps.

### 6. Prepare the content first

Pages look generic mostly because they have nothing to show. Before styling, collect:

- **Real output of the product:** run it, render it, screenshot it. A working piece of the product beats a picture of it.
- **Real words:** the user's domain, plausible data with uneven lengths, names that fit the audience. Never invent customers, reviews, usage numbers, prices or promises. If a fact is missing, leave the block out and tell the user. Sample data inside a demo or an empty app is fine when the page says it is sample data.
- **Pictures:** use the `make-ui-images` skill (`../make-ui-images/SKILL.md`) to suggest, find or make them. A page or a main screen without any picture is usually the reason it looks dull. This includes tools.
- **Logo, favicon and app icon:** use the one they have, untouched. If there is none, set the name in type, and say that it is a placeholder. Whenever one is made or changed, use the `make-brand` skill (`../make-brand/SKILL.md`), favicon and app icons included. Never turn the character, the object or the moving thing on the page into a logo on the side.
- **Type:** find the fonts yourself, for this style and these words, as "Type" in [references/craft.md](references/craft.md) says. **Icons:** see [references/assets.md](references/assets.md) for free sources and licenses.

### 7. Build

Build the hardest, most specific screen first, then the ones that borrow from it. Do not go on to the second until the first would stop someone scrolling: "Finish" in craft.md says how to get there.

- Before the second screen, make the style study in [references/style.md](references/style.md): the real first screen in three styles, seen side by side and judged. If the user chose a style, these are three versions of that style. Otherwise the style is your decision, from anywhere on the internet. Nothing in these skills prescribes one, and no look is off limits.
- Read [references/craft.md](references/craft.md) for type, color, space, layout and words.
- For tools, dashboards, editors, forms and settings, also read [references/app-screens.md](references/app-screens.md).
- For anything that moves, use the `add-ui-motion` skill (`../add-ui-motion/SKILL.md`). Plan motion with the layout, because it changes the markup.

Build every state a person can reach: loading, empty, error, long text, one item, many items. Use real elements for controls, and make each control do something.

**Make the first screen in this order.** Skipping to CSS boxes and text is how a good idea turns into a flat page. The order prescribes no style, and the one the user chose wins over it. Someone who asked for flat gets flat shapes, strong color and good type, with no added shadows or materials. The "object" may be a photo, a map, a drawing or huge type, and flat color is fine when the picture is strong:

1. **Name the object that does the main job,** and say what each part of it means: "a shell is Rp 10,000, a full hollow has not paid, the far hollow is the balance". If a part means nothing, leave it out. If the main action is not something you do to the object, choose another object.
2. **Render it as a thing, large.** At least half the first screen on desktop, or the whole width on a phone. Material, one light, shadow, and an edge you want to touch. Pick the tool by the object: canvas or SVG for flat and turned things, three.js for carved or piled ones, a photo or generated picture when drawing would look crude. Not a grid of bordered boxes named after it.
3. **Move it the way it really moves.** Shells drop, a pole turns, a cord hangs and swings. That movement is the feedback for the main action.
4. **Give it a place:** a wall, a floor, a table, a sky. Quiet the part behind words.
5. **Lay the real page over it.** Real buttons and inputs on top, keyboard included, and labels that nothing passes in front of.
6. **Look at every state, not only the first.** Do the main action, then take the screenshot again on desktop and phone. Longer words after success are what collide with the picture.

This is for first screens, landing pages and small tools. In a dense work tool the object can be the one main view, and tables stay tables. An existing design system still wins.

### 8. Check, compare, fix

Use the `check-ui` skill (`../check-ui/SKILL.md`). It has two halves and you need both: scripts find what is broken, and your own eyes compare the screenshots with the references. A page that passes the scripts can still be dull.

### 9. Hand over

Say what you built, which references it follows and what came from each, what you checked, and what is still a guess. Attach desktop and phone screenshots.

## When you are stuck

| Symptom | Usual cause | Do this |
| --- | --- | --- |
| Tidy but forgettable | Everything has the same size and weight | Make the one important thing two or three times bigger, and delete something next to it |
| Looks like a template | Sections explain features instead of showing them | Replace the text with the feature working |
| Correct but dull, one long gray list | Color is only in dots and links, and every row has the same shape | Read the color part of craft.md again. Give color whole blocks, and give the main screen a real picture with the `make-ui-images` skill |
| Sensible but plain, like many others | The direction is right and the finish is thin | Do not change the idea. Work through "Finish" in craft.md on the first screen |
| Clever but tiring, or odd for its subject | Being different came before the task and the subject | Go back to the natural look of the subject and make that one excellent |
| Looks a few years old | The references came from memory | Search for products redesigned this year, and read current.md |
| Monotonous | One background, one width and one arrangement all the way down | "Not monotonous" in style.md |
| Flat, though no rule is broken | Things were removed and nothing was made | Start again from "Make the first screen in this order" in step 7. More polish on boxes will not help |
| Busy | Color, borders and labels all compete | Remove color from controls, then borders, then labels |
| Reference looks better and you cannot say why | You copied the look, not the numbers | Measure both and compare sizes, weights, space and image area |
| User says "still slop" | You are adjusting your own idea | Go back to step 4 with three new ideas, and ask which site they wish it looked like. Do not polish |
