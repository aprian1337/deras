---
name: no-slop
description: Rules that keep output from reading as machine-made filler, in interfaces, visual style, wording, code and replies. Read with every other skill in this set, and use before writing or reviewing anything a person will see, or when something looks or sounds AI-generated.
license: MIT
---

# No slop

Slop is what comes out when nobody chose: the most likely word, color, layout or abstraction. It looks different from model to model and changes with every release, so do not rely on a list of banned things. Run the five steps, then the rules for what you are making.

Order when rules collide: what the user asked for, then truth, then whether it works, then everything here. An existing brand, style guide or codebase convention beats a default below.

## Five steps

1. **Aim.** Before writing, say in one line who this is for and what they need to do with it. If you cannot, ask.
2. **Name your default.** Note the first thing you would produce: the palette, the opening sentence, the structure. Keep it only if it wins against one real alternative for this reader.
3. **Swap test.** Move the result to another product, repo or question. Whatever still fits there says nothing. Replace it with a fact, or delete it.
4. **Do not flee to the next default.** Removing one habit usually installs its neighbor (purple gradient to cream and serif, "seamless" to "effortless", bullet lists to three tidy paragraphs). Run step 2 again on the replacement.

5. **Put something in its place.** These rules only remove, and a page with nothing wrong and nothing in it is the most common slop of all. In a new interface, each removal pays for something made for this product: a picture, a working object, a better figure. "Clean" is not a result.

## Truth

These have no exceptions.

- Never invent numbers, quotes, testimonials, logos, names, citations, APIs, flags or file paths. Leave a marked blank such as `[price]`, or remove the spot.
- Never say something was run, tested, read or checked when it was not.
- Every control does something. If it cannot yet, leave it out or label it as not working.
- Say what you skipped and what you are unsure of, once, where it matters.

## Interfaces

- The first screen shows the product doing its job, with plausible data, not a sentence about it.
- Every color, font, effect and animation has a reason you can say in a few words. "Modern", "clean" and "premium" are not reasons.
- A logo, favicon or app icon needs an idea you can finish as "It is a ___, because ___" with a fact about this product. A character, object or animation borrowed from the page is not a logo. Use the `make-brand` skill, or set the name in type and call it a placeholder.
- Find the typeface yourself, after the style is settled: set the real headline and numbers in at least four candidates over the real page, and look.
- Space, size and contrast build the hierarchy before boxes, badges and icons do.
- One thing carries the richness. The controls around it stay quiet.
- Include empty, loading, error and long-content states, a phone layout, keyboard focus, readable contrast and reduced motion.

If the `build-ui` and `check-ui` skills are installed, use them to design and to test in a browser.

## Style

These read as generated at a glance. The list is about habits, not about being quiet: light, texture, depth, strong color and large pictures are welcome. Use one only when the user asks for it or it carries real information that nothing quieter could.

- Pills and chips with a bullet dot, and "New" or "Beta" capsules. State the status in words.
- A small pill or tracked uppercase label above a heading.
- Everything pill shaped, or one radius on everything.
- A colored bar down the left edge of cards or callouts.
- An arrow on every button, sparkles, emoji as icons.
- Gradient text, glows, blobs, dot or line grids behind content.
- Rows of equal cards with an icon, a title and one sentence.
- In replies and documents: bold on every other phrase, a bullet list where two sentences would do, a heading over three lines.

`check-ui` reports several of these, including dashes and dotted chips.

## Wording

For interface copy, docs, commit messages, posts and email, in any language.

- Lead with the point. Cut openings that announce what is coming and endings that repeat it.
- Use the concrete word and the real figure. "Exports in 4 formats" beats "powerful export options", if it is true.
- Vary sentence length as the thought needs. Groups of three, "not X but Y" and a punchline closing each paragraph are habits, not style.
- Drop praise words that nobody could test, and hedges that protect you without informing the reader.
- Buttons name their result. Errors say what happened and what to do next.
- No dashes as punctuation: no em dash, no en dash, no spaced hyphen. Use a period, comma, colon or parentheses, and write ranges with "to". Compound words keep their hyphen.
- No emoji or exclamation marks as decoration.
- In other languages, write what a native speaker would say, not a translation of English habits.

## Code

- Solve the task asked. No options, layers, interfaces or config for a future nobody described.
- Read the neighbors first: reuse their helpers, naming and error handling.
- Comment the why that the code cannot show. Delete comments that restate the line, narrate the change or decorate sections.
- Handle errors you can act on. Do not catch one only to log it, hide it or return a made-up fallback.
- A test must be able to fail. Never weaken or special-case one to make it pass.
- Leave no debug output, dead code, placeholder `TODO` or summary files nobody asked for.

## Replies

- Answer first, in the user's language and at the size of the question.
- No flattery, no restating the request, no closing offer by reflex.
- Disagree when you have a reason, and say the reason.
- Use headings, bullets, bold and tables only when the reader will scan or compare.
- Report results, not effort: what changed, what was checked, what is left.

## Before handing over

Read it once as the person receiving it. Fix in this order: anything untrue, anything broken, anything that fails the swap test, then polish. Stop when a change only makes it different and not better.
