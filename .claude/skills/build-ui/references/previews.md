# Previews before code

People cannot choose from a description. They know what they want when they see it, and often only when they see what they do not want. A sketch costs minutes and a wrong build costs the whole round, so let them reject cheap things.

## Make at least three

Each option is one HTML file in `.ui/options/`: the first screen, and the one interaction that makes the idea what it is. No other pages, no framework, no settings. Put fonts, pictures, styles and scripts inside the file.

- **Different ideas, not one idea in three colors.** Any two options must differ in what fills the screen, how it is laid out, the palette and the headline font. Test: describe each in one sentence without a color or a font. If two sentences are the same, one option is wasted.
- **Keep the style they chose.** If the user picked or described a style, all options are in it and differ in idea, layout and palette. You may show one in another style only as an extra, and say so.
- **Spread them.** One that is the natural look of the subject done very well and up to date, one that solves the task another way, and one they would not have thought of. In all three the main task is just as easy. Do not add a weak one to make another look good: each has to be something you would gladly build.
- **Finish the one big thing.** A sketch may skip pages, settings and edge cases. It may not skip the picture that carries the idea, because that is what people judge. Flat silhouettes in plain colors (a T-shirt outline, a circle for a drum) read as clip art and sink a good idea. Give the main object material, light and detail with the `make-ui-images` skill, or choose an idea whose form really is flat, such as signs, type or a chart, and draw that with precision.
- **Judge it at the size it will be shown.** In the picture each option is about a third of its real width. The answer the visitor came for must still be readable there, and every other text at 14px or more on the real page.
- **Desktop too, even for a phone app.** Lay the wide screen out on purpose. If the product will never be used there, say so and show the phone alone.
- **Real words.** Use the product's name, a real headline and believable data in the user's language. Placeholder text makes every option look the same.
- **Let it be touched.** If the idea is something you drag, turn or play, make that part work. A still picture of an interactive idea sells it short.
- **Only what you can build.** The choice is a promise. Say so if a part of the sketch is faked. Generated images may help you think, but show screens from a browser: nobody can press a painted button, and the real page never looks quite like it.

Then put them side by side:

```bash
node <this skill>/scripts/preview-options.mjs .ui/options/drum.html .ui/options/line.html .ui/options/ticket.html --recommend 2
```

You get `options.png` with every option on desktop and phone, single pictures, and `index.html`, one file in which they can be tried. The `<title>` of each file is its name. Give `--label` the word for "Recommended" in the user's language. Fix what it reports as broken. It does not see text that overlaps or a panel that ends too early, so open every state of the interaction at both sizes and look. Replace an option that you would be sorry to see chosen.

If the user wants previews but cannot answer questions first, make the sketches anyway from your best guess and say what you assumed.

Without Playwright, give them the HTML files to open and say that you have not seen them rendered.

## Show them

Show the picture itself in your answer if you can, and attach or link `index.html`. Then for each option one or two sentences: the idea, and what it is good or bad at. Name the one you recommend and why, in one sentence. Ask with the question tool if you have one:

- each option, by number and name, your recommendation first;
- **none of these**, always. Without it people pick the least bad one and are unhappy later.

They may also mix: "the layout of 1 with the colors of 3" is a good answer. Then **stop and wait**. Do not start the real code with your favorite in the meantime, because finished work pushes people to accept it.

## When they answer

| They say | You do |
| --- | --- |
| A number | Build that one. Write it in `DESIGN.md` with the ones that lost and why |
| A mix | If the parts fight, say so. Otherwise show the mix once as a sketch, then build |
| "None of these" | Ask what was missing, in one question, and make three new ideas. Do not repair the rejected ones |
| "None" twice | Stop guessing. Ask for one site, game, film or place they love, and start the next three from that |
| "You choose" | Build your recommendation |

Keep a list of what was rejected, with their words, so that no later round brings it back.

Sketches are thrown away. Take over the look and the idea, and write the real code properly.
