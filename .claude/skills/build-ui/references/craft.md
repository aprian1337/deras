# Craft

These are starting points, not limits. How to choose and judge a style, with gradients and glass: [style.md](style.md). Go outside any number or recipe here when the product asks for it and the result looks better on screen. Contrast, legibility and tap size are the exception: those protect people.

## Hierarchy

Squint at the screen. One thing should stay readable, and it should be the thing the visitor came for.

- Make big things clearly big. Neighboring levels need a ratio of about 1.5 or more, or a clear change of weight. Slightly bigger reads as a mistake.
- Emphasize by quieting the neighbors before you make the subject louder.
- Use one filled button per screen for the next step. Other actions are gray, outlined or plain text.
- Say each thing once. A label above a heading that repeats the heading is noise.

## Type

**Find the fonts yourself, last.** Settle the style and the main picture first, because a font is right or wrong only next to them. No script or list picks it for you, and the font list in the library is one more place to look, no better than any other.

1. **Look at what the style really uses.** Open real examples of it (signs, packaging, posters, sites, film titles) and describe the letters you see: width, weight, contrast between thick and thin, slant, how the corners end, how the numbers look.
2. **Search the internet for those traits,** not for "best fonts". Browse Google Fonts by feeling and shape, Fontshare, Fontsource, independent foundries, and Fonts In Use for what others set in this setting. Any family is open to you if its license allows web use.
3. **Set at least four candidates in the real page,** not on a white sheet: the real headline, the real numbers and one button, over the real picture and colors, at the real size. One of them comes from outside the family you first thought of. Take one screenshot of all of them.
4. **Judge by looking.** Does it belong to the same world as the picture? Would it still fit if this were a serious moment for the user? Is every letter and number readable, including Rp, €, accents and long words in the user's language? Reject one that only illustrates the theme: a font named after the subject is usually a costume.
5. **If none fits, search again.** Do not settle for the least bad. A plain family is right when something else on the page is the voice.

Write the choice, what it was compared with and why it won in `DESIGN.md`. Then check the last page you made: the same font twice needs a reason.

- One display family and one text family are usually enough. One family with a wide range can do both, and a third needs a job of its own.
- Large type needs tighter tracking (about -0.02 to -0.05em) and line height near 0.9 to 1.1. Body text wants 1.45 to 1.65 and 45 to 75 characters a line.
- Set display size from the longest real headline and test it at 390px. Short headlines can be enormous, long ones cannot.
- Use tabular figures where numbers change or line up in columns. Look at them first: in some fonts they bring a slashed zero or code-like shapes that spoil a large number.
- Load the fonts for real, with a similar fallback, and check that they arrived.

## Color

Off-white, black text and a few small colored dots is not restraint. It is the default that replaced the purple gradient, and people read it as dull. Decide how much color there is before you decide which.

**0. Does the subject already have a color?** Night is dark, a clinic is clean, a forest is green. Starting there is not a cliché if the content on it is real. Leave it when it hurts the task or the brand, not just to be different.

**1. Who carries the color?**

| The first screen has | Then |
| --- | --- |
| Photos, video, artwork, products | Keep the interface neutral and give that content most of the area |
| Only names, times, numbers and text | The interface has to carry it. Fill whole blocks, a whole side or the whole page with color |

Most tools are in the second row. Quiet neutrals work for a product with rich content or a famous brand, and leave everything else looking like a wireframe.

**2. Where do the colors come from?** Wherever you find a palette that suits this product: the brand, a picture on the page, a mood, a contrast you want, or your own eye. The accent is your choice too, and no palette from the library or a reference is binding. If you have no idea yet, look at the real thing: its materials, places, signs, packaging, uniforms, equipment. A ferry has safety orange and deck green; a post office has the pink of customs forms. One split that often works:

- one **dominant** color, covering a quarter or more of the first screen;
- one **partner** that is clearly different in lightness as well as hue;
- one **spark** (the accent), small, for the thing that matters most now;
- an ink, and plain white or a tint you can defend. A very dark version of the dominant color is the safe ink. It is also becoming a look of its own: one flat pastel over the whole page with maroon, navy or forest text. If that is where you landed, change one half of it.

One color, five colors or black and white can be just as right. Be suspicious of blue between royal and indigo: it is where models land when asked for color, so people have seen it on every generated dashboard. Use it when it beats the alternatives on screen, not because it came first. Compare palettes on the real first screen, in the style study of [style.md](style.md), and pick the one that suits the product and reads best.

**3. Mix them until they belong together.** Pure red, blue, yellow and green side by side look like toys or a chart library, and every hue at full strength on white looks like a template. Nudge every color toward the same light: warmer or cooler, a little darker or dustier. Vary lightness a lot, so that one is deep, one is middle and one is pale. Pairs with some surprise stay in memory; pairs you have seen on ten other sites do not. Two or three hues in large areas are plenty; when more kinds need a color, use tints and shades of those.

**4. Give each color a job.** If a color stands for a kind of thing, show it as the whole block and not as a dot beside the text. A meaning worth coding is worth seeing from across the room.

**5. Look at it small.** Shrink the first screen to 240px wide. Is there a shape and a color you would recognize tomorrow? If it is a gray rectangle with specks, go back to 1.

- When you follow a reference's color, copy saturation and area, not only hue. The same blue is a different design at 2% and at 40%.
- Colored blocks still need readable text: dark ink on light and middle tones, white only on deep ones.
- Dark mode is a second palette, not an inversion. Lift surfaces with lighter tones and soften saturated colors.
- A large flat fill usually wants something on it with depth: a photo, a lit object, a texture from the product's world, light that falls from one side. A flat fill with flat shapes on it is a poster, and three of those in a row look like one design.
- Gradients are welcome where they suit the product: as light, depth, mood or energy. [style.md](style.md) says what makes them look rich.

## A picture

Type and rectangles alone get dry, in tools as well. Give the main screen one thing to look at that belongs to this product and no other: a photo, a piece of real output, or an object from its world. A pharmacy could show the pill box filling up over the day, a bakery its shelf emptying. The `make-ui-images` skill finds photos with free licenses and renders 3D objects.

- Rows of rounded rectangles with names in them are a layout, not a picture. So is an icon repeated in every tile. One large object that changes as the data changes is what people remember.
- Tie it to live data where you can, so that it informs and is not wallpaper.
- Make it large, crop it with nerve and let it touch an edge or overlap its frame.
- A lit photo or render has depth that flat shapes do not. Use SVG for diagrams and for parts that change with data, and combine the two when you need both.

## Finish

A good idea with a thin finish looks like a wireframe with a color on it. This is where natural, current directions are won or lost, because everybody has seen a night sky or a green field before. Spend at least a third of the work on the first screen's picture.

- **Let the picture fill the screen and put the headline straight on it.** A headline inside a box, panel or card next to the picture makes the picture a background and the page a dashboard. Keep a calm part of the picture for the words. Boxes and glass are for the smaller controls and facts.
- **One light source, and everything obeys it.** Decide where it comes from: the last glow at the horizon, a lamp in the doorway, a window on the left. It gives a gradient to the sky, an edge to the hills, a shine to the glaze and a shadow to the pot.
- **Three distances.** Something near and dark or sharp, the subject in the middle, something far and pale. Overlap them, and let each move a little differently when people scroll or drag.
- **Detail at three scales.** A shape that reads from across the room, features that read at arm's length, and small things people discover: trees on the ridge, a lit window, uneven star sizes and colors, brush marks in the glaze. If the closest look shows only plain fills, it is not finished.
- **Range.** The picture needs a true dark, a true light and a few warm notes against cool ones, or cool against warm. One hue from top to bottom is flat.
- **The panels belong to the scene.** They pick up its color and light. The same navy rectangle repeated four times does not.
- **No dead corners.** Every large empty area is either calm picture or space you chose. An unlit black block at the bottom of a scene is neither.
- **Carry the quality down.** The second and third screens get something to look at as well, not only headings and form fields.

Then open the first screen beside a current page or app you admire, or a picture of one, and list the three things that look cheapest on yours: a crude small drawing, equal line weights, dull panels, a font at its default. Fix those three and look again. Do this twice.

## Space and layout

- Space inside a group must be visibly smaller than space between groups. Try that before adding a border or a card.
- Use a card only when the thing is an object people open, move or compare.
- Align to a few strong edges. Text starts at the left edge unless it is one short line standing alone.
- Avoid monotony inside a screen too. If every row has the same height, weight and shape, the eye finds nothing. Use at least three kinds of form, such as one very large figure, a field of blocks, and a quiet list.
- Vary the sections. Next to each other they should differ in at least two of these: height, density, background, media side, number of columns.
- Let something break the grid once: a figure standing in front of its frame, a picture running off the edge. Once.
- Use at most five radii and about eight text sizes. Radius grows with the object: small on a field, larger on a panel. A nested corner is the outer radius minus the gap.

## Phone

Design the phone version, do not just let columns stack.

- Decide what comes first when only one thing fits.
- Side panels become a bottom bar or a sheet. Tables become rows with the key value large.
- Controls people use often are at least 44px, within reach of the thumb.
- Hover does not exist. Anything it revealed needs another way in.

## Words

- The headline says what people can do here that they could not do before, in words they would use.
- Buttons name the result: "Export video", "See today's tides".
- Errors say what happened and what to do next.
- Empty screens show what will be here and offer the one action that starts it.
- Test each sentence: if a competitor could paste it on their page, replace it with something only this product can say.
- Follow the language and tone the user's product already has.
