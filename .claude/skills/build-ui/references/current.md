# Looking current

People compare your page with the apps they opened this morning. "Current" is not in your memory, because your memory is a year or more old and leans to what was common before that. So look it up.

## Find out what is current

When the user has no preference, do this before you choose a direction:

1. Search with this year in the query: products of this kind launched or redesigned this year, this year's Apple Design Awards, platform design news (Apple, Material, Microsoft), and what the best three products in this trade look like now.
2. Open or read at least three recent ones and note what they share: materials, type, density, color, motion, how the main task starts.
3. Keep what helps this product's task and subject. One or two current ingredients done well look fresh; five look like a trend list.
4. Write the year and the source beside each in `DESIGN.md`. If you could not look, say so, and use the ingredients below.

## Ingredients that were current at the end of 2026

These will age. Prefer what you found.

| Ingredient | Works when | Fails when |
| --- | --- | --- |
| **Glass** for bars, buttons and small panels that float | Something worth seeing moves or lies behind it: a photo, a map, a sky, scrolling content, a rich gradient | What is behind it is so even that nobody can tell it is glass |
| **A living, full-screen subject** behind the interface: real sky, map, terrain, video, 3D | It is the subject and carries information | It is wallpaper |
| **Gradients as light**: large fields of color, often with grain and glass on top | The colors suit the mood, and lightness changes with hue | Equal pastel blobs sit in the corners |
| **Real depth and light**: glossy or soft 3D objects, reflections, soft shadows | One object, tied to the product | Every icon is a puffy toy |
| **Large calm sans type**, wide or variable, with tight tracking | The words are short and say something | Every section shouts |
| **Dark by subject**: night, film, music, code | The content glows on it | It is dark to look technical |
| **Motion that carries state**: panels that grow from the button pressed, numbers that roll, shared elements between views | It shows where things went | It delays reading |
| **Hand-made touch**: drawing, texture, grain, imperfect edges | The brand is a person or a craft | It covers a bank form |

## Glass, done well

- It belongs to the layer that floats: navigation, a player bar, a time control, a small info panel. Text to be read and long lists stay on solid ground. Apple gives the same rule for its own glass: use it for controls and navigation, sparingly, and not in the content layer ([Materials](https://developer.apple.com/design/human-interface-guidelines/materials)).
- Never put glass on glass, and keep it to a handful of pieces on screen. Each one costs the phone work.
- Text on it needs full contrast over the brightest and the darkest thing that can pass behind it. Add tint until it does. Thin glass is for icons over pictures; anything with sentences needs a thick one.
- It needs an edge: a hairline highlight on top, a soft shadow below, and slightly more saturation behind it.
- Have a solid version for people who ask for less transparency.

```css
.glass {
  background: color-mix(in srgb, var(--glass-tint) 62%, transparent);
  backdrop-filter: blur(20px) saturate(1.6);
  border: 1px solid rgb(255 255 255 / .18);
  box-shadow: inset 0 1px 0 rgb(255 255 255 / .28), 0 8px 30px rgb(0 0 0 / .22);
}
@media (prefers-reduced-transparency: reduce), (prefers-contrast: more) {
  .glass { background: var(--glass-tint); backdrop-filter: none; }
}
```

## Current is not generic

What makes a page generic is that nobody compared it with anything: the first gradient, the first font, three icon cards. Any of these can be right when it was chosen by looking ([style.md](style.md)). The same glass over tonight's real sky is a good idea. Ask of every current ingredient: what is it doing for this product?
