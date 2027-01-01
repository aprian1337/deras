# Pictures, icons and type

For photos, 3D objects and illustrations, start with the `make-ui-images` skill: it has scripts that search, render and record credits. This page lists more places to look.

The best picture is the product's own output. Use the sources below for what the product cannot make. Licenses change and single items can differ, so open the license page of what you download and record it in the project.

| Need | Source | License to confirm |
| --- | --- | --- |
| Photos | Unsplash, Pexels | Own free licenses. No attribution needed, no reselling as is |
| Photos of space, earth, science | NASA image library | Mostly free of copyright. No NASA logo, no implied endorsement |
| Art, objects, old prints | The Met Open Access, Rijksmuseum, Smithsonian Open Access | CC0 on marked items |
| Anything, by license | Openverse, Wikimedia Commons | Differs per item |
| 3D, textures, skies | Poly Haven, ambientCG | CC0 |
| Icons | Phosphor, Lucide, Tabler | MIT or ISC |
| Fonts | Google Fonts, Fontshare, Fontsource packages, Velvetyne, The League of Moveable Type, or any foundry | Mostly OFL. Fontshare has its own. Elsewhere, check that web use is allowed |

## Use them well

- Choose for one shared look: same light, distance and color temperature. Five good photos from five worlds look like stock.
- Crop hard, toward the detail that carries the point.
- People should look like the product's real audience and be doing the thing.
- Logos, favicons, app icons and icon sets have their own skill: `make-brand`.
- One icon set, one weight, sized to the text beside it. If a word is clearer, use the word.
- Draw simple figures and diagrams as SVG when they explain something. Do not fill gaps with blobs, orbs or abstract 3D.
- Save photos as AVIF or WebP at the size shown (twice that for sharp screens), with width and height set, and load the ones below the fold lazily.
- If the network blocks font or photo sites, the `@fontsource-variable/*` packages on npm usually still work. For pictures, render an object with `make-ui-images` before settling for none.
- `npm install` removes packages that `package.json` does not list, and in a folder without a `package.json` it installs into the one above. Give a scratch folder its own.
- For a single-file page, inline fonts as base64 WOFF2 (only the subsets you use) and pictures as SVG or small WebP.
- Download files into the project. Do not link to someone else's server.
- Never use another company's logo, screenshot or illustration as decoration.
