---
name: make-ui-images
description: Suggest, find or make the pictures a UI needs, so it is not only text and boxes. Finds photos and art with free licenses (CC0, public domain, CC BY) and records the credits, renders 3D objects from code, and draws illustrations. Use when a page or app looks dull, flat, empty or monotone, needs a hero image, photo, illustration, 3D object, icon or texture, or when the user asks for free images or assets, even if they only say "make it more interesting".
license: MIT
compatibility: The scripts need Node 20 or newer and Playwright with Chromium. render-object.mjs also needs the npm package three. find-images.mjs needs network access to Openverse and Wikimedia Commons.
---

# Make UI images

**First, read [no-slop](../no-slop/SKILL.md) and follow it for everything you make and say in this task.**

Type, color and boxes can only carry a screen so far. One good picture of a real thing gives it a subject. This is also where most generated pages go wrong in the other direction: blobs, glowing orbs, a robot hand, smiling people at a laptop. A picture earns its place when it could only belong to this product.

## 1. Suggest before you make

List five objects, places or moments from the product's world, then sketch two or three options in words and say which you would pick. For each: what is in the picture, how it is made, where it goes, and what it does there. If the user is around and the picture will dominate the screen, let them choose. Otherwise choose and tell them.

| The product has | Best source |
| --- | --- |
| Its own output: documents, maps, videos, charts | Show that, live or as a screenshot. Nothing below beats it |
| A physical thing or place people know | A photo, if you can find a good one; a 3D render if you need a certain angle, color or transparent background |
| Objects that stand for data or state: full, empty, done, late | A 3D render or an SVG drawing, one per state |
| History, craft, nature, food, science | Museum and archive art in the public domain |
| Something abstract: security, trust, speed | No picture. Show the feature working |

A set beats a single piece. Four objects rendered with the same light (one per category, plan or empty state) make a product feel designed all the way through.

## 2. Find a free one

```bash
node <this skill>/scripts/find-images.mjs "chalk hands barbell" --shape wide
node <this skill>/scripts/find-images.mjs --take 2,7 --to public/images
```

It searches Openverse and Wikimedia Commons, writes a numbered sheet to look at, and downloads your picks as WebP with a `CREDITS.md`. Search for things ("bread oven"), not moods ("cozy"). Try three or four searches before you settle.

- **CC0 and public domain** need no credit. **CC BY** needs a visible one: author, title and license, in the footer or beside the picture. Leave **SA**, **NC** and **ND** alone unless the user accepts the terms.
- The license covers the photo, not the people, logos or artworks in it. Do not let a recognizable person seem to endorse the product or be its customer.
- Unsplash, Pexels and museum sites are good too, by hand. Note the source and license in the same `CREDITS.md`.
- Reject anything soft, badly lit or with a busy background. No photo is better than a poor one.

If the sites are blocked, say which hosts, and go on to 3.

## 3. Render an object

Describe the object in code and get a lit picture on a transparent background, from any angle, in the page's own colors:

```bash
npm i -D three
node <this skill>/scripts/render-object.mjs cup.mjs --out public/cup.webp --sheet
```

For a single-file page, install `three` and keep the object files in `.ui/build`, so nothing extra lands beside the page.

Start from [assets/object.example.mjs](assets/object.example.mjs). `make` has turned forms, boxes, tubes, cut shapes, labels, and finishes such as rubber, paint, ceramic and metal.

- **Choose objects that suit this:** made of turned, boxed, bent or cut parts, such as cups, weights, bottles, tools, tickets, parcels, lamps, coins, keys. People, animals and most food look wrong, so use photos for those. Cloth works when it is folded or crumpled: a ribbon with thickness that snakes back and forth, or a sphere pushed around by noise, with a woven or printed pattern on it. Loose, worn clothing does not. Plants work when you build the leaves from real outlines and vary them.
- **Use real measurements.** Look up the size of the thing and build in centimeters. Proportion is what makes it believable.
- **Never leave an edge sharp.** Real things have a small bevel that catches light, plus one or two details people know them by: a rim, a seam, a printed number, a groove.
- **Two or three finishes per object.** One matte, one that shines. `make.metal` reflects a dim studio and turns dark on a bright page; pass `{ metalness: 0.6 }` for brass and gold.
- **Open the angle sheet and look.** Pick the angle where the outline alone says what it is. If a stranger could not name it, fix the shape before the materials.
- **For a set, or one object in several states,** use the same `--frame` for all, for example `--frame 40` for 40 cm. They then keep their relative size and position, and can be swapped without a jump. The picture keeps its empty margin; the script prints the box the object covers, so you can cut the whole set alike. Pass colors and states with `--set seat=#7fc4b0,open=1`, and read them in the object file as `options`.
- Render at twice the size shown. `--no-shadow` is for objects that float or sit on their own drawn floor.

The renderer is a tool for making a file. Do not ship three.js to visitors for a still picture.

## 4. Draw it

**Skies, weather, water, light, smoke and planets** are better computed than modeled: a canvas or a small shader, drawn from real positions or data where they exist. Stars in their true places for the date tell people something, scattered dots do not. Stop drawing when nothing changes or the canvas is off screen.

SVG suits diagrams, maps, patterns made from the product's world, and objects that must change with data. Use the page's colors, a few flat shapes and one light direction. Ask of each shape what it is; remove those with no answer.

## 5. Put it to work

- **Large and cropped with nerve.** Let it run off an edge or stand in front of its frame. A small centered picture in a card is clip art.
- **Give it a job.** The plate that fills as people check in, the parcel that opens when an order ships. In a tool, the picture should tell people something or mark where they are.
- **Make it belong to the palette.** Taking the dominant color and the ink from the picture is the easy way. Recoloring the picture to suit a palette you prefer works too. Page and picture should look lit by the same lamp.
- **Text over photos** goes on a calm part of the picture, or on a solid block. A dark veil over everything kills the photo you just found.
- One strong picture on a tool's main screen is enough. Use smaller ones of the same set for empty states and categories.
- Set width and height, load what is below the fold lazily, and write `alt` text for what the picture says. Use `alt=""` when it repeats the text beside it.
- In a single-file page, inline it as base64 WebP. Aim for under 150 KB for one picture and about 250 KB for a whole set.

Then look at the screen at 240px wide. The picture should be the first thing you recognize.
