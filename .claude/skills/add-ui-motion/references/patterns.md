# Motion patterns

Take the mechanism and change the numbers to match your references.

- [Base](#base)
- [Headline that gains weight](#headline-that-gains-weight)
- [Play only on screen](#play-only-on-screen)
- [Pinned steps](#pinned-steps)
- [Moving wall](#moving-wall)
- [Scroll-linked entrance](#scroll-linked-entrance)
- [Figure that notices the pointer](#figure-that-notices-the-pointer)
- [Open to natural height](#open-to-natural-height)
- [One thing becomes another](#one-thing-becomes-another)

## Base

```css
:root {
  --ease: cubic-bezier(0.22, 1, 0.36, 1);
  --pop: cubic-bezier(0.34, 1.56, 0.64, 1);
}

@media (prefers-reduced-motion: reduce) {
  *, *::before, *::after {
    animation-duration: 0.01ms !important;
    animation-iteration-count: 1 !important;
    transition-duration: 0.01ms !important;
  }
}
```

This only covers CSS. Scripts must ask too: `matchMedia("(prefers-reduced-motion: reduce)").matches`.

## Headline that gains weight

Needs a variable font. Letters arrive thin and settle at full weight, once. Good for one to four words.

```css
.letter {
  display: inline-block;
  animation: gain-weight 900ms var(--ease) both;
  animation-delay: calc(var(--i) * 45ms);
}
@keyframes gain-weight {
  from { font-weight: 250; transform: translateY(0.14em); opacity: 0; }
}
```

Screen readers would spell out split letters, so put the real sentence in `aria-label` on the heading and `aria-hidden="true"` on the letters. Keep each word in one `white-space: nowrap` span so it cannot break in the middle.

## Play only on screen

```js
const still = matchMedia("(prefers-reduced-motion: reduce)").matches;
const observer = new IntersectionObserver((entries) => {
  for (const { target, isIntersecting } of entries) {
    if (isIntersecting) target.play().catch(() => {}); // Low-power mode may refuse; the poster stays.
    else target.pause();
  }
});
if (!still) document.querySelectorAll("video[data-clip]").forEach((v) => observer.observe(v));
```

## Pinned steps

The text scrolls while the picture beside it stays and changes. It works because the reader sets the pace.

```css
.steps { display: grid; grid-template-columns: 1fr 1.1fr; gap: 72px; }
.step { min-height: 78vh; display: grid; align-content: center; }
.stage { position: sticky; top: 14vh; height: 72vh; transition: background-color 520ms var(--ease); }
.view { position: absolute; inset: 0; opacity: 0; transition: opacity 320ms var(--ease); }
.view[data-active] { opacity: 1; }
```

```js
const steps = [...document.querySelectorAll(".step")];
const views = [...document.querySelectorAll(".view")];
// A line across the middle of the screen: the step that crosses it is the active one.
const line = new IntersectionObserver((entries) => {
  const hit = entries.find((e) => e.isIntersecting);
  if (!hit) return;
  views.forEach((v, i) => v.toggleAttribute("data-active", i === steps.indexOf(hit.target)));
}, { rootMargin: "-50% 0px -50% 0px" });
steps.forEach((s) => line.observe(s));
```

On a phone, drop the pinning and put each picture under its own text.

## Moving wall

```css
.wall { overflow: hidden; }
.track { display: flex; gap: 20px; width: max-content; animation: drift 64s linear infinite; }
.wall:hover .track, .wall[data-paused] .track { animation-play-state: paused; }
@keyframes drift { to { transform: translateX(calc(-50% - 10px)); } }
```

Render the row twice for a seamless loop; the 10px is half the gap. Hide the copy from screen readers and add a pause button. Slow is better: a visitor should be able to look at one item.

## Scroll-linked entrance

Runs off the main thread, with no script. Browsers without support show the finished state.

```css
@supports (animation-timeline: view()) {
  @media (prefers-reduced-motion: no-preference) {
    .shot {
      animation: rise linear both;
      animation-timeline: view();
      animation-range: entry 0% cover 40%;
    }
    @keyframes rise { from { transform: perspective(1400px) rotateX(16deg) scale(0.88); } }
  }
}
```

Use it on one large picture, not on every block.

## Figure that notices the pointer

```js
const figure = document.querySelector(".figure");
if (matchMedia("(hover: hover) and (prefers-reduced-motion: no-preference)").matches) {
  let frame = 0;
  addEventListener("pointermove", (event) => {
    cancelAnimationFrame(frame);
    frame = requestAnimationFrame(() => {
      const box = figure.getBoundingClientRect();
      const x = event.clientX - (box.left + box.width / 2);
      const y = event.clientY - (box.top + box.height / 3);
      const far = Math.hypot(x, y) || 1;
      const reach = Math.min(far / 60, 4); // At most 4 units, so the eyes stay in the face.
      figure.style.setProperty("--look-x", `${(x / far) * reach}px`);
      figure.style.setProperty("--look-y", `${(y / far) * reach}px`);
    });
  }, { passive: true });
}
```

```css
.pupil { transform: translate(var(--look-x, 0), var(--look-y, 0)); transition: transform 160ms ease-out; }
```

## Open to natural height

```css
.panel { display: grid; grid-template-rows: 0fr; transition: grid-template-rows 240ms var(--ease); }
.panel[data-open] { grid-template-rows: 1fr; }
.panel > div { overflow: hidden; min-height: 0; }
```

Set `inert` on the closed content so the keyboard skips it.

## One thing becomes another

A picture in a list grows into the detail page.

```js
function change(update) {
  if (!document.startViewTransition || matchMedia("(prefers-reduced-motion: reduce)").matches) return update();
  document.startViewTransition(update);
}
```

```css
.cover[data-picked] { view-transition-name: cover; }
::view-transition-group(cover) { animation-duration: 320ms; animation-timing-function: var(--ease); }
```

Only one element at a time may carry the name.
