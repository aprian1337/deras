// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// Three clear rain gauges on one aluminium tray: the three partitions of a stream.
// Each gauge is the common 10 cm plastic gauge (10.2 cm across, about 36 cm tall), in cm.
// An orange ring on each scale marks the level that is committed; water above it is still on its way.
// The water is dyed blue, as in a demonstration gauge, so the level reads from across a room.
// Rendered with ui-skills' make-ui-images/scripts/render-object.mjs; see site/README.md.
export default function build({ THREE, make }) {
  const all = new THREE.Group();
  const black = make.plastic("#1d1e20", { roughness: 0.38 });
  const orange = make.paint("#e8590c");
  const alu = make.metal("#c4c7cb", { roughness: 0.42 });
  const R = 5.1, H = 30, GAP = 13.4;

  function gauge(fill, committed, name) {
    const g = new THREE.Group();
    const glass = make.glass("#eef3f6", { opacity: 0.24, roughness: 0.04 });
    const water = make.glass("#2f86c2", { opacity: 0.7, roughness: 0.02 });
    g.add(make.turned([[0, 0], [R + 0.45, 0], [R + 0.6, 0.15], [R + 0.6, 2.8], [R + 0.45, 3.0], [R + 0.5, 3.15], [R + 0.5, 4.2], [R + 0.05, 4.35], [0, 4.35]], black));
    g.add(make.turned([[R, 4.2], [R, H + 4]], glass));
    g.add(make.turned([[R - 0.18, 4.3], [R - 0.18, H + 4]], glass));
    const level = 4.4 + H * fill;
    g.add(make.turned([[0, 4.36], [R - 0.2, 4.36], [R - 0.2, level + 0.25], ...make.curve([[R - 0.3, level + 0.12], [R - 1.2, level], [0, level]])], water));
    g.add(make.turned([[R - 0.25, H + 3.4], [R + 0.35, H + 3.6], [R + 0.45, H + 5.6], [R + 0.3, H + 5.85], [R + 0.1, H + 5.7], ...make.curve([[R - 0.05, H + 5.5], [2.5, H + 4.6], [0.6, H + 3.2]]), [0.45, H + 2.6], [0.2, H + 2.6]], black));
    const scale = make.label(2.6, H - 1.6, (c, w, h) => {
      c.fillStyle = "#1d1e20";
      for (let i = 0; i <= 60; i++) {
        const y = h - (i / 60) * h;
        const long = i % 5 === 0;
        c.fillRect(0, y - 2, long ? w * 0.5 : w * 0.28, 4);
        if (long && i > 0 && i < 60) {
          c.font = `600 ${Math.round(w * 0.22)}px sans-serif`;
          c.fillText(String(i * 2), w * 0.56, y + w * 0.08);
        }
      }
    }, 512);
    scale.position.set(-0.4, 4.4 + (H - 1.6) / 2 + 0.6, R + 0.02);
    g.add(scale);
    // The orange ring: a short band around the tube.
    const at = 4.4 + H * committed;
    g.add(make.turned([[R + 0.02, at - 0.5], [R + 0.35, at - 0.45], [R + 0.4, at], [R + 0.35, at + 0.45], [R + 0.02, at + 0.5]], orange));
    // Name on the base.
    const tag = make.label(3.4, 1.1, (c, w, h) => {
      c.fillStyle = "#e9eaec";
      c.font = `500 ${Math.round(h * 0.72)}px sans-serif`;
      c.textAlign = "center";
      c.fillText(name, w / 2, h * 0.78);
    }, 512);
    tag.position.set(0, 1.6, R + 0.62);
    g.add(tag);
    return g;
  }

  const levels = [[0.74, 0.66, "p0"], [0.46, 0.41, "p1"], [0.6, 0.6, "p2"]];
  levels.forEach(([fill, committed, name], i) => {
    const g = gauge(fill, committed, name);
    g.position.x = (i - 1) * GAP;
    g.position.y = 1.2;
    all.add(g);
  });
  all.add(make.box(GAP * 3 + 1.5, 1.2, 15, 0.35, alu).translateY(0.6));
  return all;
}
