// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// A pillar buoy, the kind that marks a river channel, for render-object.mjs from the
// make-ui-images skill (site/README.md). Units are centimetres, from a common 1.2 m float
// with a 1.6 m pillar. On the site it marks where the work is: the committed offset in the
// hero, and the current milestone on the roadmap.
export default function build({ THREE, make, options }) {
  const buoy = new THREE.Group();
  const orange = make.paint(options.body ?? '#f26b21');
  const white = make.paint('#f4f1ea');
  const dark = make.rubber('#1c2a3a');
  const steel = make.metal('#9aa3ad', { roughness: 0.4 });

  // The float: a wide, shallow bell, with a rubber fender round its widest part.
  const float = make.turned(
    [[0, 0], [38, 0], ...make.curve([[40, 2], [56, 14], [60, 26], [58, 40], [46, 50]]), [20, 52], [0, 52]],
    orange,
  );
  const fender = make.tube(
    Array.from({ length: 65 }, (_, i) => {
      const a = (i / 64) * Math.PI * 2;
      return [Math.cos(a) * 61, 26, Math.sin(a) * 61];
    }),
    4.5,
    dark,
    true,
  );

  // The pillar: a tapering tube with two white reflective bands.
  const pillar = make.turned([[16, 50], [16, 52], [12, 200], [13, 202], [13, 206], [0, 206]], orange);
  const band = (y) => make.turned([[0, y], [16.5 - (y - 52) * 0.027, y], [16.5 - (y + 18 - 52) * 0.027, y + 18], [0, y + 18]], white);
  const bands = [band(100), band(150)];

  // The number, painted on the float's shoulder.
  const number = make.label(26, 26, (c, w, h) => {
    c.fillStyle = '#ffffff';
    c.font = `700 ${h * 0.8}px sans-serif`;
    c.textAlign = 'center';
    c.textBaseline = 'middle';
    c.fillText(options.number ?? '7', w / 2, h * 0.54);
  });
  number.position.set(0, 43, 57.2);
  number.rotation.x = -0.62;

  // The light on top, in its cage of four bars.
  const lamp = make.turned([[0, 206], [7, 206], ...make.curve([[8, 210], [8.5, 220], [7, 228]]), [0, 229]], make.plastic('#ffb347', { roughness: 0.15, transmission: 0.2 }));
  const cap = make.turned([[0, 229], [9, 229], [9, 232], [0, 234]], dark);
  const cage = [0, 1, 2, 3].map((k) => {
    const a = (k / 4) * Math.PI * 2 + Math.PI / 4;
    const x = Math.cos(a) * 11;
    const z = Math.sin(a) * 11;
    return make.tube([[x, 205, z], [x * 1.08, 218, z * 1.08], [x, 231, z]], 0.9, steel);
  });

  // Lifting lugs on the float.
  const lugs = [0, 1, 2].map((k) => {
    const a = (k / 3) * Math.PI * 2;
    const lug = make.box(6, 9, 2.4, 1, steel);
    lug.position.set(Math.cos(a) * 34, 53, Math.sin(a) * 34);
    lug.rotation.y = -a;
    return lug;
  });

  buoy.add(float, fender, pillar, ...bands, number, lamp, cap, ...cage, ...lugs);
  // A buoy in a current leans a little downstream.
  buoy.rotation.z = -0.12;
  return buoy;
}
