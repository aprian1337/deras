// An object for render-object.mjs: a stoneware cup of coffee on its saucer.
// Units are whatever you like; the picture is framed to fit. Build from real proportions.
export default function build({ THREE, make, options }) {
  const cup = new THREE.Group();
  const glaze = make.ceramic(options.glaze ?? "#d9532c"); // --set glaze=#2f6f5a
  const inside = make.ceramic("#f4e9d8");

  // [radius, height] from the bottom up. Points make corners; make.curve rounds a run of them.
  const wall = make.turned([[0, 0.3], [1.9, 0.3], ...make.curve([[2, 0.36], [2.75, 1.2], [3.2, 2.5], [3.4, 4.2], [3.45, 4.9]])], glaze);
  const lip = make.turned([[3.45, 4.9], [3.42, 5.02], [3.32, 5.02], [3.26, 4.9], [3.24, 4.2], [3.0, 2.6]], inside);
  const coffee = make.turned([[0, 4.25], [3.2, 4.25]], make.plastic("#2a130a", { roughness: 0.12 }));
  const handle = make.tube([[3.2, 4.1, 0], [4.6, 4.2, 0], [5.0, 3.0, 0], [4.2, 1.8, 0], [2.75, 1.6, 0]], 0.34, glaze);

  const saucer = make.turned([[0, 0], [2.6, 0], [2.8, 0.1], [5.4, 0.62], [5.7, 0.78], [5.62, 0.9], [5.3, 0.82], [2.6, 0.32], [0, 0.3]], inside);
  cup.add(wall, lip, coffee, handle, saucer);
  cup.rotation.y = -0.5;
  return cup;
}
