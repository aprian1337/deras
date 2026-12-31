#!/usr/bin/env node
// Renders a 3D object you describe in code to a picture with a transparent background.
//
//   node render-object.mjs object.mjs --out assets/object.webp [--width 1200] [--turn 30] [--tilt 18] [--sheet]
//
// The module's default export gets { THREE, make, load, options } and returns a THREE.Object3D. See assets/object.example.mjs.
// --frame 40 makes 40 of the object's units fill the picture and skips the cutting, so that several objects or states keep
// their relative size and place. --set seat=#0a5,open=1 is passed to the module as `options`.
// --sheet also writes six angles in one picture, to choose from. Needs three: npm i -D three
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { launchBrowser, parseArgs } from "./browser.mjs";

const { options, positional } = parseArgs(process.argv.slice(2), {
  values: ["out", "width", "height", "turn", "tilt", "lens", "quality", "frame", "set"],
  flags: ["sheet", "no-shadow"],
});
const [source] = positional;
if (!source || !existsSync(source)) {
  console.error("Usage: node render-object.mjs <object.mjs> [--out picture.webp] [--width 1200] [--height 1200] [--turn 30] [--tilt 18] [--lens 28] [--frame units] [--set name=value,name=value] [--sheet] [--no-shadow]");
  process.exit(2);
}

function findThree() {
  for (const base of [path.join(process.cwd(), "package.json"), path.resolve(source), import.meta.url]) {
    try {
      return path.resolve(path.dirname(createRequire(base).resolve("three")), "..");
    } catch {
      // Try the next place.
    }
  }
  console.error("three is not installed. Run `npm i -D three` in the project. It is only used to make the picture.");
  process.exit(2);
}
const three = findThree();
const sourceDir = path.dirname(path.resolve(source));
const settings = {
  width: Number(options.width ?? 1200),
  height: Number(options.height ?? options.width ?? 1200), // The largest size. The picture is cut to the object.
  turn: Number(options.turn ?? 30),
  tilt: Number(options.tilt ?? 18),
  lens: Number(options.lens ?? 28),
  quality: Number(options.quality ?? 0.9),
  shadow: !options["no-shadow"],
  frame: options.frame === undefined ? 0 : Number(options.frame),
  set: Object.fromEntries((options.set ?? "").split(",").filter(Boolean).map((pair) => [pair.split("=")[0].trim(), pair.split("=").slice(1).join("=").trim()])),
};
if (!(settings.frame >= 0)) {
  console.error("--frame must be a number: how many of the object's units fill the picture");
  process.exit(2);
}

const HTML = `<!doctype html><script type="importmap">{"imports":{"three":"/three/build/three.module.js","three/addons/":"/three/examples/jsm/"}}</script>`;

/** Runs in the page. */
async function setUp({ module, settings }) {
  const THREE = await import("three");
  const { RoundedBoxGeometry } = await import("three/addons/geometries/RoundedBoxGeometry.js");
  const smooth = { curveSegments: 96 };
  const physical = (color, extra) => new THREE.MeshPhysicalMaterial({ color, ...extra });

  // Finishes and forms that come up again and again, so that object files stay short.
  const make = {
    rubber: (color, extra) => physical(color, { roughness: 0.62, sheen: 0.4, sheenRoughness: 0.6, ...extra }),
    plastic: (color, extra) => physical(color, { roughness: 0.32, clearcoat: 0.35, clearcoatRoughness: 0.3, ...extra }),
    paint: (color, extra) => physical(color, { roughness: 0.42, clearcoat: 0.8, clearcoatRoughness: 0.18, ...extra }),
    ceramic: (color, extra) => physical(color, { roughness: 0.22, clearcoat: 0.6, clearcoatRoughness: 0.1, ...extra }),
    metal: (color = "#c9ccd1", extra) => physical(color, { metalness: 1, roughness: 0.26, ...extra }),
    matte: (color, extra) => physical(color, { roughness: 0.9, ...extra }),
    glass: (color = "#ffffff", extra) => physical(color, { roughness: 0.05, transparent: true, opacity: 0.32, clearcoat: 1, ...extra }),
    /** A turned form from [radius, height] points, bottom to top: cups, plates, bottles, wheels, knobs. */
    turned: (points, material, segments = 160) => {
      material.side = THREE.DoubleSide;
      return new THREE.Mesh(new THREE.LatheGeometry(points.map(([r, y]) => new THREE.Vector2(r, y)), segments), material);
    },
    /** Rounds a run of [radius, height] points for `turned`: [...make.curve([[2, 0], [3, 1], [3, 4]]), [2.9, 4.1]]. */
    curve: (points, steps = 40) => new THREE.SplineCurve(points.map(([x, y]) => new THREE.Vector2(x, y))).getPoints(steps).map((p) => [Math.max(0, p.x), p.y]),
    box: (w, h, d, radius, material) => new THREE.Mesh(new RoundedBoxGeometry(w, h, d, 8, radius), material),
    /** A bent rod through [x, y, z] points: handles, cables, wires. */
    tube: (points, radius, material, closed = false) =>
      new THREE.Mesh(new THREE.TubeGeometry(new THREE.CatmullRomCurve3(points.map((p) => new THREE.Vector3(...p)), closed), 200, radius, 40, closed), material),
    /** A flat drawing pushed into depth. `draw` gets a THREE.Shape. */
    cut: (draw, depth, bevel, material) => {
      const shape = new THREE.Shape();
      draw(shape);
      return new THREE.Mesh(new THREE.ExtrudeGeometry(shape, { depth, bevelEnabled: bevel > 0, bevelSize: bevel, bevelThickness: bevel, bevelSegments: 8, ...smooth }), material);
    },
    /** A flat label. `paint` draws on a 2D canvas: (context, width, height). */
    label: (w, h, paint, pixels = 1024) => {
      const canvas = Object.assign(document.createElement("canvas"), { width: pixels, height: Math.round((pixels * h) / w) });
      paint(canvas.getContext("2d"), canvas.width, canvas.height);
      const map = new THREE.CanvasTexture(canvas);
      map.colorSpace = THREE.SRGBColorSpace;
      map.anisotropy = 16;
      const label = new THREE.Mesh(new THREE.PlaneGeometry(w, h), new THREE.MeshPhysicalMaterial({ map, transparent: true, roughness: 0.6, polygonOffset: true, polygonOffsetFactor: -2 }));
      label.name = "label"; // Print has no thickness, so it throws no shadow.
      return label;
    },
  };

  const { default: build } = await import(module);
  const object = await build({ THREE, make, load: (name) => import(`three/addons/${name}`), options: settings.set });
  object.traverse((part) => {
    if (part.isMesh) [part.castShadow, part.receiveShadow] = [part.name !== "label", true];
  });

  const renderer = new THREE.WebGLRenderer({ antialias: true, alpha: true, preserveDrawingBuffer: true });
  renderer.toneMapping = THREE.NeutralToneMapping; // Keeps the colors you asked for.
  renderer.shadowMap.enabled = true;
  renderer.shadowMap.type = THREE.VSMShadowMap;

  // A photo studio: dim room, one large soft light above, a long strip on each side.
  const studio = new THREE.Scene();
  studio.background = new THREE.Color(0.32, 0.32, 0.33);
  const panel = (w, h, at, power) => {
    const light = new THREE.Mesh(new THREE.PlaneGeometry(w, h), new THREE.MeshBasicMaterial({ color: new THREE.Color(power, power, power), side: THREE.DoubleSide }));
    light.position.set(...at);
    light.lookAt(0, 0, 0);
    studio.add(light);
  };
  panel(7, 7, [0, 8, 2], 5);
  panel(2, 8, [-8, 2, 3], 7);
  panel(1.4, 8, [8, 1, -2], 5);
  const scene = new THREE.Scene();
  scene.environment = new THREE.PMREMGenerator(renderer).fromScene(studio, 0.02).texture;
  scene.environmentIntensity = 0.85;

  // Any size of object works: it is scaled to one unit and stood on the floor.
  const bounds = new THREE.Box3().setFromObject(object);
  const size = bounds.getSize(new THREE.Vector3());
  const middle = bounds.getCenter(new THREE.Vector3());
  const holder = new THREE.Group();
  holder.add(object);
  object.position.sub(new THREE.Vector3(middle.x, bounds.min.y, middle.z));
  const unit = settings.frame || Math.max(size.x, size.y, size.z);
  holder.scale.setScalar(1 / unit);
  scene.add(holder);
  const height = settings.frame ? 1 : size.y / unit;

  // Six lamps close together act as one large lamp, so shadows get softer the further they fall.
  for (let i = 0; i < 6; i++) {
    const around = (i / 6) * Math.PI * 2;
    const lamp = new THREE.DirectionalLight("#fff6ea", 0.4);
    lamp.position.set(-1.2 + Math.cos(around) * 0.55, 3.4, 1.4 + Math.sin(around) * 0.55);
    lamp.castShadow = true;
    lamp.shadow.mapSize.set(1536, 1536);
    Object.assign(lamp.shadow.camera, { left: -2, right: 2, top: 2, bottom: -2, near: 0.5, far: 7 });
    Object.assign(lamp.shadow, { radius: 6, blurSamples: 16, bias: -0.0004, normalBias: 0.01 });
    scene.add(lamp);
  }
  const floor = new THREE.Mesh(new THREE.PlaneGeometry(8, 8), new THREE.ShadowMaterial({ opacity: 0.3 }));
  floor.rotation.x = -Math.PI / 2;
  floor.receiveShadow = true;
  floor.visible = settings.shadow;
  scene.add(floor);

  const corners = [];
  const box = settings.frame ? new THREE.Box3(new THREE.Vector3(-0.5, 0, -0.5), new THREE.Vector3(0.5, 1, 0.5)) : new THREE.Box3().setFromObject(holder);
  for (const x of [box.min.x, box.max.x]) for (const y of [box.min.y, box.max.y]) for (const z of [box.min.z, box.max.z]) corners.push(new THREE.Vector3(x, y, z));

  window.__shoot = ({ width, height: tall, turn, tilt, lens, type, quality }) => {
    const camera = new THREE.PerspectiveCamera(lens, width / tall, 0.05, 60);
    const target = new THREE.Vector3(0, height / 2, 0);
    const [a, b] = [(turn * Math.PI) / 180, (tilt * Math.PI) / 180];
    const direction = new THREE.Vector3(Math.sin(a) * Math.cos(b), Math.sin(b), Math.cos(a) * Math.cos(b));
    // Step back until the whole object is inside the frame, with room for the shadow. The margin is cut away below.
    for (let far = 1; far < 30; far *= 1.03) {
      camera.position.copy(target).addScaledVector(direction, far);
      camera.lookAt(target);
      camera.updateMatrixWorld();
      if (corners.every((c) => { const p = c.clone().project(camera); return Math.abs(p.x) < 0.7 && Math.abs(p.y) < 0.7 && p.z < 1; })) break;
    }
    renderer.setPixelRatio(1);
    renderer.setSize(width * 2, tall * 2, false);
    renderer.render(scene, camera);
    // Cut away the empty margin, so that the picture sits where the page puts it.
    const probe = Object.assign(document.createElement("canvas"), { width, height: tall });
    const pixels = probe.getContext("2d", { willReadFrequently: true });
    pixels.drawImage(renderer.domElement, 0, 0, width, tall);
    const { data } = pixels.getImageData(0, 0, width, tall);
    let [left, top, right, bottom] = [width, tall, 0, 0];
    for (let y = 0; y < tall; y++) for (let x = 0; x < width; x++) if (data[(y * width + x) * 4 + 3] > 2) {
      left = Math.min(left, x); right = Math.max(right, x + 1);
      top = Math.min(top, y); bottom = Math.max(bottom, y + 1);
    }
    if (right <= left) throw new Error("the picture is empty: the object has no visible parts");
    if (settings.frame) {
      window.__used = [left, top, right, bottom].map((v, i) => Math.round((100 * v) / (i % 2 ? tall : width)));
      [left, top, right, bottom] = [0, 0, width, tall];
    }
    const scale = Math.min(width / (right - left), tall / (bottom - top));
    const canvas = Object.assign(document.createElement("canvas"), { width: Math.round((right - left) * scale), height: Math.round((bottom - top) * scale) });
    const context = canvas.getContext("2d");
    context.imageSmoothingQuality = "high";
    context.drawImage(renderer.domElement, left * 2, top * 2, (right - left) * 2, (bottom - top) * 2, 0, 0, canvas.width, canvas.height);
    return canvas.toDataURL(type, quality);
  };
}

const TYPES = { ".js": "text/javascript", ".mjs": "text/javascript", ".json": "application/json", ".html": "text/html", ".png": "image/png", ".jpg": "image/jpeg", ".webp": "image/webp", ".svg": "image/svg+xml" };
const browser = await launchBrowser();
const page = await browser.newPage();
const errors = [];
page.on("pageerror", (error) => errors.push(error.message));
await page.route("http://studio.local/**", (route) => {
  const pathname = decodeURIComponent(new URL(route.request().url()).pathname);
  if (pathname === "/") return route.fulfill({ contentType: "text/html", body: HTML });
  const [root, rest] = pathname.startsWith("/three/") ? [three, pathname.slice(7)] : [sourceDir, pathname.slice(8)];
  const file = path.resolve(root, rest);
  if (!file.startsWith(root + path.sep) || !existsSync(file)) return route.fulfill({ status: 404, body: "" });
  return route.fulfill({ contentType: TYPES[path.extname(file)] ?? "application/octet-stream", body: readFileSync(file) });
});

const save = (dataUrl, file) => {
  mkdirSync(path.dirname(path.resolve(file)), { recursive: true });
  const bytes = Buffer.from(dataUrl.split(",")[1], "base64");
  writeFileSync(file, bytes);
  console.log(`${file}  ${Math.round(bytes.length / 1024)} KB`);
};

try {
  await page.goto("http://studio.local/");
  await page.evaluate(setUp, { module: `/object/${path.basename(source)}`, settings });
  const out = options.out ?? `${path.basename(source).replace(/\.[^.]+$/, "")}.webp`;
  const type = /\.png$/i.test(out) ? "image/png" : "image/webp";
  save(await page.evaluate((s) => window.__shoot(s), { ...settings, type }), out);
  if (settings.frame) {
    const [left, top, right, bottom] = await page.evaluate(() => window.__used);
    console.log(`The object covers ${left}% to ${right}% across and ${top}% to ${bottom}% down. Cut every picture of the set to the same box.`);
  }
  if (options.sheet) {
    const angles = [[0, 8], [30, 18], [60, 18], [-35, 28], [20, 50], [0, 89]];
    const sheet = await page.evaluate(async ({ angles, settings }) => {
      const cell = 480;
      const canvas = Object.assign(document.createElement("canvas"), { width: cell * 3, height: cell * 2 + 60 });
      const context = canvas.getContext("2d");
      context.fillStyle = "#e9eaec";
      context.fillRect(0, 0, canvas.width, canvas.height);
      context.fillStyle = "#222";
      context.font = "18px sans-serif";
      for (const [i, [turn, tilt]] of angles.entries()) {
        const image = new Image();
        image.src = window.__shoot({ ...settings, width: cell, height: cell, turn, tilt, type: "image/png" });
        await image.decode();
        const [x, y] = [(i % 3) * cell, Math.floor(i / 3) * (cell + 30)];
        const fit = (cell - 40) / cell;
        context.drawImage(image, x + (cell - image.width * fit) / 2, y + (cell - image.height * fit) / 2, image.width * fit, image.height * fit);
        context.fillText(`--turn ${turn} --tilt ${tilt}`, x + 14, y + cell + 20);
      }
      return canvas.toDataURL("image/png");
    }, { angles, settings });
    save(sheet, out.replace(/\.[^.]+$/, "") + "-angles.png");
  }
} catch (error) {
  console.error(`Could not render ${source}: ${[...errors, error.message.split("\n")[0]].join("; ")}`);
  process.exitCode = 1;
} finally {
  await browser.close();
}
