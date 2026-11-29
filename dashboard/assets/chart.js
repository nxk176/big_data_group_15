// The SVG, the fairway hit areas and the label anchors use the same Mercator frame.
const radians = Math.PI / 180;
const earthRadiusMetres = 6371008.8;
const clamp = (value, min, max) => Math.min(max, Math.max(min, value));
const mercatorY = (latitude) => Math.asinh(Math.tan(latitude * radians));

function inside(box, width, height) {
  return box.left >= 1 && box.right < width && box.top >= 1 && box.bottom < height;
}

function overlaps(a, b) {
  return a.left < b.right && a.right > b.left && a.top < b.bottom && a.bottom > b.top;
}

export function mountChart(section, geometry, samples) {
  const map = section.querySelector("#harbor-map");
  const vector = map.querySelector(".hs-vectors");
  const marker = map.querySelector(".hs-marker");
  const popup = map.querySelector(".hs-pop");
  const brush = map.querySelector(".hs-brush");
  const scan = section.querySelector(".hs-scan");
  const northLabel = map.querySelector(".hs-north");
  const ruler = map.querySelector(".hs-ruler");
  const names = map.querySelector(".hs-placenames");
  const zoomIn = section.querySelector('[data-zoom="in"]');
  const zoomOut = section.querySelector('[data-zoom="out"]');
  const probe = document.createElement("canvas").getContext("2d");
  const water = new Path2D(map.querySelector("#water-geometry").getAttribute("d"));
  const areas = geometry.areas.map(([name, path]) => ({ name, path: new Path2D(path) }));
  const [west, south, east, north] = geometry.bounds;
  const top = mercatorY(north);
  const bottom = mercatorY(south);
  const coarsePointer = matchMedia("(pointer: coarse)");
  const camera = { x: 0.5, y: 0.5, zoom: 1 };
  let sampleIndex = 0;
  let pinned = false;
  let drag = null;
  let redraw = 0;

  // World coordinates run from 0 to 1 across the entire chart.
  function atScreen(u, v) {
    return { x: camera.x + (u - 0.5) / camera.zoom, y: camera.y + (v - 0.5) / camera.zoom };
  }

  function onScreen(x, y) {
    return { u: (x - camera.x) * camera.zoom + 0.5, v: (y - camera.y) * camera.zoom + 0.5 };
  }

  function waterName(x, y) {
    const px = x * geometry.width;
    const py = y * geometry.height;
    return areas.find((area) => probe.isPointInPath(area.path, px, py, "evenodd"))?.name;
  }

  const positions = samples.map((sample) => {
    const x = (sample.lon - west) / (east - west);
    const y = (mercatorY(sample.lat) - top) / (bottom - top);
    return { x, y, area: waterName(x, y) };
  });
  const signalAreas = new Set(positions.map((position) => position.area));
  const labels = geometry.labels
    .map(([name, kind, minZoom, rank, x, y]) => {
      const node = document.createElement("span");
      node.className = "hs-cartotext";
      node.dataset.kind = kind;
      node.textContent = name;
      node.hidden = true;
      names.append(node);
      const signalArea = signalAreas.has(name) ? areas.find((area) => area.name === name) : null;
      return { name, kind, minZoom, rank, x: x / geometry.width, y: y / geometry.height, node, signalArea };
    })
    .sort((a, b) => Number(Boolean(b.signalArea)) - Number(Boolean(a.signalArea)) || a.rank - b.rank);

  function positionMarker(width, height) {
    const position = positions[sampleIndex];
    const { u, v } = onScreen(position.x, position.y);
    const x = u * width,
      y = v * height;
    marker.hidden = u < 0 || u > 1 || v < 0 || v > 1;
    map.style.setProperty("--sx", u * 100 + "%");
    map.style.setProperty("--sy", v * 100 + "%");
    map.dataset.badgeLeft = String(x > width - 110);
    marker.setAttribute("aria-expanded", String(pinned && !marker.hidden));
    popup.hidden = !pinned || marker.hidden;
    if (!popup.hidden) {
      popup.style.left = clamp(x - popup.offsetWidth / 2, 4, width - popup.offsetWidth - 4) + "px";
      const above = y - 23 - popup.offsetHeight;
      popup.style.top = (above >= 3 ? above : y + 22) + "px";
    }
  }

  // Reserve the actual on-screen bounds of the map controls and the selected vessel.
  function placeLabels(rect) {
    const { width, height } = rect;
    const occupied = [northLabel, ruler];
    if (!marker.hidden) occupied.push(marker, marker.querySelector(".hs-call"));
    if (!popup.hidden) occupied.push(popup);
    const boxes = occupied.map((node) => {
      const bounds = node.getBoundingClientRect();
      return {
        left: bounds.left - rect.left - 3,
        top: bounds.top - rect.top - 3,
        right: bounds.right - rect.left + 3,
        bottom: bounds.bottom - rect.top + 3
      };
    });
    const used = new Set();
    const fonts = new Map();
    const limit = Math.max(4, Math.floor(width / 72) + (camera.zoom > 1 ? 3 : 1));
    let roads = 0;
    for (const label of labels) {
      label.node.hidden = true;
      if (label.minZoom > camera.zoom || used.has(label.name) || used.size >= limit) continue;
      if (label.kind === "road" && roads >= (width < 450 ? 1 : 3)) continue;
      const { u, v } = onScreen(label.x, label.y);
      if (u <= 0 || u >= 1 || v <= 0 || v >= 1) continue;
      if (!fonts.has(label.kind)) {
        const css = getComputedStyle(label.node);
        fonts.set(label.kind, {
          font: css.font || css.fontSize + " " + css.fontFamily,
          size: parseFloat(css.fontSize)
        });
      }
      const { font, size } = fonts.get(label.kind);
      probe.font = font;
      const text = label.kind === "pier" ? label.name.toUpperCase() : label.name;
      const halfWidth = probe.measureText(text).width / 2 + 6;
      const halfHeight = size * 0.6 + 4;
      // A narrow channel can share its label anchor with the vessel. Keep its alternate label inside the channel.
      const offsets = label.signalArea
        ? [
            [0, 0],
            [0, 24],
            [0, -24],
            [8, 36],
            [-8, -36],
            [14, 50],
            [-14, -50],
            [20, 64],
            [-20, -64]
          ]
        : [[0, 0]];
      for (const [dx, dy] of offsets) {
        const x = u * width + dx,
          y = v * height + dy;
        const box = {
          left: x - halfWidth,
          top: y - halfHeight,
          right: x + halfWidth,
          bottom: y + halfHeight
        };
        if (!inside(box, width, height) || boxes.some((other) => overlaps(box, other))) continue;
        if (dx || dy) {
          const world = atScreen(x / width, y / height);
          if (
            !probe.isPointInPath(
              label.signalArea.path,
              world.x * geometry.width,
              world.y * geometry.height,
              "evenodd"
            )
          )
            continue;
        }
        label.node.style.left = x + "px";
        label.node.style.top = y + "px";
        label.node.hidden = false;
        boxes.push(box);
        used.add(label.name);
        if (label.kind === "road") roads++;
        break;
      }
    }
  }

  function updateScale(width) {
    const latitude = Math.atan(Math.sinh(top + (bottom - top) * camera.y));
    const metresPerPixel =
      (earthRadiusMetres * (east - west) * radians * Math.cos(latitude)) / (camera.zoom * width);
    const target = metresPerPixel * clamp(width * 0.16, 36, 79);
    const magnitude = 10 ** Math.floor(Math.log10(target));
    const length =
      [1, 2, 5]
        .map((unit) => unit * magnitude)
        .filter((value) => value <= target)
        .pop() || magnitude;
    ruler.querySelector("span").textContent = length >= 1000 ? length / 1000 + " km" : length + " m";
    ruler.querySelector("i").style.width = length / metresPerPixel + "px";
  }

  function hint() {
    if (camera.zoom > 1) return "Drag to pan · Select the vessel for coordinates";
    return coarsePointer.matches ? "Tap to inspect a position" : "Hover to inspect a position";
  }

  function paint() {
    redraw = 0;
    const rect = map.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    const half = 0.5 / camera.zoom;
    camera.x = clamp(camera.x, half, 1 - half);
    camera.y = clamp(camera.y, half, 1 - half);
    const left = (camera.x - half) * geometry.width;
    const upper = (camera.y - half) * geometry.height;
    vector.setAttribute(
      "viewBox",
      [left, upper, geometry.width / camera.zoom, geometry.height / camera.zoom].join(" ")
    );
    zoomIn.disabled = camera.zoom === 8;
    zoomOut.disabled = camera.zoom === 1;
    map.dataset.zoomed = String(camera.zoom > 1);
    positionMarker(rect.width, rect.height);
    updateScale(rect.width);
    placeLabels(rect);
    brush.hidden = true;
    scan.textContent = hint();
  }

  function schedulePaint() {
    if (!redraw) redraw = requestAnimationFrame(paint);
  }

  function zoom(factor, u = 0.5, v = 0.5) {
    const anchor = atScreen(u, v);
    camera.zoom = clamp(camera.zoom * factor, 1, 8);
    camera.x = anchor.x - (u - 0.5) / camera.zoom;
    camera.y = anchor.y - (v - 0.5) / camera.zoom;
    schedulePaint();
  }

  function inspect(event) {
    const rect = map.getBoundingClientRect();
    const dx = event.clientX - rect.left,
      dy = event.clientY - rect.top;
    const { x, y } = atScreen(dx / rect.width, dy / rect.height);
    const longitude = west + (east - west) * x;
    const latitude = Math.atan(Math.sinh(top + (bottom - top) * y)) / radians;
    const inWater = probe.isPointInPath(water, x * geometry.width, y * geometry.height, "evenodd");
    const feature = inWater ? waterName(x, y) || "Water" : "Land";
    const digits = camera.zoom > 1 ? 4 : 3;
    scan.textContent =
      feature + " · " + latitude.toFixed(digits) + "°N · " + Math.abs(longitude).toFixed(digits) + "°W";
    brush.style.left = Math.round(dx / 3) * 3 + "px";
    brush.style.top = Math.round(dy / 3) * 3 + "px";
    brush.hidden = event.pointerType === "touch" || marker.contains(event.target);
  }

  function pulse() {
    marker.classList.remove("pulse");
    void marker.offsetWidth;
    marker.classList.add("pulse");
  }

  zoomIn.addEventListener("click", () => zoom(2));
  zoomOut.addEventListener("click", () => zoom(0.5));
  section.querySelector(".hs-to-ship").addEventListener("click", () => {
    const point = positions[sampleIndex];
    Object.assign(camera, { x: point.x, y: point.y, zoom: Math.max(4, camera.zoom) });
    schedulePaint();
    pulse();
    map.focus({ preventScroll: true });
  });
  marker.addEventListener("click", () => {
    pinned = !pinned;
    schedulePaint();
  });
  map.addEventListener("dblclick", (event) => {
    if (marker.contains(event.target)) return;
    const rect = map.getBoundingClientRect();
    zoom(2, (event.clientX - rect.left) / rect.width, (event.clientY - rect.top) / rect.height);
  });
  map.addEventListener("pointerdown", (event) => {
    if (!event.isPrimary || event.button !== 0) return;
    inspect(event);
    if (camera.zoom === 1 || marker.contains(event.target)) return;
    drag = { id: event.pointerId, px: event.clientX, py: event.clientY, x: camera.x, y: camera.y };
    map.setPointerCapture(event.pointerId);
  });
  map.addEventListener("pointermove", (event) => {
    if (!drag || drag.id !== event.pointerId) {
      if (event.pointerType !== "touch") inspect(event);
      return;
    }
    const dx = event.clientX - drag.px,
      dy = event.clientY - drag.py;
    if (Math.hypot(dx, dy) < 3 && !map.dataset.dragging) return;
    camera.x = drag.x - dx / (map.clientWidth * camera.zoom);
    camera.y = drag.y - dy / (map.clientHeight * camera.zoom);
    map.dataset.dragging = "true";
    schedulePaint();
  });
  function endPan(event) {
    if (drag?.id !== event.pointerId) return;
    drag = null;
    delete map.dataset.dragging;
    if (map.hasPointerCapture(event.pointerId)) map.releasePointerCapture(event.pointerId);
  }
  for (const type of ["pointerup", "pointercancel", "lostpointercapture"])
    map.addEventListener(type, endPan);
  map.addEventListener("pointerleave", (event) => {
    brush.hidden = true;
    if (event.pointerType !== "touch") scan.textContent = hint();
  });
  map.addEventListener("keydown", (event) => {
    const arrows = { ArrowLeft: [-1, 0], ArrowRight: [1, 0], ArrowUp: [0, -1], ArrowDown: [0, 1] };
    const step = arrows[event.key];
    if (event.key === "Escape" && pinned) {
      pinned = false;
      schedulePaint();
    } else if (step && camera.zoom > 1) {
      event.preventDefault();
      camera.x += (step[0] * 0.18) / camera.zoom;
      camera.y += (step[1] * 0.18) / camera.zoom;
      schedulePaint();
    } else if (["+", "=", "-"].includes(event.key)) {
      event.preventDefault();
      zoom(event.key === "-" ? 0.5 : 2);
    }
  });
  new ResizeObserver(schedulePaint).observe(map);

  function select(index, animate) {
    sampleIndex = index;
    const sample = samples[index];
    popup.querySelector("strong").textContent =
      sample.lat.toFixed(5) + "°N · " + Math.abs(sample.lon).toFixed(5) + "°W";
    schedulePaint();
    if (animate) pulse();
    return positions[index].area;
  }
  return { select, pulse, refresh: schedulePaint };
}
