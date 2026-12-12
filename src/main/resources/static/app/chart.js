// Small SVG line chart with a hover crosshair, legend and table view.
// Series colors come from CSS custom properties so light and dark modes
// each use their own validated steps.

const SVGNS = "http://www.w3.org/2000/svg";

function el(tag, attrs = {}, parent) {
  const n = document.createElementNS(SVGNS, tag);
  for (const [k, v] of Object.entries(attrs)) n.setAttribute(k, v);
  if (parent) parent.appendChild(n);
  return n;
}

// niceMax returns an axis maximum split into 4 round steps. With integer
// data the steps are whole numbers, so counts never get fractional ticks.
function niceMax(v, integer) {
  if (v <= 0) return integer ? 4 : 1;
  const raw = v / 4;
  const exp = Math.pow(10, Math.floor(Math.log10(raw)));
  const mults = integer && exp < 10 ? [1, 2, 5, 10] : [1, 2, 2.5, 5, 10];
  let step = mults.map((m) => m * exp).find((s) => s >= raw);
  if (integer) step = Math.max(1, Math.ceil(step));
  return step * 4;
}

const fmtTime = (d) => d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });

/**
 * lineChart renders into `host`.
 * opts: { title, subtitle, series: [{key, label, color}], points: [{time, ...}], format: v => string }
 */
export function lineChart(host, opts) {
  host.replaceChildren();
  host.classList.add("card", "chart-card");
  const format = opts.format || ((v) => (v == null ? "–" : v.toLocaleString()));

  const head = document.createElement("div");
  head.innerHTML = `<div class="chart-title"></div><div class="chart-sub"></div>`;
  head.children[0].textContent = opts.title;
  head.children[1].textContent = opts.subtitle || "";
  host.appendChild(head);

  if (opts.series.length >= 2) {
    const legend = document.createElement("div");
    legend.className = "legend";
    for (const s of opts.series) {
      const item = document.createElement("span");
      item.innerHTML = `<i style="background: var(${s.color})"></i>`;
      item.append(s.label);
      legend.appendChild(item);
    }
    host.appendChild(legend);
  }

  const wrap = document.createElement("div");
  wrap.className = "chart";
  host.appendChild(wrap);

  const pts = opts.points.map((p) => ({ ...p, t: new Date(p.time) }));
  const width = Math.max(wrap.clientWidth || host.clientWidth - 36, 240);
  const height = 170;
  const m = { top: 8, right: 8, bottom: 22, left: 44 };
  const iw = width - m.left - m.right;
  const ih = height - m.top - m.bottom;

  let maxV = 0;
  for (const p of pts) for (const s of opts.series) if (p[s.key] != null) maxV = Math.max(maxV, p[s.key]);
  const integer = opts.integer !== false;
  const yMax = niceMax(maxV, integer);
  const x = (i) => m.left + (pts.length <= 1 ? iw / 2 : (i / (pts.length - 1)) * iw);
  const y = (v) => m.top + ih - (v / yMax) * ih;

  const svg = el("svg", { viewBox: `0 0 ${width} ${height}`, height, role: "img", "aria-label": opts.title });
  wrap.appendChild(svg);

  const axis = el("g", { class: "axis" }, svg);
  for (let i = 0; i <= 4; i++) {
    const v = (yMax / 4) * i;
    const yy = y(v);
    el("line", { class: i === 0 ? "baseline" : "gridline", x1: m.left, x2: width - m.right, y1: yy, y2: yy }, axis);
    const t = el("text", { x: m.left - 8, y: yy + 4, "text-anchor": "end" }, axis);
    t.textContent = format(v, true);
  }
  const ticks = Math.min(6, pts.length);
  for (let k = 0; k < ticks; k++) {
    const i = Math.round((k / Math.max(ticks - 1, 1)) * (pts.length - 1));
    const t = el("text", { x: x(i), y: height - 4, "text-anchor": k === 0 ? "start" : k === ticks - 1 ? "end" : "middle" }, axis);
    t.textContent = fmtTime(pts[i].t);
  }

  for (const s of opts.series) {
    // Break the line where values are null (e.g. no latency recorded that minute).
    let d = "";
    let pen = false;
    pts.forEach((p, i) => {
      const v = p[s.key];
      if (v == null) { pen = false; return; }
      d += `${pen ? "L" : "M"}${x(i).toFixed(1)},${y(v).toFixed(1)}`;
      pen = true;
    });
    el("path", { d, fill: "none", stroke: `var(${s.color})`, "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" }, svg);
  }

  // Hover layer: crosshair, dots and tooltip for the nearest minute.
  const cross = el("line", { class: "crosshair", y1: m.top, y2: m.top + ih, visibility: "hidden" }, svg);
  const dots = opts.series.map((s) => el("circle", { class: "dot", r: 4, fill: `var(${s.color})`, visibility: "hidden" }, svg));
  const tip = document.createElement("div");
  tip.className = "tooltip";
  tip.hidden = true;
  wrap.appendChild(tip);
  const hit = el("rect", { x: m.left, y: 0, width: iw, height, fill: "transparent" }, svg);

  const hide = () => {
    cross.setAttribute("visibility", "hidden");
    dots.forEach((d) => d.setAttribute("visibility", "hidden"));
    tip.hidden = true;
  };
  hit.addEventListener("pointerleave", hide);
  hit.addEventListener("pointermove", (ev) => {
    if (!pts.length) return;
    const rect = svg.getBoundingClientRect();
    const px = ((ev.clientX - rect.left) / rect.width) * width;
    const i = Math.max(0, Math.min(pts.length - 1, Math.round(((px - m.left) / iw) * (pts.length - 1))));
    const p = pts[i];
    cross.setAttribute("x1", x(i));
    cross.setAttribute("x2", x(i));
    cross.setAttribute("visibility", "visible");
    opts.series.forEach((s, k) => {
      const v = p[s.key];
      if (v == null) { dots[k].setAttribute("visibility", "hidden"); return; }
      dots[k].setAttribute("cx", x(i));
      dots[k].setAttribute("cy", y(v));
      dots[k].setAttribute("visibility", "visible");
    });
    tip.replaceChildren();
    const time = document.createElement("div");
    time.className = "t-time";
    time.textContent = fmtTime(p.t);
    tip.appendChild(time);
    for (const s of opts.series) {
      const row = document.createElement("div");
      row.className = "t-row";
      row.innerHTML = `<i style="background: var(${s.color})"></i><span></span><b></b>`;
      row.children[1].textContent = s.label;
      row.children[2].textContent = format(p[s.key]);
      tip.appendChild(row);
    }
    tip.hidden = false;
    const left = (x(i) / width) * rect.width;
    tip.style.top = "4px";
    tip.style.left = left > rect.width / 2 ? `${left - tip.offsetWidth - 12}px` : `${left + 12}px`;
  });

  // Table view, so the numbers are readable without the chart.
  const details = document.createElement("details");
  details.className = "table-view";
  details.innerHTML = `<summary>Show as table</summary><div class="scroll"><table><thead><tr><th>Minute</th></tr></thead><tbody></tbody></table></div>`;
  const headRow = details.querySelector("thead tr");
  for (const s of opts.series) {
    const th = document.createElement("th");
    th.className = "num";
    th.textContent = s.label;
    headRow.appendChild(th);
  }
  const tbody = details.querySelector("tbody");
  for (const p of [...pts].reverse()) {
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.textContent = fmtTime(p.t);
    tr.appendChild(td);
    for (const s of opts.series) {
      const c = document.createElement("td");
      c.className = "num";
      c.textContent = format(p[s.key]);
      tr.appendChild(c);
    }
    tbody.appendChild(tr);
  }
  host.appendChild(details);
}
