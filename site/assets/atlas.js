/* The lineage map on index.html: four zoom levels drawn from atlas-data.js.
   Level 0 domains, 1 business apps, 2 services, 3 the nine stages (or the data in and out) of one service.
   Builds every node with DOM calls, so nothing here parses HTML strings. */
(function () {
  "use strict";

  const F = window.LineageAtlasData;
  const $ = (id) => document.getElementById(id);
  const root = $("atlas");
  if (!F || !root) return;

  const NS = "http://www.w3.org/2000/svg";
  const LEVELS = ["Domain", "Business app", "Service", "Stage"];
  const OPEN_NAME = "Name still to come";
  /* World boxes per domain, for a wide map and a tall one: x, y, width, height */
  const WIDE = { store: [0, 150, 290, 380], orders: [345, 0, 310, 350], fin: [715, 180, 280, 370], ship: [330, 440, 320, 280] };
  const TALL = { store: [0, 0, 275, 285], orders: [345, 50, 275, 285], fin: [345, 410, 275, 285], ship: [0, 365, 275, 275] };
  const SEED = { store: 0.4, orders: 2.1, fin: 3.9, ship: 5.2 };

  const HOME = {};
  F.DOMAINS.forEach((d) => d.apps.forEach((a) => a.svcs.forEach((s) => { HOME[s] = [d.id, a.id]; })));
  const EDGES = F.CALLS.filter((c) => HOME[c[0]] && HOME[c[1]]).concat(F.TOPIC.readers.map((r) => [F.TOPIC.writer, r, 1]));
  const findD = (id) => F.DOMAINS.find((d) => d.id === id);
  const findA = (d, id) => findD(d).apps.find((a) => a.id === id);
  const plural = (n, w) => n + " " + w + (n === 1 ? "" : "s");
  const calm = () => window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  const narrow = () => window.matchMedia("(max-width: 819px)").matches;

  const st = { lv: 0, d: "orders", a: "pay", s: "checkout", g: 3, q: "order", c: "C10", view: "stages", open: "", f: "" };
  let cam = null;
  let raf = 0;

  /* ---------- small DOM helpers ---------- */
  function h(tag, props, ...kids) {
    const el = document.createElement(tag);
    Object.entries(props || {}).forEach(([k, v]) => {
      if (v === undefined || v === null || (v === false && !k.startsWith("aria-"))) return;
      if (k === "click") el.addEventListener("click", v);
      else if (k === "class") el.className = v;
      else el.setAttribute(k, String(v));
    });
    kids.flat().forEach((c) => { if (c !== null && c !== undefined && c !== "") el.append(c); });
    return el;
  }
  function path(cls) {
    const p = document.createElementNS(NS, "path");
    p.setAttribute("class", cls);
    return p;
  }
  function lineIcon(seen) {
    const s = document.createElementNS(NS, "svg");
    s.setAttribute("width", "26");
    s.setAttribute("height", "10");
    s.setAttribute("viewBox", "0 0 26 10");
    s.setAttribute("aria-hidden", "true");
    const p = path(seen ? "" : "dash");
    p.setAttribute("d", "M3 5H23");
    s.append(p);
    return s;
  }
  /* Lets long names such as LocalDataFlowGraph wrap between words. */
  const soft = (t) => t.replace(/([a-z])([A-Z])/g, "$1\u200B$2");

  /* Lets field names wrap after a dot or an underscore. */
  const name = (t) => t.replace(/([._])/g, "$1\u200B");

  /* ---------- geometry ---------- */
  const map = $("map");
  const world = () => (narrow() ? TALL : WIDE);
  const size = () => [map.clientWidth || 600, st.lv === 3 && narrow() ? 400 : map.clientHeight || 600];

  function appRect(d, a) {
    const r = world()[d];
    const i = findD(d).apps.findIndex((x) => x.id === a);
    return [r[0] + r[2] * 0.11, r[1] + r[3] * (i ? 0.555 : 0.17), r[2] * 0.78, r[3] * (narrow() ? 0.355 : 0.33)];
  }
  function svcRect(s) {
    const [d, a] = HOME[s];
    const r = appRect(d, a);
    const list = findA(d, a).svcs;
    const i = list.indexOf(s);
    const n = list.length;
    const w = 0.92 / n;
    return [r[0] + r[2] * (0.04 + i * w + 0.02), r[1] + r[3] * 0.27, r[2] * (w - 0.05), r[3] * 0.6];
  }
  /* The camera that fits the current level into the map. */
  function fit() {
    const [W, H] = size();
    const n = narrow();
    let r;
    if (st.lv === 0) {
      const v = Object.values(world());
      r = [0, 0, Math.max(...v.map((q) => q[0] + q[2])), Math.max(...v.map((q) => q[1] + q[3]))];
    } else if (st.lv === 1) r = world()[st.d];
    else r = appRect(st.d, st.a);
    const px = n ? 14 : 34;
    const top = n ? 72 : 78;
    const bot = n ? 12 : 30;
    const k = Math.min((W - px * 2) / r[2], (H - top - bot) / r[3]);
    return { k, x: W / 2 - (r[0] + r[2] / 2) * k, y: top + (H - top - bot) / 2 - (r[1] + r[3] / 2) * k };
  }
  /* Coastline: distance from the centre of a land's box to its shore, 1 = the box edge. */
  function shore(id, a, near) {
    const n = near ? 6 : 2.5;
    const z = SEED[id];
    const wave = 0.035 * Math.sin(3 * a + z) + 0.028 * Math.sin(5 * a + z * 2) + 0.016 * Math.sin(9 * a + z * 3) + 0.01 * Math.sin(16 * a + z);
    return 0.97 / Math.pow(Math.pow(Math.abs(Math.cos(a)), n) + Math.pow(Math.abs(Math.sin(a)), n), 1 / n) * (1 + wave * (near ? 0.55 : 1.15));
  }

  /* ---------- the drawing, once per frame ---------- */
  const sea = ["grid", "shoal-1", "shoal-2", "land-store", "land-orders", "land-fin", "land-ship"].map(path);
  $("sea").append(...sea);
  const roads = ["r-edge", "r-road", "dash", "r-halo", "r-route"].map(path);
  $("roads").append(...roads);
  const spots = new Map();

  function spot(box, key, cls, go) {
    let el = spots.get(key);
    if (!el) {
      el = h("button", { type: "button", class: "spot " + cls, click: () => { if (!moved) go(); } });
      spots.set(key, el);
      $(box).append(el);
    }
    return el;
  }
  function place(el, r, W, H) {
    const off = r.x > W - 8 || r.y > H - 8 || r.x + r.w < 8 || r.y + r.h < 8;
    el.hidden = off;
    if (off) return;
    el.style.transform = "translate(" + r.x.toFixed(1) + "px," + r.y.toFixed(1) + "px)";
    el.style.width = r.w.toFixed(1) + "px";
    el.style.height = r.h.toFixed(1) + "px";
  }
  function label(el, sig, aria, kids) {
    if (el.dataset.sig === sig) return;
    el.dataset.sig = sig;
    el.setAttribute("aria-label", aria);
    el.replaceChildren(...kids);
  }

  const question = () => (st.q === "change" ? F.CHANGES.find((c) => c.id === st.c) : F.TRACES.find((t) => t.id === st.q));

  function draw() {
    if (st.lv === 3) return;
    const n = narrow();
    const [W, H] = size();
    const c = cam || fit();
    const wd = world();
    const T = question();
    const lv = st.lv;
    const px = (r) => ({ x: r[0] * c.k + c.x, y: r[1] * c.k + c.y, w: r[2] * c.k, h: r[3] * c.k });
    /* What stands for a service at this level: its domain, its app or itself. */
    const unit = (s) => {
      const [d, a] = HOME[s];
      if (lv === 0 || d !== st.d) return "d:" + d;
      if (lv === 1 || a !== st.a) return "a:" + d + ":" + a;
      return "s:" + s;
    };
    const box = (u) => {
      const p = u.split(":");
      return p[0] === "d" ? px(wd[p[1]]) : p[0] === "a" ? town(p[1], p[2]) : pin(p[1]);
    };
    const f = (z) => z.toFixed(1);
    /* On a phone the open app grows if it must, so that every service stays easy to tap. */
    function town(d, a) {
      const q = px(appRect(d, a));
      if (n && lv === 2 && a === st.a) q.h = Math.max(q.h, 54 + findA(d, a).svcs.length * 52);
      return q;
    }
    function pin(s) {
      if (!n) return px(svcRect(s));
      const [d, a] = HOME[s];
      const q = town(d, a);
      const list = findA(d, a).svcs;
      const step = (q.h - 54) / list.length;
      return { x: q.x + q.w * 0.07, y: q.y + 44 + list.indexOf(s) * step, w: q.w * 0.86, h: step - 6 };
    }

    function line(u, v, hot) {
      const A = box(u);
      const B = box(v);
      const ax = A.x + A.w / 2;
      const ay = A.y + A.h / 2;
      const bx = B.x + B.w / 2;
      const by = B.y + B.h / 2;
      const dx = bx - ax;
      const dy = by - ay;
      const L = Math.hypot(dx, dy) || 1;
      const cut = (q, w, sg) => {
        const hw = q.w / 2;
        const hh = q.h / 2;
        if (w[0] !== "d") return Math.min(hw / Math.abs(dx || 1e-6), hh / Math.abs(dy || 1e-6));
        const id = w.slice(2);
        return shore(id, Math.atan2(sg * dy / hh, sg * dx / hw), lv > 0 && id === st.d) / Math.hypot(dx / hw, dy / hh);
      };
      if (n && lv > 0 && u[0] !== "d" && v[0] === "d" && hot && bx > 0 && by > ay) {
        const ex = Math.min(W - 10, A.x + A.w + 24);
        return { d: "M" + f(A.x + A.w) + " " + f(ay) + " H" + f(ex - 10) + " Q" + f(ex) + " " + f(ay) + " " + f(ex) + " " + f(ay + 10) + " V" + f(H + 20), mid: [W - 130, H - 4], to: v };
      }
      const t0 = Math.min(0.49, cut(A, u, 1) - (u[0] === "d" ? 8 / L : 0));
      const t1 = Math.max(0.51, 1 - cut(B, v, -1) - (v[0] === "d" ? -6 / L : 5 / L));
      const x0 = ax + dx * t0;
      const y0 = ay + dy * t0;
      const x1 = ax + dx * t1;
      const y1 = ay + dy * t1;
      const bow = Math.min(26, L * (t1 - t0) * 0.12);
      const mx = (x0 + x1) / 2 + dy / L * bow;
      const my = (y0 + y1) / 2 - dx / L * bow;
      let d = "M" + f(x0) + " " + f(y0) + " Q" + f(mx) + " " + f(my) + " " + f(x1) + " " + f(y1);
      if (hot) {
        const g = Math.atan2(y1 - my, x1 - mx);
        const arm = (t) => f(x1 - 15 * Math.cos(g + t)) + " " + f(y1 - 15 * Math.sin(g + t));
        d += " M" + arm(-0.6) + " L" + f(x1) + " " + f(y1) + " L" + arm(0.6);
      }
      const at = (t) => [(1 - t) * (1 - t) * x0 + 2 * t * (1 - t) * mx + t * t * x1, (1 - t) * (1 - t) * y0 + 2 * t * (1 - t) * my + t * t * y1];
      const vis = [];
      for (let i = 1; i < 40; i++) {
        const q = at(i / 40);
        if (q[0] > 70 && q[0] < W - 70 && q[1] > 84 && q[1] < H - 20) vis.push(q);
      }
      return { d, mid: vis.length ? vis[Math.floor(vis.length * (lv === 0 ? 0.5 : 0.8))] : null, to: v };
    }

    /* The highlighted route, then every other connection rolled up to this level. */
    const hops = [];
    const taken = new Set();
    for (let i = 1; i < T.path.length; i++) {
      const u = unit(T.path[i - 1]);
      const v = unit(T.path[i]);
      if (u !== v) { hops.push(line(u, v, true)); taken.add([u, v].sort().join()); }
    }
    const rest = new Map();
    EDGES.forEach(([p, q, seen]) => {
      const u = unit(p);
      const v = unit(q);
      const k = [u, v].sort().join();
      if (u === v || taken.has(k) || (n && lv > 0 && (u[0] === "d" || v[0] === "d"))) return;
      const r = rest.get(k);
      if (r) r.seen = r.seen || seen; else rest.set(k, { u, v, seen });
    });
    let solid = "";
    let dashed = "";
    rest.forEach((r) => { const d = line(r.u, r.v, false).d + " "; if (r.seen) solid += d; else dashed += d; });
    const route = hops.map((x) => x.d).join(" ");
    [solid, solid, dashed, route, route].forEach((d, i) => roads[i].setAttribute("d", d));

    /* The one label on the route. */
    let on = true;
    let tx = 0;
    let ty = 0;
    let text = T.tag;
    const last = hops.length ? hops[hops.length - 1] : null;
    if (T.tagAt) {
      const e = box(unit(T.tagAt));
      tx = e.x + e.w / 2;
      ty = e.y + e.h - (lv === 0 ? (n ? 6 : 30) : 2);
      if (n && lv === 2) ty = e.y + e.h - 4;
    } else if (last && last.mid) {
      [tx, ty] = last.mid;
      ty -= n && lv === 0 ? 0 : 22;
      if (lv > 0 && last.to[0] === "d") {
        text += ", to " + findD(last.to.slice(2)).name;
        tx = Math.max(140, Math.min(n ? W - 118 : W - 200, tx));
        ty = Math.min(n ? H - 22 : H - 130, ty);
      }
    } else on = false;
    if (lv && (tx < 60 || tx > W - 60 || ty < 76 || ty > H - 10)) on = false;
    const tag = $("tag");
    tag.hidden = !on;
    if (on) {
      tag.textContent = text;
      tag.style.transform = "translate(" + f(tx) + "px," + f(ty) + "px) translate(-50%,-50%)";
    }

    /* Sea and land. */
    const step = 130 * c.k * (lv ? 0.5 : 1);
    let grid = "";
    for (let x = ((c.x % step) + step) % step; x < W; x += step) grid += "M" + f(x) + " 0V" + H;
    for (let y = ((c.y % step) + step) % step; y < H; y += step) grid += "M0 " + f(y) + "H" + W;
    const coast = F.DOMAINS.map((d) => {
      const b = px(wd[d.id]);
      let p = "";
      for (let i = 0; i < 96; i++) {
        const t = i / 96 * Math.PI * 2;
        const m = shore(d.id, t, lv > 0 && d.id === st.d);
        p += (i ? "L" : "M") + f(b.x + b.w / 2 + Math.cos(t) * m * b.w / 2) + " " + f(b.y + b.h / 2 + Math.sin(t) * m * b.h / 2);
      }
      return p + "Z";
    });
    [grid, coast.join(""), coast.join(""), ...coast].forEach((d, i) => sea[i].setAttribute("d", d));

    /* Names. */
    const used = new Set();
    const put = (key, el, r) => { used.add(key); place(el, r, W, H); };
    F.DOMAINS.forEach((d) => {
      const key = "d:" + d.id;
      const home = lv > 0 && d.id === st.d;
      const el = spot("lands", key, "land", () => go({ lv: 1, ...into(d.id, d.id === st.d ? st.a : d.apps[0].id) }));
      const r = px(wd[d.id]);
      el.classList.toggle("home", home);
      el.style.paddingTop = home ? Math.max(6, r.h * 0.045) + "px" : "";
      const count = d.apps.reduce((t, a) => t + a.svcs.length, 0);
      const bare = home && (n || lv === 2);
      label(el, lv + (home ? "h" : "") + n, "Zoom into " + d.name, bare ? [] : [h("b", null, d.name), ...(lv === 0 ? [h("span", { class: "role" }, d.role), h("span", { class: "count" }, plural(count, "service"))] : [])]);
      put(key, el, r);
    });
    if (lv > 0) {
      const hotA = new Set(T.path.map((s) => HOME[s][1]));
      findD(st.d).apps.forEach((a) => {
        const key = "a:" + a.id;
        const el = spot("towns", key, "town", () => go({ lv: 2, ...into(st.d, a.id) }));
        el.classList.toggle("hot", hotA.has(a.id));
        label(el, String(lv), "Zoom into " + a.name, [h("b", null, a.name), lv < 2 ? h("span", null, a.svcs.join(", ")) : ""].filter(Boolean));
        put(key, el, town(st.d, a.id));
      });
    }
    if (lv === 2) {
      const hotS = new Set(T.path);
      findA(st.d, st.a).svcs.forEach((s) => {
        const key = "s:" + s;
        const el = spot("pins", key, "pin", () => go({ lv: 3, s }));
        el.classList.toggle("hot", hotS.has(s));
        label(el, "p", "Open " + s, [h("b", null, s), h("span", null, F.LANG[s])]);
        put(key, el, pin(s));
      });
    }
    spots.forEach((el, key) => { if (!used.has(key)) { el.remove(); spots.delete(key); } });
  }

  /* ---------- the panel, once per change ---------- */
  function stageText(i) {
    const s = F.STAGES[i];
    const ex = F.SAMPLE[st.s];
    let example = "No worked example yet. Open checkout or accounting for one.";
    if (ex) example = ex[i];
    else if (i === 0) example = "src/" + st.s + ", " + (st.s === "frontend-proxy" ? "configured in Envoy." : "written in " + F.LANG[st.s] + ".");
    return { name: s[0], input: s[1], output: s[2] ? soft(s[2]) : OPEN_NAME, open: !s[2], ex: example, has: !!ex || i === 0 };
  }

  function stagesView() {
    return h("ol", { class: "stages" }, F.STAGES.map((_, i) => {
      const g = stageText(i);
      return h("li", null, h("button", { type: "button", class: "stage" + (g.open ? " open" : ""), "aria-pressed": st.g === i, "data-key": "g" + i, click: () => set({ g: i }) },
        h("b", { class: "t" }, h("span", null, String(i + 1)), h("span", null, g.name)),
        h("span", { class: "in" }, h("b", null, "In: "), g.input),
        h("span", { class: "out" }, h("b", { class: "lab" }, "Out: "), g.output),
        g.has ? h("span", { class: "ex" }, g.ex) : ""));
    }));
  }

  /* One field's journey: where it comes from, the topic, and the columns it lands in. */
  function fieldPath(t) {
    const src = t.from[0];
    const steps = [];
    if (src[3] === "created") steps.push(h("li", null, "Created by checkout", h("small", null, "A new ID, " + src[4])));
    else steps.push(h("li", null, h("code", null, name(src[2])), h("small", null, src[1] + ", from " + (src[0] === "checkout" ? "the web shop" : src[0]))));
    steps.push(h("li", null, h("code", null, name(t.field)), h("small", null, "orders topic, " + (src[3] === "created" ? "set" : src[3]) + " in " + src[4])));
    t.to.forEach((c) => steps.push(h("li", null, h("code", null, name(c[1])), h("small", null, c[0] + " table, copied in " + c[2]))));
    return h("ol", { class: "path" }, steps);
  }
  const topicField = (t) => ({ id: "t:" + t.field, name: t.field, how: t.from[0][3], more: () => fieldPath(t) });
  const cardField = (c) => ({ id: "k:" + c[0], name: c[0], how: c[2], more: () => h("ol", { class: "path" },
    h("li", null, h("code", null, name(c[1])), h("small", null, "PlaceOrder request, from the web shop")),
    h("li", null, h("code", null, name(c[0])), h("small", null, "Charge request to payment, copied in " + c[3])),
    h("li", null, "Stops here", h("small", null, c[0].endsWith("number") ? "Payment logs only the last four digits." : "Not passed on."))) });
  const columnsOf = (table) => F.TOPIC_FIELDS.flatMap((t) => t.to.filter((c) => c[0] === table).map((c) => ({ id: "c:" + table + "." + c[1], name: c[1], how: "copied", more: () => fieldPath(t) })));

  function flowsOf(s) {
    const ins = [];
    const outs = [];
    const svc = (name, verb, seen, fields) => ({ key: name, name, verb, seen, go: HOME[name] ? () => go({ lv: 3, d: HOME[name][0], a: HOME[name][1], s: name, open: "", f: "" }) : null, fields });
    const card = F.CARD_FIELDS.map(cardField);
    F.CALLS.forEach(([a, b, seen]) => {
      const paid = a === "checkout" && b === "payment" ? card : null;
      if (b === s) ins.push(svc(a, a === "load-generator" ? "Test shoppers that call it" : "Calls it", seen, paid));
      if (a === s) outs.push(svc(b, "It calls this", seen, paid));
    });
    const topic = (verb, list) => ({ key: "topic", name: "orders topic", verb, seen: 1, fields: list.map(topicField) });
    if (F.TOPIC.readers.includes(s)) ins.push(topic("Kafka topic it reads", s === "fraud-detection" ? F.TOPIC_FIELDS.filter((t) => t.field === "order_id") : F.TOPIC_FIELDS));
    if (F.TOPIC.writer === s) outs.unshift(topic("Kafka topic it writes", F.TOPIC_FIELDS));
    F.STORES.forEach(([a, verb, store, seen]) => {
      if (a !== s) return;
      const cols = columnsOf(store);
      const row = { key: store, name: store, verb: verb === "writes" ? "Table it writes" : verb === "reads" ? "Table it reads" : "Cache it reads and writes", seen, fields: cols.length ? cols : null };
      (verb === "reads" ? ins : outs).push(row);
    });
    return [ins, outs];
  }

  function dataView() {
    const row = (r) => {
      const open = !!r.fields && st.open === r.key;
      return h("li", { class: "flow" },
        h("div", { class: "flow-row" }, lineIcon(r.seen),
          h("div", { class: "who" },
            r.go ? h("button", { type: "button", class: "name", "data-key": "n" + r.key, click: r.go }, r.name) : h("span", { class: "name" }, r.name),
            h("small", null, r.verb + ". " + (r.seen ? "Seen running." : "Found in code only."))),
          r.fields ? h("button", { type: "button", class: "more-btn", "aria-expanded": open, "data-key": "o" + r.key, "aria-label": plural(r.fields.length, "field") + " of " + r.name, click: () => set({ open: open ? "" : r.key, f: "" }) }, plural(r.fields.length, "field")) : ""),
        open ? h("ul", { class: "fields" }, r.fields.map((x) => {
          const on = st.f === x.id;
          return h("li", null, h("button", { type: "button", class: "field", "aria-expanded": on, "data-key": x.id, click: () => set({ f: on ? "" : x.id }) }, name(x.name), h("span", null, x.how)), on ? x.more() : "");
        })) : "");
    };
    const [ins, outs] = flowsOf(st.s);
    const col = (title, list, none) => h("section", null, h("h3", null, title), list.length ? h("ul", null, list.map(row)) : h("p", { class: "empty" }, none));
    return h("div", { class: "flows" }, col("Comes in", ins, "Nothing calls it or feeds it."), col("Goes out", outs, "It passes nothing on to another service."));
  }

  const OPENERS = { checkout: "topic", accounting: "accounting.shipping", payment: "checkout" };
  let planSig = "";

  function panel() {
    const lv = st.lv;
    const dom = findD(st.d);
    const app = findA(st.d, st.a);
    root.dataset.level = String(lv);

    $("here").hidden = lv === 0;
    $("here-kind").textContent = ["", "Domain", dom.name, dom.name + " › " + app.name][lv];
    $("here-name").textContent = ["", dom.name, app.name, st.s][lv];

    $("rungs").replaceChildren(...LEVELS.map((name, i) => h("button", { type: "button", "aria-pressed": i === lv, "data-key": "r" + i, click: () => go({ lv: i }) }, name)));
    $("btn-out").disabled = lv === 0;

    $("asks").replaceChildren(...F.TRACES.map((t) => h("button", { type: "button", class: "ask", "aria-pressed": t.id === st.q, "data-key": "q" + t.id, click: () => ask({ q: t.id }) }, t.ask)));
    const T = question();
    const answer = [h("h2", null, T.head), h("p", null, T.body)];
    if (st.q === "change") {
      answer.unshift(h("div", { class: "chips", role: "group", "aria-label": "Try a change" }, F.CHANGES.map((c) => h("button", { type: "button", class: "chip", "aria-pressed": c.id === st.c, "data-key": c.id, click: () => ask({ c: c.id }) }, c.chip))));
      answer.push(h("p", { class: "gate" }, F.GATES[T.gate]), h("p", { class: "note" }, "This is the result the change check will be tested against. The check itself hasn’t run yet."));
    }
    if (lv === 3 && st.view === "stages") {
      const g = stageText(st.g);
      const detail = h("div", { class: "stage-detail" }, h("h3", null, st.g + 1 + ". " + g.name),
        h("dl", null, h("dt", null, "Input"), h("dd", null, g.input), h("dt", null, "Output"), h("dd", null, g.output), h("dt", null, "Example"), h("dd", null, g.ex)));
      $("stage-slot").replaceChildren(detail);
    } else $("stage-slot").replaceChildren();
    $("answer").replaceChildren(...answer);

    const plan = $("plan");
    plan.hidden = lv !== 3;
    ["lands", "towns", "pins", "sea", "roads"].forEach((id) => { $(id).style.display = lv === 3 ? "none" : ""; });
    map.style.background = lv === 3 ? "var(--land-" + st.d + ")" : "";
    $("zoom").style.visibility = lv === 3 ? "hidden" : "";
    if (lv === 3) {
      $("tag").hidden = true;
      const view = (id, name) => h("button", { type: "button", "aria-pressed": st.view === id, "data-key": "v" + id, click: () => go({ view: id }) }, name);
      const top = plan.scrollTop;
      const sig = st.s + st.view;
      plan.replaceChildren(
        h("div", { class: "plan-head" }, h("h2", null, st.view === "stages" ? "Inside " + st.s + ": nine stages from code to map" : "What moves through " + st.s),
          h("div", { class: "views", role: "group", "aria-label": "What to show" }, view("stages", "Nine stages"), view("data", "Data in and out"))),
        st.view === "stages" ? stagesView() : dataView());
      plan.scrollTop = sig === planSig ? top : 0;
      planSig = sig;
    } else planSig = "";
  }

  /* Rebuilds the panel but keeps the keyboard where it was. */
  function render(focusTitle) {
    const active = document.activeElement;
    const key = active && active.dataset ? active.dataset.key : null;
    const inside = active && root.contains(active);
    panel();
    draw();
    if (key && !document.contains(active)) {
      const same = root.querySelector('[data-key="' + CSS.escape(key) + '"]');
      if (same) { same.focus({ preventScroll: true }); return; }
    }
    if (focusTitle && inside && (!document.contains(active) || active.closest("[hidden]") || active.offsetParent === null)) {
      if (st.lv) $("here-name").focus({ preventScroll: true }); else $("rungs").firstChild.focus({ preventScroll: true });
    }
  }
  const set = (next) => { Object.assign(st, next); render(); };

  /* ---------- moving around ---------- */
  function into(d, a) {
    const list = findA(d, a).svcs;
    return { d, a, s: list.includes(st.s) ? st.s : list[0] };
  }
  /* Each place has a plain address, such as #service-checkout, so it can be linked and Back zooms out. */
  function address() {
    return ["", "#domain-" + st.d, "#app-" + st.a, (st.view === "data" ? "#data-" : "#service-") + st.s][st.lv];
  }
  function read(hash) {
    if (!hash || hash === "#") return { lv: 0 };
    const m = hash.match(/^#(domain|app|service|data)-(.+)$/);
    if (!m) return null;
    const [, kind, id] = m;
    if (kind === "domain") return findD(id) ? { lv: 1, ...into(id, findD(id).apps[0].id) } : null;
    if (kind === "app") {
      const d = F.DOMAINS.find((x) => x.apps.some((a) => a.id === id));
      return d ? { lv: 2, ...into(d.id, id) } : null;
    }
    return HOME[id] ? { lv: 3, d: HOME[id][0], a: HOME[id][1], s: id, view: kind === "data" ? "data" : "stages" } : null;
  }

  function go(next, silent) {
    const jump = st.lv === 3 || next.lv === 3;
    const from = cam || fit();
    const was = address();
    const wasS = st.s;
    Object.assign(st, next);
    if (st.lv === 3 && st.view === "data" && (!next.f && (next.view || wasS !== st.s))) { st.open = OPENERS[st.s] || ""; st.f = ""; }
    if (!silent && address() !== was) {
      try { history.pushState(null, "", address() || location.pathname + location.search); } catch (e) { /* the map still works where the address can't change */ }
    }
    cancelAnimationFrame(raf);
    root.dataset.level = String(st.lv);
    const to = fit();
    const [W, H] = size();
    cam = null;
    const say = [LEVELS[st.lv], ": ", st.lv ? $("here-name") : null];
    if (calm() || jump || address() === was) render(true);
    else {
      const mid = (q) => [(W / 2 - q.x) / q.k, (H / 2 - q.y) / q.k];
      const a = mid(from);
      const b = mid(to);
      const t0 = performance.now();
      cam = from;
      render(true);
      const step = (t) => {
        const p = Math.max(0, Math.min(1, (t - t0) / 520));
        if (p === 1) { cam = null; draw(); return; }
        const e = p < 0.5 ? 4 * p * p * p : 1 - Math.pow(-2 * p + 2, 3) / 2;
        const k = from.k * Math.pow(to.k / from.k, e);
        const m = Math.abs(to.k - from.k) < 0.001 ? e : (1 / k - 1 / from.k) / (1 / to.k - 1 / from.k);
        cam = { k, x: W / 2 - (a[0] + (b[0] - a[0]) * m) * k, y: H / 2 - (a[1] + (b[1] - a[1]) * m) * k };
        draw();
        raf = requestAnimationFrame(step);
      };
      raf = requestAnimationFrame(step);
    }
    if (address() !== was) {
      $("live").textContent = say[0] + say[1] + (say[2] ? say[2].textContent : "all domains");
      if (narrow() && st.lv === 3) root.scrollIntoView({ block: "start" });
    }
  }
  const zoom = (by) => { const lv = Math.max(0, Math.min(3, st.lv + by)); if (lv !== st.lv) go({ lv }); };

  /* A new question keeps you where you are if its route passes here, and otherwise takes you to it. */
  function ask(next) {
    Object.assign(st, next);
    const T = question();
    const end = T.path[T.path.length - 1];
    if (st.lv === 0 || st.lv === 3 || T.path.some((s) => HOME[s][0] === st.d)) render();
    else go({ d: HOME[end][0], a: HOME[end][1], s: end });
  }

  /* ---------- drag, pinch, trackpad ---------- */
  const pts = new Map();
  let moved = false;
  let start = [0, 0];
  let base = null;
  let gap = 0;
  const span = () => { const [a, b] = [...pts.values()]; return Math.hypot(a[0] - b[0], a[1] - b[1]); };
  map.addEventListener("pointerdown", (e) => {
    pts.set(e.pointerId, [e.clientX, e.clientY]);
    moved = false;
    start = [e.clientX, e.clientY];
    base = cam || fit();
    if (pts.size === 2) gap = span();
  });
  window.addEventListener("pointermove", (e) => {
    if (!pts.has(e.pointerId)) return;
    pts.set(e.pointerId, [e.clientX, e.clientY]);
    if (pts.size === 2) {
      const r = span() / gap;
      if (r > 1.3 || r < 0.77) { moved = true; pts.clear(); zoom(r > 1 ? 1 : -1); }
      return;
    }
    const dx = e.clientX - start[0];
    const dy = e.clientY - start[1];
    if (!moved && Math.hypot(dx, dy) < 6) return;
    moved = true;
    if (st.lv < 3) { cancelAnimationFrame(raf); cam = { k: base.k, x: base.x + dx, y: base.y + dy }; draw(); }
  });
  ["pointerup", "pointercancel"].forEach((n) => window.addEventListener(n, (e) => pts.delete(e.pointerId)));
  /* A keyboard press on a place after a drag must still count. */
  map.addEventListener("keydown", () => { moved = false; });
  let wheelAt = 0;
  map.addEventListener("wheel", (e) => {
    if (!e.ctrlKey) return;
    e.preventDefault();
    if (e.timeStamp - wheelAt < 600 || Math.abs(e.deltaY) < 2) return;
    wheelAt = e.timeStamp;
    zoom(e.deltaY < 0 ? 1 : -1);
  }, { passive: false });
  map.addEventListener("scroll", () => { map.scrollTop = 0; map.scrollLeft = 0; });
  $("btn-in").addEventListener("click", () => zoom(1));
  $("btn-out").addEventListener("click", () => zoom(-1));
  $("btn-back").addEventListener("click", () => zoom(-1));

  /* ---------- search ---------- */
  const PLACES = [];
  F.DOMAINS.forEach((d) => {
    PLACES.push({ name: d.name, kind: "Domain", to: () => ({ lv: 1, ...into(d.id, d.apps[0].id) }) });
    d.apps.forEach((a) => {
      PLACES.push({ name: a.name, kind: "Business app in " + d.name, to: () => ({ lv: 2, ...into(d.id, a.id) }) });
      a.svcs.forEach((s) => PLACES.push({ name: s, kind: "Service in " + a.name, to: () => ({ lv: 3, d: d.id, a: a.id, s, view: "stages" }) }));
    });
  });
  const inData = (s, open, f) => () => ({ lv: 3, d: HOME[s][0], a: HOME[s][1], s, view: "data", open, f: f || "" });
  PLACES.push({ name: "orders topic", kind: "Kafka topic written by checkout", to: inData("checkout", "topic") });
  F.STORES.forEach(([s, verb, store]) => PLACES.push({ name: store, kind: (store === "valkey-cart" ? "Cache" : "Table") + " that " + s + " " + verb, to: inData(s, columnsOf(store).length ? store : "") }));
  F.TOPIC_FIELDS.forEach((t) => {
    PLACES.push({ name: t.field, kind: "Field on the orders topic", to: inData("checkout", "topic", "t:" + t.field) });
    t.to.forEach((c) => PLACES.push({ name: c[1], kind: "Column in " + c[0], to: inData("accounting", c[0], "c:" + c[0] + "." + c[1]) }));
  });
  F.CARD_FIELDS.forEach((c) => PLACES.push({ name: c[0], kind: "Field sent to payment", to: inData("payment", "checkout", "k:" + c[0]) }));
  F.STAGES.forEach((s, i) => PLACES.push({ name: s[0], kind: "Stage " + (i + 1) + (s[2] ? ", gives " + s[2] : ""), to: () => ({ lv: 3, view: "stages", g: i }) }));

  const input = $("find-input");
  const list = $("find-list");
  let hits = [];
  let at = -1;
  function shut() {
    list.hidden = true;
    input.setAttribute("aria-expanded", "false");
    input.removeAttribute("aria-activedescendant");
    at = -1;
  }
  function choose(p) {
    input.value = "";
    shut();
    const next = p.to();
    go(next);
    if (next.f) { const el = root.querySelector('[data-key="' + CSS.escape(next.f) + '"]'); if (el) el.parentElement.scrollIntoView({ block: narrow() ? "center" : "nearest" }); }
    $("here-name").focus({ preventScroll: true });
  }
  function mark(i) {
    at = i;
    [...list.children].forEach((o, j) => o.setAttribute("aria-selected", String(j === i)));
    const o = list.children[i];
    if (!o) return;
    input.setAttribute("aria-activedescendant", o.id);
    o.scrollIntoView({ block: "nearest" });
  }
  function search() {
    const q = input.value.trim().toLowerCase().replace(/[\s_-]+/g, " ");
    if (!q) { shut(); return; }
    const norm = (t) => t.toLowerCase().replace(/[\s_-]+/g, " ");
    hits = PLACES.map((p, i) => {
      const n = norm(p.name);
      const w = n === q ? 0 : n.startsWith(q) ? 1 : n.includes(q) ? 2 : norm(p.kind).includes(q) ? 3 : 9;
      return { p, w, i };
    }).filter((x) => x.w < 9).sort((x, y) => x.w - y.w || x.i - y.i).slice(0, 8).map((x) => x.p);
    list.replaceChildren(...(hits.length
      ? hits.map((p, i) => { const o = h("div", { class: "find-opt", role: "option", id: "opt-" + i, "aria-selected": "false", click: () => choose(p) }, p.name, h("small", null, p.kind)); return o; })
      : [h("div", { class: "find-none", role: "option", "aria-disabled": "true", "aria-selected": "false" }, "Nothing on the map has that name.")]));
    list.hidden = false;
    input.setAttribute("aria-expanded", "true");
    at = -1;
    if (hits.length) mark(0);
  }
  input.addEventListener("input", search);
  input.addEventListener("focus", search);
  input.addEventListener("keydown", (e) => {
    if (e.key === "Escape") { input.value = ""; shut(); return; }
    if (list.hidden || !hits.length) return;
    if (e.key === "ArrowDown" || e.key === "ArrowUp") { e.preventDefault(); mark((at + (e.key === "ArrowDown" ? 1 : hits.length - 1)) % hits.length); }
    if (e.key === "Enter") { e.preventDefault(); choose(hits[Math.max(0, at)]); }
  });
  list.addEventListener("pointerdown", (e) => e.preventDefault());
  input.addEventListener("blur", shut);

  /* ---------- theme, shared with the onboarding guide ---------- */
  const btn = $("btn-theme-toggle");
  const html = document.documentElement;
  const dark = () => (html.dataset.theme ? html.dataset.theme === "dark" : window.matchMedia("(prefers-color-scheme: dark)").matches);
  const sync = () => { btn.setAttribute("aria-pressed", String(dark())); };
  try { const saved = localStorage.getItem("lineage_theme"); if (saved === "light" || saved === "dark") html.dataset.theme = saved; } catch (e) { /* private mode */ }
  btn.addEventListener("click", () => {
    html.dataset.theme = dark() ? "light" : "dark";
    try { localStorage.setItem("lineage_theme", html.dataset.theme); } catch (e) { /* private mode */ }
    sync();
  });
  sync();

  /* ---------- start ---------- */
  window.addEventListener("popstate", () => { const to = read(location.hash); if (to) go(to, true); });
  Object.assign(st, read(location.hash) || {});
  if (st.lv === 3) st.open = OPENERS[st.s] || "";
  render();
  new ResizeObserver(() => { if (st.lv < 3) { cancelAnimationFrame(raf); cam = null; draw(); } }).observe(map);
})();
