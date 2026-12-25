import fs from "fs";
import { C, icon, box, t, line, arrow, svg } from "./lib.mjs";
const W = 760, F = {}, range = (n) => [...Array(n).keys()];

F.arsitektur = () => {
  const X = [70, 225, 380, 535, 690], R = [26, 162, 298], G = 32;
  let b = "";
  const h = (i, j, r, o) => arrow([[X[i] + (i < j ? G : -G), R[r]], [X[j] + (i < j ? -G : G), R[r]]], o);
  const v = (i, r, dx = 0, o) => arrow([[X[i] + dx, R[r] + 54], [X[i] + dx, R[r + 1] - 30]], o);
  b += h(0, 1, 0) + h(1, 2, 0) + h(2, 3, 0) + h(3, 4, 0) + v(2, 0) + v(4, 0);
  b += h(0, 1, 1) + h(3, 4, 1, { both: 1 }) + v(2, 1, -12, { both: 1 }) + v(4, 1, 0, { both: 1 });
  b += arrow([[X[3] - 14, R[1] + 54], [X[3] - 14, 241], [X[2] + 12, 241], [X[2] + 12, R[2] - 30]]);
  b += v(3, 1, 10, { dash: "4 5", c: C.red });
  b += h(2, 1, 2) + h(4, 3, 2) + arrow([[X[2], R[2] + 54], [X[2], 376], [X[4], 376], [X[4], R[2] + 54]]);
  [["waveform", "Streamer", 0, 0], ["nats", "NATS", 1, 0], ["scan", "Validator", 2, 0], ["nats", "NATS", 3, 0], ["tray-arrow-down", "Loader", 4, 0],
   ["prometheus", "Prometheus", 0, 1], ["grafana", "Grafana", 1, 1], ["hard-drives", "SeaweedFS", 2, 1], ["prefect", "Flow Prefect", 3, 1], ["postgresql", "PostgreSQL", 4, 1],
   ["fastapi", "API prediksi", 1, 2], ["mlflow", "MLflow", 2, 2], ["paper-plane-tilt", "Webhook", 3, 2], ["gauge", "Scorer", 4, 2]]
    .forEach(([ic, n, c, r]) => { b += icon(ic, X[c], R[r]) + t(X[c], R[r] + 43, n, { a: "middle", b: 1 }); });
  return svg(W, 382, b);
};

F.pemeriksaan = () => {
  const s = 15, g = 7, y0 = 52, bad = [5, 14], g1 = 210, g2 = 430;
  let b = "";
  range(20).forEach((i) => { b += box(4 + Math.floor(i / 4) * (s + g), y0 + (i % 4) * (s + g), s, bad.includes(i) ? C.red : C.blue); });
  [[g1, "Kontrak data"], [g2, "Pemeriksaan kualitas"]].forEach(([x, n]) => { b += t(x, 20, n, { a: "middle", b: 1 }) + line(`M${x} 36 V150`, C.ink, 2); });
  b += arrow([[122, 93], [g1 - 12, 93]]) + arrow([[g1 + 12, 93], [252, 93]]);
  range(18).forEach((i) => { b += box(264 + Math.floor(i / 4) * (s + g), y0 + (i % 4) * (s + g), s, C.blue); });
  b += arrow([[380, 93], [g2 - 12, 93]]);
  b += arrow([[g1, 156], [g1, 184]], { c: C.red }) + box(g1 - 19, 193, s, C.red) + box(g1 + 3, 193, s, C.red) + t(g1 + 34, 205.5, "DLQ", { b: 1 });
  [["pass", 12, 0, C.blue], ["quarantine", 4, 1, C.blue], ["drop", 2, 1, C.line]].forEach(([n, k, hol, c], i) => {
    const y = 50 + i * 43;
    b += i === 1 ? arrow([[g2 + 12, 93], [492, 93]]) : arrow([[g2 + 12, 93], [462, 93], [462, y], [492, y]], { r: 8 });
    range(k).forEach((j) => { b += box(504 + (j % 6) * (s + g), y - s / 2 + (k > 6 ? (j < 6 ? -11 : 11) : 0), s, c, hol); });
    b += t(650, y + 5, n, { b: 1 });
  });
  return svg(W, 212, b);
};

F.alert = () => {
  const st = [0, 0, 1, 0, 0, 1, 1, 1], s = 27, g = 9, x = (i) => 6 + i * (s + g), ax = x(7) + s + g / 2;
  let b = "";
  range(20).forEach((i) => { b += i < 8 ? box(x(i), 44, s, st[i] ? C.red : C.line, !st[i]) : box(x(i), 44, s, C.pale); });
  const br = (i, j, n, c) => line(`M${x(i)} 34 V28 H${x(j) + s} V34`, c, 1.6) + t((x(i) + x(j) + s) / 2, 19, n, { a: "middle", b: 1 });
  b += br(5, 7, "3 window", C.red) + br(8, 19, "Jeda 1 jam data", C.line);
  b += arrow([[ax, 104], [ax, 78]], { c: C.red, w: 2 }) + t(ax, 121, "Alert", { a: "middle", b: 1 });
  return svg(W, 126, b);
};

F.partisi = () => {
  let b = t(24, 14, "Sensor", { b: 1 }) + t(240, 14, "Partisi", { b: 1 }) + t(640, 14, "Replika", { b: 1 });
  [0, 2, 4, 1, 3, 5].forEach((p, i) => {
    const y = 44 + i * 27 + (i > 2 ? 22 : 0), c = p % 2 ? C.ink : C.blue;
    range(5).forEach((k) => { b += t(34 + k * 34, y + 5, (p || 6) + k * 6, { a: "middle" }); });
    b += arrow([[196, y], [228, y]]) + t(250, y + 5, p, { a: "middle", b: 1 }) + line(`M272 ${y} H600`, C.pale);
    range(12).forEach((k) => {
      const q = 292 + k * 25 + ((k * 7 + p * 5) % 9);
      b += `<rect x="${q - 2}" y="${y - 8}" width="16" height="16" fill="#fff"/>` + box(q, y - 6, 12, c);
    });
  });
  [0, 1].forEach((r) => {
    const y = 71 + r * 103;
    b += line(`M608 ${y - 34} H616 V${y + 34} H608`, r ? C.ink : C.blue, 2) + t(640, y + 6, r, { z: 18, b: 1 });
  });
  return svg(W, 212, b);
};

F.pembagian = () => {
  const s = 19, g = 4.5, y = 34, ty = y + 4 * (s + g) + 14;
  let b = "", x = 0;
  [["train", 52, 13, "#0B2F5E", "28 Feb"], ["val", 14, 4, "#0064E0", "10 Mar"], ["canary", 9, 3, "#5B9DF0", "14 Mar"], ["stream", 25, 7, "#B3D1F8", "17 Mar"]].forEach(([n, k, cols, c, d]) => {
    b += t(x, 18, n, { z: 16, b: 1 });
    range(k).forEach((i) => { b += box(x + Math.floor(i / 4) * (s + g), y + (i % 4) * (s + g), s, c); });
    b += t(x, ty + 23, d, { z: 13, c: C.mute }) + line(`M${x + 1} ${ty - 4} V${ty + 4}`, C.mute);
    x += cols * (s + g) + 34;
  });
  b += arrow([[1, ty], [W - 2, ty]]) + t(W, ty + 23, "24 Mar", { z: 13, a: "end", c: C.mute });
  return svg(W, 172, b);
};

F.tetangga = () => {
  const L = fs.readFileSync(new URL("../../../../data/mote_locs.txt", import.meta.url), "utf8").trim().split("\n").map((l) => l.split(" ").map(Number));
  const N = [31, 27, 30, 28, 23], P = Object.fromEntries(L.map(([m, x, y]) => [m, [18 + x * 17.8, 16 + (31 - y) * 9.4]]));
  let b = "";
  N.forEach((m) => { b += line(`M${P[29]} L${P[m]}`, C.blue, 1.6); });
  L.forEach(([m]) => {
    const [x, y] = P[m], n = N.includes(m), k = m === 29;
    if (k || n) b += `<rect x="${x - 14}" y="${y - 14}" width="28" height="28" fill="#fff"/>` + box(x - 13, y - 13, 26, C.blue, !k);
    b += t(x, y + 4.8, m, { z: k || n ? 14 : 13, a: "middle", b: k || n, c: k ? "#fff" : n ? C.blue : C.mute });
  });
  return svg(W, 314, b);
};

F.beda = () => {
  const D = JSON.parse(fs.readFileSync(new URL("suhu.json", import.meta.url))), N = ["31", "27", "30", "28", "23"];
  const t0 = 510, t1 = 720, i0 = 570, i1 = 690, w = 322, h = 186, top = 44;
  let b = "";
  [["Satu sensor rusak", 4, 0], ["Seluruh ruangan menghangat", 5, 5]].forEach(([ti, a29, aN], k) => {
    const x0 = 30 + k * 400, X = (m) => x0 + ((m - t0) / (t1 - t0)) * w, Y = (v) => top + h - ((v - 19) / 13) * h, add = (m, a) => (m >= i0 && m < i1 ? a : 0);
    b += t(x0, 16, ti, { z: 15, b: 1 });
    [20, 25, 30].forEach((v) => { b += line(`M${x0} ${Y(v)} h${w}`, C.pale, 1) + t(x0 - 7, Y(v) + 4.5, v, { z: 12.5, a: "end", c: C.mute }); });
    [540, 600, 660, 720].forEach((m) => { b += t(X(m), top + h + 20, `${String(m / 60).padStart(2, "0")}.00`, { z: 12.5, a: m === 720 ? "end" : "middle", c: C.mute }); });
    const path = (m, a, c, sw) => {
      const p = [];
      for (let q = t0; q <= t1; q += 5) if (D[m][q] != null) p.push(`${X(q).toFixed(1)} ${Y(D[m][q] + add(q, a)).toFixed(1)}`);
      return line(`M${p.join(" L")}`, c, sw);
    };
    N.forEach((m) => { b += path(m, aN, C.line, 1.3); });
    b += path("29", a29, k ? C.blue : C.red, 2.6);
    b += t(X(630), Y(D[29][630] + a29) + (k ? 34 : -14), "sensor 29", { z: 13, a: "middle", b: 1, c: k ? C.blue : C.red, halo: 1 }) + t(X(640), k ? Y(31) : Y(20.3), "tetangga", { z: 13, a: "middle", c: C.mute, halo: 1 });
  });
  return svg(W, 256, b);
};

F.label = () => {
  let seed = 7;
  const rnd = () => ((seed = (seed * 16807) % 2147483647) / 2147483647 - 0.5);
  const K = [["Bergeser tetap", 1, (i) => (i > 9 && i < 28 ? -22 : 0)], ["Melonjak", 1, (i) => ([11, 16, 21, 26].includes(i) ? -34 : 0)], ["Naik perlahan", 1, (i) => (i > 9 && i < 30 ? -(i - 9) * 1.6 : 0)], ["Ruangan menghangat", 0, (i) => (i > 9 && i < 28 ? -22 : 0)], ["Noise kecil", 0, (i) => (i > 9 && i < 28 ? rnd() * 9 : 0)]];
  let b = t(0, 14, "Rusak", { z: 15, b: 1 }) + line("M0 24 H428", C.red, 1.6) + t(474, 14, "Sehat", { z: 15, b: 1 }) + line("M474 24 H760", C.ink, 1.6);
  K.forEach(([n, bad, f], k) => {
    const x = k * 150 + (k > 2 ? 24 : 0);
    [2, 1, 0].forEach((j) => {
      const hot = bad && j === 0;
      let d = "";
      for (let i = 0; i < 38; i++) d += `${i ? "L" : "M"}${(x + 2 + i * 3.3).toFixed(1)} ${(80 + j * 10 + rnd() * 1.6 + (j === 0 || !bad ? f(i) : 0)).toFixed(1)} `;
      b += line(d, hot ? C.red : bad ? C.line : C.ink, hot ? 2.4 : 1.4);
    });
    b += t(x, 128, n, { z: 13.5 });
  });
  return svg(W, 136, b);
};

F.retraining = () => {
  const X = [44, 204, 364, 524], y = 48;
  let b = "";
  [["chart-line-up", "Drift"], ["database", "Data 3 hari"], ["graph", "Training"], ["chart-bar", "Uji F1"]].forEach(([ic, n], i) => {
    b += icon(ic, X[i], y) + t(X[i], y + 43, n, { a: "middle", b: 1 });
    if (i < 3) b += arrow([[X[i] + 34, y], [X[i + 1] - 34, y]]);
  });
  b += arrow([[X[3] + 34, y], [592, y], [592, 22], [626, 22]], { r: 8 }) + arrow([[X[3] + 34, y], [592, y], [592, 74], [626, 74]], { r: 8 });
  b += t(638, 27, "Production", { z: 15, b: 1, c: C.blue }) + t(638, 79, "Arsip", { z: 15, b: 1 });
  return svg(W, 96, b);
};

F.jadwal = () => {
  const s = (a) => { const [h, m, d] = a.split(":").map(Number); return h * 60 + m + d / 60; };
  const t0 = s("06:33:10"), t1 = s("07:29:56"), X = (v) => ((v - t0) / (t1 - t0)) * W;
  const K = [["C01", "06:36:20", "06:38:33"], ["C03", "06:41:49", "06:45:04"], ["C04", "06:46:08", "06:48:21"], ["C06", "06:49:23", "06:52:39"], ["C07", "06:53:43", "06:54:53"], ["C08", "06:55:56", "06:56:06"], ["C09", "06:57:11", "06:58:20"], ["C10", "06:59:55", "07:00:17"], ["C05", "07:01:53", "07:26:44"]];
  let b = line(`M0 40 H${W}`, C.line);
  K.forEach(([c, a, e], i) => {
    const x = X(s(a)), w = Math.max(X(s(e)) - x, 5);
    b += `<rect x="${x}" y="30" width="${w}" height="20" rx="${Math.min(4, w / 2)}" fill="${C.blue}"/>` + t(x + w / 2, i === 5 || i === 7 ? 68 : 20, c, { z: 13, a: "middle", b: 1 });
  });
  b += line(`M0 80 H${W}`, C.line, 1.2) + t(W, 100, "menit", { z: 12.5, a: "end", c: C.mute });
  [0, 10, 20, 30, 40, 50].forEach((m) => { b += line(`M${X(t0 + m) + (m ? 0 : 0.8)} 80 v5`, C.line) + t(X(t0 + m), 100, m, { z: 12.5, a: m ? "middle" : "start", c: C.mute }); });
  return svg(W, 106, b);
};

F.deteksi = () => {
  const u = 23.5, x0 = 200;
  let b = "";
  [["C01", "bergeser tetap", 15], ["C02", "melonjak", 55], ["C03", "naik perlahan", 75]].forEach(([c, n, m], i) => {
    const y = 4 + i * 38, k = m / 5;
    b += t(0, y + 15, c, { z: 15, b: 1 }) + t(44, y + 15, n, { z: 14, c: C.mute });
    range(k).forEach((j) => { b += box(x0 + j * u, y, 19, j >= k - 3 ? C.red : C.line, j < k - 3); });
    b += t(x0 + k * u + 10, y + 15, `${m} menit`, { b: 1 });
  });
  return svg(W, 102, b);
};
export default F;
