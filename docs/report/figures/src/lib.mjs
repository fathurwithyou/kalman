import fs from "fs";
export const C = { ink: "#1C2B33", mute: "#6B7A83", line: "#A9B5BC", pale: "#DDE3E7", blue: "#0064E0", red: "#D9402B" };
const cache = {};
const load = (n) => (cache[n] ??= fs.readFileSync(new URL(`icons/${n}.svg`, import.meta.url), "utf8"));
// logo dan ikon ditaruh langsung di atas kertas, berpusat di (cx, cy)
export const icon = (n, cx, cy, s = 42) =>
  `<image x="${cx - s / 2}" y="${cy - s / 2}" width="${s}" height="${s}" href="data:image/svg+xml;base64,${Buffer.from(load(n).replace(/currentColor/g, C.ink)).toString("base64")}"/>`;
// satu kotak = satu satuan data; hollow = garis tepi saja
export const box = (x, y, s, c, hollow = 0) =>
  hollow
    ? `<rect x="${x + 0.8}" y="${y + 0.8}" width="${s - 1.6}" height="${s - 1.6}" rx="${s * 0.2}" fill="none" stroke="${c}" stroke-width="1.6"/>`
    : `<rect x="${x}" y="${y}" width="${s}" height="${s}" rx="${s * 0.2}" fill="${c}"/>`;
export const t = (x, y, s, { z = 14, a = "start", b = 0, c = C.ink, halo = 0 } = {}) =>
  `<text x="${x}" y="${y}" font-size="${z}" text-anchor="${a}" fill="${c}" ${halo ? 'stroke="#fff" stroke-width="5" stroke-linejoin="round" paint-order="stroke"' : ""} class="${b ? "h" : "p"}">${s}</text>`;
export const line = (d, c = C.line, w = 1.5, dash = "") =>
  `<path d="${d}" fill="none" stroke="${c}" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" ${dash ? `stroke-dasharray="${dash}"` : ""}/>`;
export const arrow = (pts, { c = C.mute, w = 1.5, dash = "", both = 0, r = 9 } = {}) => {
  const tip = (p, q) => {
    const a = Math.atan2(p[1] - q[1], p[0] - q[0]);
    const k = (o) => [p[0] - Math.cos(a) * 6 - Math.sin(a) * o, p[1] - Math.sin(a) * 6 + Math.cos(a) * o];
    return line(`M${k(4.5)} L${p} L${k(-4.5)}`, c, w);
  };
  const to = (p, q, d) => {
    const L = Math.hypot(p[0] - q[0], p[1] - q[1]);
    return [p[0] - ((p[0] - q[0]) / L) * d, p[1] - ((p[1] - q[1]) / L) * d];
  };
  const n = pts.length;
  let d = `M${pts[0]}`;
  for (let i = 1; i < n - 1; i++) d += ` L${to(pts[i], pts[i - 1], r)} Q${pts[i]} ${to(pts[i], pts[i + 1], r)}`;
  return line(d + ` L${pts[n - 1]}`, c, w, dash) + tip(pts[n - 1], pts[n - 2]) + (both ? tip(pts[0], pts[1]) : "");
};
export const svg = (w, h, body) => ({ w, h, html: `<svg xmlns="http://www.w3.org/2000/svg" width="${w}" height="${h}" viewBox="0 0 ${w} ${h}">${body}</svg>` });
