// node build.mjs [nama ...]: SVG -> PDF vektor lewat Chrome tanpa jendela
import fs from "fs"; import os from "os"; import path from "path"; import { execFileSync } from "child_process";
import F from "./figs.mjs";
const here = path.dirname(new URL(import.meta.url).pathname), out = path.join(here, ".."), tmp = fs.mkdtempSync(path.join(os.tmpdir(), "fig-"));
const font = path.join(out, "../assets/Optimistic.ttf"), chrome = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
for (const n of process.argv.slice(2).length ? process.argv.slice(2) : Object.keys(F)) {
  const { w, h, html } = F[n](), f = path.join(tmp, n + ".html");
  fs.writeFileSync(f, `<!doctype html><meta charset="utf-8"><style>@font-face{font-family:Opt;src:url("file://${font}")}@page{size:${w}px ${h}px;margin:0}*{margin:0}svg{display:block}.h{font-family:Opt}.p{font-family:"Avenir Next";font-weight:500}</style>${html}`);
  execFileSync(chrome, ["--headless", "--disable-gpu", `--user-data-dir=${tmp}/u`, "--no-pdf-header-footer", `--print-to-pdf=${path.join(out, n + ".pdf")}`, "file://" + f], { stdio: "ignore", timeout: 40000 });
}
fs.rmSync(tmp, { recursive: true, force: true });
