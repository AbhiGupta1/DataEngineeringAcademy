#!/usr/bin/env node
/* Scaffold a new topic stub and register it in the manifest.
   Usage:  node tools/new-topic.mjs <id> "Display Name" [icon] [color]
   Example: node tools/new-topic.mjs dbt "dbt" 🧱 "#ff694b"
   Run from the _Academy directory. */
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const [, , id, name, icon = "✨", color = "#58a6ff"] = process.argv;

if (!id || !name) {
  console.error('Usage: node tools/new-topic.mjs <id> "Display Name" [icon] [color]');
  process.exit(1);
}
if (!/^[a-z0-9_]+$/.test(id)) {
  console.error("id must be lowercase letters/numbers/underscore only.");
  process.exit(1);
}

const dataFile = path.join(root, "data", `${id}.js`);
if (fs.existsSync(dataFile)) {
  console.error(`data/${id}.js already exists — aborting.`);
  process.exit(1);
}

// 1) create stub data file from the template
const tpl = fs.readFileSync(path.join(root, "data", "_TEMPLATE.js"), "utf8")
  .replace('id: "example",', `id: "${id}",`)
  .replace('name: "Example Topic",', `name: ${JSON.stringify(name)},`)
  .replace('icon: "✨",', `icon: ${JSON.stringify(icon)},`)
  .replace('color: "#58a6ff",', `color: ${JSON.stringify(color)},`);
fs.writeFileSync(dataFile, tpl);

// 1b) create a matching scenarios stub from its template
const scenTplPath = path.join(root, "data", "scenarios", "_TEMPLATE.js");
const scenOut = path.join(root, "data", "scenarios", `${id}.js`);
if (fs.existsSync(scenTplPath) && !fs.existsSync(scenOut)) {
  const scenTpl = fs.readFileSync(scenTplPath, "utf8").replace(/topic: "example"/g, `topic: "${id}"`);
  fs.writeFileSync(scenOut, scenTpl);
}

// 2) register id in the manifest (before the closing "];")
const manPath = path.join(root, "data", "manifest.js");
let man = fs.readFileSync(manPath, "utf8");
if (!new RegExp(`"${id}"`).test(man)) {
  man = man.replace(/(\n)(\];)/, `,\n  "${id}"$1$2`);
  fs.writeFileSync(manPath, man);
}

console.log(`✅ Created data/${id}.js + data/scenarios/${id}.js and registered "${id}" in the manifest.`);
console.log(`   Fill them in, then:  node --check data/${id}.js data/scenarios/${id}.js  &&  open index.html`);
