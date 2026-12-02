import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { resolveAppAssetPath } from "../src/signaling-core.ts";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");

/** @param {string} dir */
function listFiles(dir) {
  /** @type {string[]} */
  const out = [];
  for (const entry of fs.readdirSync(path.join(root, dir), { withFileTypes: true })) {
    const rel = path.join(dir, entry.name);
    if (entry.isDirectory()) out.push(...listFiles(rel));
    else out.push(rel);
  }
  return out;
}

const publicFiles = listFiles("public");
const htmlFiles = publicFiles.filter((f) => f.endsWith(".html"));
const jsFiles = publicFiles.filter((f) => f.endsWith(".js"));
const cssFiles = publicFiles.filter((f) => f.endsWith(".css"));

test("lab page (/) exposes the RelayDesk board, 4 guided demos, CTA, and collapsible diagnostics", () => {
  const html = read("public/index.html");
  assert.match(html, /<a class="btn btn-primary hero-cta" href="\/app">Open Real-World App: RelayDesk \(\/app\) &#8599;<\/a>/);
  for (const [id, label] of [
    ["btn-demo-connect", "1. Connect Peer A &amp; Peer B (WebRTC)"],
    ["btn-demo-lifecycle", "2. Run Enqueue → Claim → Complete"],
    ["btn-demo-offline", "3. Simulate Offline Split &amp; LWW Merge"],
    ["btn-demo-proof", "4. Prove Zero Server Storage (422 + SQLite + Locks)"],
  ]) {
    assert.match(html, new RegExp(`id="${id}"[^>]*>${label.replace(/[()+]/g, "\\$&")}</button>`), `demo ${id}`);
  }
  assert.match(html, /id="relay-board" class="relay-board"/);
  assert.match(html, /id="btn-load-scenario"[^>]*>Load Outage War-Room Tasks</);
  assert.match(html, />\+ New Dispatch Task<\/button>/);
  for (const role of ["triage", "researcher", "executor", "verifier"]) {
    assert.match(html, new RegExp(`<option value="${role}">${role}</option>`));
  }
  assert.match(html, /<h2 id="peer-heading">Dispatch Desk \(Peer A\)<\/h2>/);
  assert.match(html, /<h2>Field Agent \(Peer B\)<\/h2>/);
  assert.match(html, /id="btn-share-room"[^>]*>Open in Tab 2</);

  const diag = html.slice(html.indexOf('class="diagnostics-section'));
  for (const id of ["diag-telemetry", "wire-details-live", "wire-details-crdt", "wire-details-locks", "diag-architecture", "developer-code"]) {
    assert.match(diag, new RegExp(`<details[^>]*id="${id}"`), `${id} must be a <details> inside diagnostics`);
  }
  assert.match(diag, /<details class="glossary-panel"/);
  assert.equal(/<details[^>]*\bopen\b[^>]*id="wire-details-live"/.test(html), false, "wire log collapsed by default");
});

test("RelayDesk app (/app) markup: back link, board, offline switch, scenario, preview", () => {
  const html = read("public/app/index.html");
  assert.match(html, /<a class="rd-back" href="\/">&#8592; Protocol Explainer &amp; 5-Step Diagram \(\/\)<\/a>/);
  assert.match(html, /<script type="module" src="\/app\/relaydesk\.js"><\/script>/);
  assert.match(html, /href="\/app\/relaydesk\.css"/);
  assert.match(html, /href="\/lib\/relay-board\.css"/);
  assert.match(html, /id="rd-offline-toggle"[^>]*role="switch"[^>]*aria-checked="false"/);
  assert.match(html, /Wi-Fi Offline/);
  assert.match(html, /id="rd-load-scenario"[^>]*>Load Outage War-Room Tasks</);
  assert.match(html, /id="rd-board" class="relay-board"/);
  assert.match(html, /id="rd-open-tab"[^>]*>Open in Tab 2/);
  assert.match(html, /RelayDesk/);

  const js = read("public/app/relaydesk.js");
  assert.match(js, /setAttribute\("sandbox", "allow-scripts allow-same-origin allow-forms"\)/);
  assert.match(js, /aifocus:lab-height/);
  assert.match(js, /new PeerLink\(/);
});

test("worker serves /app, /app/ and /app/index.html as the app asset and routes /app through the worker", () => {
  assert.equal(resolveAppAssetPath("/app"), "/app/");
  assert.equal(resolveAppAssetPath("/app/"), "/app/");
  assert.equal(resolveAppAssetPath("/app/index.html"), "/app/");
  assert.equal(resolveAppAssetPath("/app.js"), null);
  assert.equal(resolveAppAssetPath("/app/relaydesk.js"), null);
  assert.equal(resolveAppAssetPath("/"), null);

  const wrangler = read("wrangler.jsonc");
  assert.match(wrangler, /"run_worker_first":\s*\[[^\]]*"\/app"[^\]]*"\/app\/\*"/);
  const worker = read("src/worker.ts");
  assert.match(worker, /"script-src 'self'"/);
  assert.match(worker, /resolveAppAssetPath\(url\.pathname\)/);
  assert.match(worker, /headers\.set\("Content-Security-Policy", CSP_POLICY\)/);
});

test("all HTML files avoid inline scripts, inline styles, inline handlers, and unsafe links", () => {
  assert.ok(htmlFiles.length >= 2);
  for (const rel of htmlFiles) {
    const html = read(rel);
    assert.equal(/<script(?![^>]*\bsrc=)/i.test(html), false, `inline <script> in ${rel}`);
    assert.equal(/<[^>]*\sstyle\s*=/i.test(html), false, `style= attribute in ${rel}`);
    assert.equal(/<[^>]*\s+on[a-z]+\s*=/i.test(html), false, `on*= handler in ${rel}`);
    assert.equal(/<style\b/i.test(html), false, `<style> block in ${rel}`);
    for (const tag of html.match(/<a\b[^>]*target="_blank"[^>]*>/gi) || []) {
      assert.match(tag, /rel="noopener noreferrer"/, `${rel}: ${tag}`);
    }
    if (/<table\b/i.test(html)) {
      assert.match(html, /class="table-wrap"/, `${rel} tables need .table-wrap`);
    }
  }
});

test("all client JS avoids HTML string sinks and inline style attributes", () => {
  const sink = /\b(innerHTML|outerHTML|insertAdjacentHTML|setHTMLUnsafe|createContextualFragment|document\.write|eval|Function)\b/;
  for (const rel of jsFiles) {
    const js = read(rel);
    assert.equal(sink.test(js), false, `unsafe sink in ${rel}`);
    assert.equal(/setAttribute\(\s*["']style["']/.test(js), false, `setAttribute("style") in ${rel}`);
    assert.equal(/\.cssText\s*=/.test(js), false, `cssText assignment in ${rel}`);
  }
  for (const lib of ["swarm-flow.js", "relay-desk.js", "relay-board-view.js", "peer-link.js"]) {
    assert.ok(jsFiles.includes(path.join("public/lib", lib)), `missing public/lib/${lib}`);
  }
});

test("CSS: no anywhere/break-all wrapping, dark mode, and @container layouts for flow, board, and app", () => {
  for (const rel of cssFiles) {
    const css = read(rel);
    assert.equal(/overflow-wrap:\s*anywhere/.test(css), false, `overflow-wrap: anywhere in ${rel}`);
    assert.equal(/word-break:\s*break-all/.test(css), false, `word-break: break-all in ${rel}`);
    if (/<table|\bth\s*\{/.test(css)) {
      assert.match(css, /th\s*\{[^}]*white-space:\s*nowrap/, `${rel} th must be nowrap`);
    }
  }
  const styles = read("public/styles.css");
  assert.match(styles, /\.flow-section\s*\{[^}]*container:\s*swarm-flow \/ inline-size/);
  assert.match(styles, /@container swarm-flow \(min-width: 920px\)/);
  assert.match(styles, /\.flow-step\.is-active/);
  assert.match(styles, /\.flow-step\.is-pass/);
  assert.match(styles, /\.flow-step\.is-warn/);
  assert.match(read("public/lib/relay-board.css"), /@container relay-board \(min-width: \d+px\)/);
  const app = read("public/app/relaydesk.css");
  assert.match(app, /color-scheme:\s*light dark;/);
  assert.match(app, /@media \(prefers-color-scheme: dark\)/);
  assert.match(app, /@container rd-main/);
  assert.match(app, /\.rd-banner\[hidden\]\s*\{\s*display:\s*none;/);
});

test("tone: no anthropomorphic verbs in shipped files, README, or worker source", () => {
  const banned = /\b(thinks|believes|knows|understands|wants|learns|remembers)\b/i;
  const files = [...htmlFiles, ...jsFiles, ...cssFiles, "README.md", "src/worker.ts", "src/signaling-core.ts"];
  for (const rel of files) {
    const match = read(rel).match(banned);
    assert.equal(match, null, `banned word "${match?.[0]}" in ${rel}`);
  }
});

test("package-lock has no airlock-proxy entries", () => {
  assert.equal((read("package-lock.json").match(/airlock-proxy/g) || []).length, 0);
});
