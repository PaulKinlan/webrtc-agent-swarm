import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  detectLanguage,
  highlightElement,
  tokenizeCode,
} from "../public/lib/syntax-highlight.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, "..");

describe("CSP-safe syntax highlighter and security invariants", () => {
  it("tokenizes JS + HTML setup snippets losslessly with expected token classes", () => {
    const sample = [
      "<!-- 1. Page HTML Setup (public/index.html) -->",
      '<form id="task-form" class="task-form">',
      '  <input id="task-title" type="text" required>',
      "</form>",
      "// Comparison and generic type must not misparse as HTML tags",
      "const active = clock < maxClock && retries >= 2;",
      'const channel = pc.createDataChannel("agent-crdt", { ordered: true });',
    ].join("\n");

    assert.equal(detectLanguage(sample), "js");
    const tokens = tokenizeCode(sample, "js");
    assert.equal(
      tokens.map((t) => t.value).join(""),
      sample
    );

    const types = new Set(tokens.map((t) => t.type));
    assert.ok(types.has("cm"));
    assert.ok(types.has("tag"));
    assert.ok(types.has("attr"));
    assert.ok(types.has("str"));
    assert.ok(types.has("kw"));
    assert.ok(types.has("num"));
    assert.ok(types.has("fn"));

    const maxClockToken = tokens.find((t) => t.value.includes("maxClock"));
    assert.equal(maxClockToken?.type, "plain");
  });

  it("tokenizes CRDT JSON snapshots losslessly", () => {
    const sample = JSON.stringify(
      {
        peerId: "peer-a",
        clock: 4,
        status: "completed",
        removed: false,
        error: "failed",
      },
      null,
      2
    );

    assert.equal(detectLanguage(sample), "json");
    const tokens = tokenizeCode(sample, "json");
    assert.equal(tokens.map((t) => t.value).join(""), sample);

    assert.ok(tokens.some((t) => t.type === "key" && t.value === '"peerId"'));
    assert.ok(tokens.some((t) => t.type === "ok" && t.value === '"peer-a"'));
    assert.ok(tokens.some((t) => t.type === "ok" && t.value === '"completed"'));
    assert.ok(tokens.some((t) => t.type === "deny" && t.value === '"failed"'));
    assert.ok(tokens.some((t) => t.type === "num" && t.value === "4"));
    assert.ok(tokens.some((t) => t.type === "kw" && t.value === "false"));
  });

  it("tokenizes WebRTC and DO signaling wire logs losslessly", () => {
    const sample = [
      '[12:00:01.000] [peer-a] [DO Guard 422] POST /api/room/demo-room/signal with "tasks" -> HTTP 422 REJECTED',
      '[12:00:02.000] [peer-a] [RTCDataChannel] Channel "agent-crdt" OPEN',
      "[12:00:03.000] [peer-a] [DO Verify] GET /api/room/demo-room/status -> serverTaskStorage=0",
    ].join("\n");

    assert.equal(detectLanguage(sample), "wire");
    const tokens = tokenizeCode(sample, "wire");
    assert.equal(tokens.map((t) => t.value).join(""), sample);

    assert.ok(tokens.some((t) => t.type === "deny" && t.value === "422"));
    assert.ok(tokens.some((t) => t.type === "ok" && t.value === "OPEN"));
    assert.ok(tokens.some((t) => t.type === "ok" && t.value === "serverTaskStorage=0"));
    assert.ok(tokens.some((t) => t.type === "str" && t.value.startsWith("/api/room/")));
  });

  it("highlights DOM elements via DocumentFragment without HTML string sinks", () => {
    /** @type {Array<{ kind: string, className?: string, text: string }>} */
    const rendered = [];
    const fakeDoc = {
      createDocumentFragment() {
        const nodes = [];
        return {
          nodes,
          appendChild(node) {
            nodes.push(node);
            return node;
          },
        };
      },
      createTextNode(data) {
        return { kind: "text", text: data };
      },
      createElement(tagName) {
        return { kind: tagName, className: "", textContent: "" };
      },
    };
    const fakeCodeEl = {
      textContent: 'const x = "ok";',
      dataset: { lang: "js" },
      ownerDocument: fakeDoc,
      replaceChildren(fragment) {
        rendered.length = 0;
        for (const n of fragment.nodes) {
          rendered.push({
            kind: n.kind,
            className: n.className,
            text: n.kind === "text" ? n.text : n.textContent,
          });
        }
      },
    };

    highlightElement(fakeCodeEl);
    assert.equal(fakeCodeEl.dataset.highlighted, "true");
    assert.equal(rendered.map((n) => n.text).join(""), 'const x = "ok";');
    assert.ok(rendered.some((n) => n.className === "hl-kw" && n.text === "const"));
    assert.ok(rendered.some((n) => n.className === "hl-str" && n.text === '"ok"'));
  });

  it("keeps client scripts, HTML, and worker free of unsafe HTML/script sinks", () => {
    const files = [
      "public/app.js",
      "public/lib/crdt-log.js",
      "public/lib/ice-stats.js",
      "public/lib/signaling-guard.js",
      "public/lib/syntax-highlight.js",
      "src/worker.ts",
      "src/signaling-core.ts",
    ];
    const jsSinkRe =
      /\b(innerHTML|outerHTML|insertAdjacentHTML|setHTMLUnsafe|createContextualFragment|document\.write|eval|Function)\b/;

    for (const rel of files) {
      const content = fs.readFileSync(path.join(root, rel), "utf8");
      assert.equal(jsSinkRe.test(content), false, `Unsafe sink detected in ${rel}`);
    }

    const html = fs.readFileSync(path.join(root, "public/index.html"), "utf8");
    assert.equal(/<[^>]*\s+on[a-z]+\s*=/i.test(html), false, "Inline event handler in index.html");
    assert.equal(/<script(?![^>]*\bsrc=)/i.test(html), false, "Inline <script> in index.html");
    assert.equal(/<[^>]*\bsrcdoc\s*=/i.test(html), false, "srcdoc attribute in index.html");
    assert.equal(/<svg[\s\S]*?<text\b/i.test(html), false, "Fixed <text> inside <svg> in index.html");

    const externalBlankLinks = html.match(/<a\b[^>]*target="_blank"[^>]*>/gi) || [];
    for (const tag of externalBlankLinks) {
      assert.match(tag, /rel="noopener noreferrer"/i, `Missing rel="noopener noreferrer" on ${tag}`);
    }

    const css = fs.readFileSync(path.join(root, "public/styles.css"), "utf8");
    assert.match(css, /@container\s+arch-diagram\b/, "Missing @container arch-diagram in styles.css");
    assert.match(css, /color-scheme:\s*light dark;/, "Missing color-scheme: light dark in styles.css");

    const appJs = fs.readFileSync(path.join(root, "public/app.js"), "utf8");
    assert.equal(/ui:dispatch-concurrent/.test(appJs), false, "Simulated postMessage shortcut must be removed");
    assert.match(appJs, /setAttribute\("sandbox"/, "Peer B iframe must carry a sandbox attribute");
  });

  it("enforces embed-ready CSP frame-ancestors and no-cache static headers in src/worker.ts", () => {
    const workerSrc = fs.readFileSync(path.join(root, "src/worker.ts"), "utf8");
    assert.match(
      workerSrc,
      /frame-ancestors 'self' https:\/\/aifoc\.us https:\/\/\*\.aifoc\.us http:\/\/localhost:\* http:\/\/127\.0\.0\.1:\*/
    );
    assert.equal(/X-Frame-Options/i.test(workerSrc), false);
    assert.match(workerSrc, /headers\.set\("Cache-Control",\s*noStore \? "no-store" : "no-cache"\)/);
  });
});
