// Exercise the packaged Wasm without a Cloudflare account or network access.
import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { registerHooks } from "node:module";
import { DatabaseSync } from "node:sqlite";

const read = path => readFileSync(path, "utf8");
const platform = `
  export class WorkerEntrypoint {
    constructor(ctx, env) { this.ctx = ctx; this.env = env; }
  }
  export const tracing = { getActiveSpan() {}, withActiveSpan(_, fn) { return fn(); } };
`;
registerHooks({
  resolve(name, context, next) {
    if (name === "cloudflare:workers") {
      return { shortCircuit: true, url: "data:text/javascript," + encodeURIComponent(platform) };
    }
    return next(name, context);
  },
});
globalThis.addEventListener = () => {};

const db = new DatabaseSync(":memory:");
for (const migration of readdirSync("migrations").filter(name => name.endsWith(".sql")).sort()) {
  db.exec(read(`migrations/${migration}`));
}
class D1Database {
  prepare(sql) {
    const statement = db.prepare(sql);
    return {
      bind(...values) {
        this.args = Object.fromEntries(values.map((v, i) => ["?" + (i + 1), v]));
        return this;
      },
      run() {
        return { success: true, results: statement.all(this.args ?? {}) };
      },
    };
  }
  async batch(statements) {
    db.exec("BEGIN");
    try {
      const results = statements.map(s => s.run());
      db.exec("COMMIT");
      return results;
    } catch (error) {
      db.exec("ROLLBACK");
      console.error(error);
      throw error;
    }
  }
}

const fixtures = new Map([
  ["https://codex-reset.com/api/feed", "codex.json"],
  ["https://reset-tracker.com/feed.xml", "tracker.xml"],
  ["https://www.clauderesets.com/feed.xml", "claude.xml"],
  ["https://musecode-resets.com/rss/resets.xml", "musecode.xml"],
  ["https://theresetcompany.ai/api/v1/resets.json", "index.json"],
]);
const env = { DB: new D1Database(), WEBHOOK_URL: "https://receiver.example/hook", WEBHOOK_SECRET: "test" };
const posts = [];
let warmup = true;
const overrides = new Map();
let outage = false;
let stalled;
let requests = 0;
const indexTags = [];
globalThis.fetch = async (request, init) => {
  assert.equal(request.redirect, "manual");
  assert.ok(init.signal instanceof AbortSignal);
  assert.equal(request.headers.get("User-Agent"), "ResetRadar/0.1 (+https://github.com/TogetherWeOwn/reset-radar)");
  if (request.method === "POST") {
    assert.equal(request.url, env.WEBHOOK_URL);
    const body = await request.text();
    const timestamp = request.headers.get("X-Reset-Radar-Timestamp");
    const mac = createHmac("sha256", env.WEBHOOK_SECRET).update(timestamp + "." + body).digest("hex");
    assert.equal(request.headers.get("X-Reset-Radar-Signature"), "sha256=" + mac);
    assert.equal(request.headers.get("Idempotency-Key"), JSON.parse(body).id);
    assert.doesNotMatch(body, /https|private|untrusted|description|preview/);
    posts.push(JSON.parse(body));
    return new Response(null, {status: 204});
  }
  requests++;
  const file = fixtures.get(request.url);
  assert.ok(file);
  if (file === "index.json") {
    const tag = request.headers.get("If-None-Match");
    indexTags.push(tag);
    if (outage) return new Response(null, {status: 503});
    if (tag === '"index-1"') return new Response(null, {status: 304});
    return new Response(read("tests/fixtures/index.json"), {headers: {ETag: '"index-1"'}});
  }
  if (outage) {
    if (file === "codex.json") return new Response('{"events":');
    if (file === "tracker.xml") return Response.redirect("https://elsewhere.example/");
    if (file === "claude.xml") {
      return new Response(" ".repeat(512 * 1024) + "<rss><channel/></rss>");
    }
    stalled = init.signal;
    return new Response(new ReadableStream());
  }
  if (warmup && file === "claude.xml") return new Response(firstClaude);
  if (!warmup) return new Response(overrides.get(file) ?? read("tests/fixtures/" + file));
  return new Response(file.endsWith(".json") ? '{"events":[]}' : "<rss><channel/></rss>");
};

let firstClaude = "Warning: feed generation failed\n<rss><channel/></rss>";
let now = Date.parse("2026-12-28T11:55:00Z");
globalThis.Date = class extends Date {
  constructor(...args) { super(...(args.length ? args : [now])); }
  static now() { return now; }
};
const { default: Worker } = await import("../build/index.js");
const app = new Worker({}, env);
const tick = () => app.scheduled({ cron: "*/5 * * * *", scheduledTime: Date.now(), type: "scheduled" });
const get = path => app.fetch(new Request("https://worker.example" + path));
assert.equal((await get("/health")).status, 503);
await tick();
assert.equal((await get("/health")).status, 503);
assert.equal(posts.length, 0);
firstClaude = read("tests/fixtures/claude.xml").replace("28 Dec", "21 Dec").replace("news-1", "old");
now += 300_000;
await tick();
assert.equal((await (await get("/v1/events")).json()).events[0].effective_at, "2026-12-21T12:00:00Z");
assert.equal(posts.length, 0);
assert.equal((await get("/health")).status, 200);
warmup = false;
now += 300_000;
await Promise.all([tick(), tick()]);
assert.equal(requests, 15);
assert.deepEqual(indexTags, [null, '"index-1"', '"index-1"']);
assert.equal(posts.length, 4);
assert.equal(posts.filter(p => p.provider === "codex").length, 1);
const result = await (await get("/v1/current")).json();
assert.equal(result.events.length, 4);
assert.equal(result.sources.length, 5);
const page = await (await get("/v1/events?limit=1")).json();
assert.equal(page.events.length, 1);
assert.ok(page.next_cursor);
assert.ok(Array.isArray(page.events[0].evidence_urls));
assert.equal((await get("/v1/events?limit=0")).status, 400);
assert.equal((await app.fetch(new Request("https://worker.example/register", {method:"POST"}))).status, 405);
outage = true;
now += 300_000;
await tick();
assert.ok(stalled.aborted);
const stale = await (await get("/v1/current")).json();
assert.ok(stale.sources.every(s => s.stale));
assert.deepEqual(stale.events, result.events);
assert.equal(posts.length, 4);
outage = false;
const codex = JSON.parse(read("tests/fixtures/codex.json"));
const forecast = {id:"next", type:"prediction", effective_at:"2026-12-30T12:00:00Z"};
const announcement = {id:"plan", type:"announcement", effective_at:"2026-12-29T22:00:00Z"};
const advance = async signal => {
  overrides.set("codex.json", JSON.stringify({...codex, signal}));
  now += 300_000;
  await tick();
  return (await (await get("/v1/current")).json()).events;
};
codex.events.push(announcement, {id:"bad", type:"reset", effective_at:"invalid"});
overrides.set("claude.xml", read("tests/fixtures/claude.xml")
  .replace("news-1", "news-2").replace("12:00:00", "12:10:00")
  .replace("</channel>", "<item><title>X</title><title>Y</title></item><item><description><p>Text</p></description></item></channel>"));
const partial = await advance(forecast);
assert.equal(indexTags.at(-1), null);
assert.equal((await get("/health")).status, 503);
assert.equal(posts.length, 6);
assert.ok(partial.some(e => e.status === "predicted"));
codex.events.pop();
overrides.clear();
announcement.effective_at = "2026-12-29T18:00:00Z";
const updated = await advance(null);
assert.equal((await get("/health")).status, 200);
assert.ok(!updated.some(e => e.status === "predicted"));
assert.equal(updated.find(e => e.provider === "codex" && e.status === "announced").effective_at,
  announcement.effective_at);
await advance(null);
assert.equal(posts.length, 7);
assert.equal(new Set(posts.map(p => p.id)).size, 7);
assert.ok((await (await get("/v1/events")).json()).events.some(e => e.status === "predicted"));
announcement.effective_at = "2026-12-29T22:00:00Z";
await advance(forecast);
const restored = await advance({text:"no forecast"});
assert.equal(posts.length, 8);
assert.equal(new Set(posts.map(p => p.id)).size, 8);
assert.equal(posts.at(-1).effective_at, announcement.effective_at);
assert.ok(!restored.some(e => e.status === "predicted"));
const trackerPlan = time => overrides.set("tracker.xml",
  `<rss><channel><item><title>Codex weekly reset scheduled</title>
  <link>https://example.org/a</link><guid>a</guid><pubDate>${time}</pubDate></item></channel></rss>`);
const weekly = {id:"weekly", type:"announcement", scope:"weekly", effective_at:"2026-12-29T12:00:00Z"};
trackerPlan(weekly.effective_at);
await advance(null);
codex.events.push(weekly);
await advance(null);
assert.equal(posts.length, 9);
weekly.effective_at = "2026-12-29T11:55:00Z";
await advance(null);
trackerPlan(weekly.effective_at);
await advance(null);
const agreed = await advance(null);
assert.equal(agreed.find(e => e.scope === "weekly" && e.status === "announced").effective_at,
  weekly.effective_at);
assert.equal(posts.length, 10);
db.close();
console.log("Worker smoke passed. Ten signed alerts, outage recovery, partial feeds, withdrawal and rescheduling.");
