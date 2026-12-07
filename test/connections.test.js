// Webhook: what is checked before the body, and how bodies, publishing slots and connections are bounded.
import { test } from "node:test";
import assert from "node:assert/strict";
import net from "node:net";
import { sign } from "../src/sign.js";
import { TOKEN, SECRET, NOW, json, start, headersOnly } from "./webhook-lib.mjs";

test("authentication from the headers is checked before the body is read", async (t) => {
  const w = await start({ HMAC_SECRET: SECRET }, { now: () => Date.now() });
  t.after(w.close);
  const good = sign(SECRET, "x", "", Date.now());
  const forged = `t=${Math.floor(Date.now() / 1000)},v1=${"0".repeat(64)}`;
  const cases = {
    "no token": { "x-signature": good },
    "wrong token": { authorization: `Bearer ${TOKEN}x`, "x-signature": good },
    "no signature": { authorization: `Bearer ${TOKEN}` },
    "malformed signature": { authorization: `Bearer ${TOKEN}`, "x-signature": "t=1,v1=zz" },
    "stale signature": { authorization: `Bearer ${TOKEN}`, "x-signature": sign(SECRET, "x", "", Date.now() - 600000) },
  };
  for (const [name, h] of Object.entries(cases)) {
    const { answer, socket } = await headersOnly(w.port, h);
    socket.destroy();
    assert.equal(answer, "HTTP/1.1 401 Unauthorized", `${name}: not refused before the body`);
  }
  // A well-formed, fresh signature with the right token gets to send its body: no answer while it is incomplete.
  const { answer, socket } = await headersOnly(w.port, { authorization: `Bearer ${TOKEN}`, "x-signature": forged }, 300);
  socket.destroy();
  assert.equal(answer, "");
});

test("unauthenticated slow bodies take no publishing slot: a signed request still gets 200 (MAX_IN_FLIGHT counts publishing only)", async (t) => {
  const w = await start({ WEBHOOK_TOKEN: "", HMAC_SECRET: SECRET, MAX_IN_FLIGHT: "2" }, { now: () => Date.now() });
  t.after(w.close);
  const forged = `t=${Math.floor(Date.now() / 1000)},v1=${"0".repeat(64)}`; // passes the header check, not the HMAC
  const slow = await Promise.all(Array.from({ length: 4 }, () => headersOnly(w.port, { "x-signature": forged }, 200)));
  assert.ok(slow.every((x) => x.answer === ""), "a slow body was answered");
  assert.equal(w.handler.active(), 4);
  assert.equal(w.handler.inFlight(), 0);
  const body = '{"a":1}';
  const r = await w.send(body, { ...json, authorization: "", "x-signature": sign(SECRET, body, "", Date.now()) });
  slow.forEach((x) => x.socket.destroy());
  assert.equal(r.status, 200, `a signed request answered ${r.status} while 4 unauthenticated bodies were open`);
});

test("idle and slow-header connections do not lock signed senders out (no connection cap by default)", async (t) => {
  const w = await start({ WEBHOOK_TOKEN: "", HMAC_SECRET: SECRET }, { now: () => Date.now() });
  t.after(w.close);
  const sockets = [];
  for (let i = 0; i < 150; i++) {
    const s = net.connect(w.port, "127.0.0.1");
    s.on("error", () => {});
    if (i % 3 === 0) s.write("POST / HTTP/1.1\r\nHost: x\r\n"); // headers never finished
    sockets.push(s);
  }
  await new Promise((r) => setTimeout(r, 300));
  const body = '{"a":1}';
  const answers = await Promise.all(Array.from({ length: 20 }, () => w.send(body, { ...json, authorization: "", "x-signature": sign(SECRET, body, "", Date.now()) })));
  sockets.forEach((s) => s.destroy());
  assert.deepEqual([...new Set(answers.map((a) => a.status))], [200]);
});

test("MAX_READING bounds bodies being read: one more gets 503 + Retry-After 1, before its body", async (t) => {
  const w = await start({ WEBHOOK_TOKEN: "", HMAC_SECRET: SECRET, MAX_READING: "2" }, { now: () => Date.now() });
  t.after(w.close);
  const forged = `t=${Math.floor(Date.now() / 1000)},v1=${"0".repeat(64)}`;
  const slow = await Promise.all([1, 2].map(() => headersOnly(w.port, { "x-signature": forged }, 200)));
  assert.equal(w.handler.reading(), 2);
  const third = await headersOnly(w.port, { "x-signature": forged }, 1000);
  slow.forEach((x) => x.socket.destroy());
  third.socket.destroy();
  assert.equal(third.answer, "HTTP/1.1 503 Service Unavailable");
  await new Promise((r) => setTimeout(r, 100));
  assert.equal(w.handler.reading(), 0, "a reading slot was not given back when the client went away");
  const body = '{"a":1}';
  assert.equal((await w.send(body, { ...json, authorization: "", "x-signature": sign(SECRET, body, "", Date.now()) })).status, 200);
});

test("Expect: 100-continue: a request that fails the checks before the body gets its 401, not 100 Continue", async (t) => {
  const w = await start({}, { now: () => Date.now() });
  t.after(w.close);
  const bad = await headersOnly(w.port, { authorization: "Bearer nope", expect: "100-continue" }, 500);
  bad.socket.destroy();
  assert.equal(bad.answer, "HTTP/1.1 401 Unauthorized");
  const good = await headersOnly(w.port, { authorization: `Bearer ${TOKEN}`, expect: "100-continue" }, 300);
  good.socket.destroy();
  assert.equal(good.answer, "HTTP/1.1 100 Continue");
});

test("MAX_CONNECTIONS, when set, caps open connections", async (t) => {
  const w = await start({ MAX_CONNECTIONS: "2" });
  t.after(w.close);
  assert.equal(w.server.maxConnections, 2);
  const open = await Promise.all([1, 2].map(() => headersOnly(w.port, { authorization: `Bearer ${TOKEN}` }, 200)));
  const third = await headersOnly(w.port, { authorization: `Bearer ${TOKEN}` }, 1000);
  open.forEach((x) => x.socket.destroy());
  assert.equal(third.answer, "");
  assert.ok(third.socket.destroyed, "the connection beyond MAX_CONNECTIONS stayed open");
});

test("401 log lines: at most one per second, with the count of those left out", async (t) => {
  let clock = NOW;
  const w = await start({}, { now: () => clock });
  t.after(w.close);
  for (let i = 0; i < 5; i++) await w.send("x", { authorization: "Bearer nope" });
  assert.equal(w.logs.filter((l) => l.startsWith("401")).length, 1);
  clock += 1000;
  await w.send("x", { authorization: "" });
  const lines = w.logs.filter((l) => l.startsWith("401"));
  assert.equal(lines.length, 2);
  assert.match(lines[1], /no bearer token \(and 4 more 401s since the last line\)/);
});

test("reading slots come back: aborted and timed-out bodies leave MAX_READING at 0, then a request is served", async (t) => {
  const w = await start({ MAX_READING: "3", REQUEST_TIMEOUT_MS: "800" });
  t.after(w.close);
  const aborted = await Promise.all(Array.from({ length: 3 }, () => headersOnly(w.port, { authorization: `Bearer ${TOKEN}`, "content-length": "10" }, 100)));
  aborted.forEach((x) => x.socket.destroy());
  await new Promise((r) => setTimeout(r, 100));
  assert.equal(w.handler.reading(), 0, "an aborted body kept its reading slot");
  const slow = await Promise.all(Array.from({ length: 3 }, () => headersOnly(w.port, { authorization: `Bearer ${TOKEN}`, "content-length": "10" }, 200)));
  assert.equal(w.handler.reading(), 3);
  const fourth = await headersOnly(w.port, { authorization: `Bearer ${TOKEN}`, "content-length": "10" }, 300);
  fourth.socket.destroy();
  assert.equal(fourth.answer, "HTTP/1.1 503 Service Unavailable");
  await new Promise((r) => setTimeout(r, 1000)); // past REQUEST_TIMEOUT_MS: the slow ones get 408
  slow.forEach((x) => x.socket.destroy());
  assert.equal(w.handler.reading(), 0, "a timed-out body kept its reading slot");
  assert.equal(w.handler.active(), 0);
  assert.equal((await w.send('{"ok":1}', json)).status, 200);
});
