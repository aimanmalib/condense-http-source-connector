// Helpers for test/e2e.mjs: the connector as a child process, HTTP calls, waiting, and reading what reached NATS and
// Kafka. Not part of `npm test`.
import { spawn, execFileSync } from "node:child_process";
import http from "node:http";
import net from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import assert from "node:assert/strict";

export { sleep };

let nextPort = 18000 + Math.floor(Math.random() * 2000);
export const freePort = () => nextPort++;

// Waits until `fn` resolves truthy. A check that throws (the test's own NATS client still reconnecting after a broker
// restart) counts as "not yet"; its last error is in the timeout message.
export async function until(what, fn, ms = 30000, every = 100) {
  const t0 = Date.now();
  let last = null;
  for (;;) {
    try {
      if (await fn()) return Date.now() - t0;
    } catch (err) {
      last = err;
    }
    if (Date.now() - t0 > ms) assert.fail(`timed out after ${ms} ms waiting for ${typeof what === "function" ? what() : what}${last ? ` (last error: ${last.message})` : ""}`);
    await sleep(every);
  }
}

// The connector as a child process with only the given settings (no .env, no inherited variables).
export function connector(env) {
  const port = env.PORT || String(freePort());
  const child = spawn(process.execPath, ["index.js"], { env: { PATH: process.env.PATH, PORT: port, ...env }, stdio: ["ignore", "pipe", "pipe"] });
  let out = "";
  child.stdout.on("data", (d) => (out += d));
  child.stderr.on("data", (d) => (out += d));
  const exited = new Promise((r) => child.on("exit", (code, signal) => r(code ?? signal)));
  const url = `http://127.0.0.1:${port}`;
  return {
    port,
    url,
    exited,
    log: () => out,
    term: () => child.kill("SIGTERM"),
    kill: () => (child.kill("SIGKILL"), exited),
    ready: (ms = 60000) => {
      let gone = null;
      exited.then((code) => (gone = code));
      return until(() => `connector ready on ${port}:\n${out}`, async () => {
        if (gone !== null) assert.fail(`the connector exited with ${gone} before it was ready:\n${out}`);
        return (await status(`${url}/readyz`)) === 200;
      }, ms);
    },
    stop: async () => {
      const t0 = Date.now();
      child.kill("SIGTERM");
      const code = await exited;
      return { code, ms: Date.now() - t0 };
    },
  };
}

export async function status(url) {
  try {
    const r = await fetch(url);
    await r.arrayBuffer();
    return r.status;
  } catch {
    return 0;
  }
}

// One POST with node:http (fetch would add headers of its own). Resolves {status, headers, body, ms}, or {status: 0,
// error} when the connection failed.
export function post(url, body, headers = {}) {
  return new Promise((resolve) => {
    const t0 = performance.now();
    const u = new URL(url);
    const req = http.request({ host: u.hostname, port: u.port, path: u.pathname + u.search, method: "POST", headers: { "content-length": Buffer.byteLength(body), ...headers } }, (res) => {
      const parts = [];
      res.on("data", (c) => parts.push(c));
      res.on("end", () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(parts).toString(), ms: performance.now() - t0 }));
      res.on("error", (error) => resolve({ status: 0, error }));
    });
    req.on("error", (error) => resolve({ status: 0, error, ms: performance.now() - t0 }));
    req.end(body);
  });
}

// A POST whose body is sent in two parts; `finish()` sends the rest. Used to hold a request in flight.
export function slowPost(url, body, headers = {}) {
  const u = new URL(url);
  let resolveAnswer;
  const answer = new Promise((r) => (resolveAnswer = r));
  const req = http.request({ host: u.hostname, port: u.port, path: u.pathname, method: "POST", headers: { "content-length": Buffer.byteLength(body), ...headers } }, (res) => {
    const parts = [];
    res.on("data", (c) => parts.push(c));
    res.on("end", () => resolveAnswer({ status: res.statusCode, body: Buffer.concat(parts).toString() }));
  });
  req.on("error", (error) => resolveAnswer({ status: 0, error }));
  const half = Math.floor(body.length / 2);
  req.write(body.slice(0, half));
  return { answer, finish: () => req.end(body.slice(half)) };
}

// Headers sent and one byte of a 1000-byte body, never more: resolves with the status line the server answered before
// the body (or "" when it waited for the body), within `ms`. The socket is returned open.
export function headersOnly(url, headers, ms = 1500) {
  const u = new URL(url);
  return new Promise((resolve) => {
    const s = net.connect(Number(u.port), u.hostname);
    let got = "";
    const done = () => resolve({ answer: got.split("\r\n")[0], socket: s });
    s.on("data", (d) => (got += d));
    s.on("error", () => {});
    s.on("close", done);
    setTimeout(done, ms);
    const lines = Object.entries({ host: "x", "content-length": "1000", ...headers }).map(([k, v]) => `${k}: ${v}`);
    s.write(`POST ${u.pathname} HTTP/1.1\r\n${lines.join("\r\n")}\r\n\r\n{`);
  });
}

export const docker = (...args) => execFileSync("docker", args, { stdio: ["ignore", "pipe", "pipe"] }).toString();

// Every message of a stream, in stream order: {seq, subject, data (Buffer), header(name)}.
export async function streamMessages(jsm, stream) {
  const info = await jsm.streams.info(stream);
  const out = [];
  for (let seq = info.state.first_seq; seq <= info.state.last_seq && info.state.messages > 0; seq++) {
    const m = await jsm.streams.getMessage(stream, { seq });
    out.push({ seq, subject: m.subject, data: Buffer.from(m.data), header: (name) => m.header?.get(name) || "" });
  }
  return out;
}

export const streamCount = async (jsm, stream) => (await jsm.streams.info(stream)).state.messages;

// Every message of a Kafka topic, read by a new consumer group from the beginning, once `n` have arrived and no more
// came for `quietMs`.
export async function topicMessages(kafka, topic, n, { ms = 60000, quietMs = 2000 } = {}) {
  const consumer = kafka.consumer({ groupId: `e2e-read-${topic}-${Date.now()}` });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  const out = [];
  let last = Date.now();
  await consumer.run({
    eachMessage: async ({ message, partition }) => {
      out.push({ ...message, partition });
      last = Date.now();
    },
  });
  await until(`${n} messages on ${topic} (have ${out.length})`, () => out.length >= n, ms);
  await until("no more messages", () => Date.now() - last > quietMs, ms);
  await consumer.disconnect();
  return out;
}

export const kafkaHeader = (m, name) => (m.headers?.[name] === undefined ? undefined : String(m.headers[name]));
