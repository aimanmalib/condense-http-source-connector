// Shared by the webhook unit tests: a webhook on a random port with a fake publisher, and raw-socket helpers.
import http from "node:http";
import net from "node:net";
import { loadConfig } from "../src/config.js";
import { webhookHandler, createWebhookServer } from "../src/webhook.js";
import { Metrics } from "../src/metrics.js";

// Test secrets are built at run time so a secret scanner does not take them for real ones.
export const TOKEN = ["tok", "en", "-for", "-tests"].join("");
export const SECRET = ["hm", "ac", "-for", "-tests"].join("");
const base = { NATS_URL: "nats://x:4222", STREAM_NAME: "S", NATS_SUBJECT: "in" };
export const NOW = 1_800_000_000_000;

// A webhook on a random port with a fake publisher. `publish` decides what the broker does with each call.
// `now` defaults to a fixed time; tests about the log pass a clock that moves.
export async function start(env = {}, { publish, ready = () => true, keyField, now = () => NOW } = {}) {
  const cfg = loadConfig({ ...base, WEBHOOK_TOKEN: TOKEN, ...env });
  const calls = [];
  const logs = [];
  const metrics = new Metrics("t");
  const fake = async (records, mode, signal) => {
    calls.push({ records, mode });
    if (publish) return publish(records, signal);
  };
  const handler = webhookHandler({ cfg: cfg.webhook, keyField: keyField ?? cfg.keyField, publish: fake, metrics, log: (m) => logs.push(m), isReady: ready, now });
  const server = createWebhookServer(handler, cfg.webhook.requestTimeoutMs, cfg.webhook.maxConnections);
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  const port = server.address().port;
  const send = (body, headers = {}, { method = "POST", path = cfg.webhook.path } = {}) =>
    new Promise((resolve, reject) => {
      const req = http.request({ host: "127.0.0.1", port, path, method, headers: { authorization: `Bearer ${TOKEN}`, ...headers } }, (res) => {
        const parts = [];
        res.on("data", (c) => parts.push(c));
        res.on("end", () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(parts).toString() }));
      });
      req.on("error", reject);
      if (body !== undefined) req.end(body);
      else req.end();
    });
  const close = () => new Promise((r) => (server.closeAllConnections(), server.close(r)));
  return { cfg, calls, logs, metrics, handler, server, port, send, close };
}

export const json = { "content-type": "application/json" };
// A clock that moves 1.5 s per reading, so every refused request gets its own log line.
export const moving = () => {
  let n = 0;
  return () => NOW + 1500 * n++;
};

// Headers sent, body never finished: resolves with the status line if the server answers anyway, within `ms`.
export function headersOnly(port, headers, ms = 1500) {
  return new Promise((resolve) => {
    const s = net.connect(port, "127.0.0.1");
    let got = "";
    s.on("data", (d) => (got += d));
    s.on("error", () => {});
    s.on("close", () => resolve({ answer: got.split("\r\n")[0], socket: s }));
    setTimeout(() => resolve({ answer: got.split("\r\n")[0], socket: s }), ms);
    const lines = Object.entries({ host: "x", "content-length": "1000", ...headers }).map(([k, v]) => `${k}: ${v}`);
    s.write(`POST / HTTP/1.1\r\n${lines.join("\r\n")}\r\n\r\n{`);
  });
}
