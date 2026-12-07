// Condense HTTP source connector: takes records over HTTP (a webhook, or polling an API) and stores them in NATS
// JetStream or Apache Kafka. A sender gets 2xx, and a polled record is remembered, only after the broker stored it.
import "dotenv/config";
import { readFileSync } from "node:fs";
import { loadConfig, ConfigError } from "./src/config.js";
import { Metrics, serveMetrics } from "./src/metrics.js";
import { publisher, PublishError } from "./src/publish.js";
import { webhookHandler, healthHandler, createWebhookServer } from "./src/webhook.js";
import { Poller } from "./src/poll.js";

const { version } = JSON.parse(readFileSync(new URL("./package.json", import.meta.url), "utf8"));
const log = (msg) => console.log(`[${new Date().toISOString()}] ${msg}`);

let cfg;
try {
  cfg = loadConfig(process.env, version);
} catch (err) {
  if (err instanceof ConfigError) {
    console.error(`config error: ${err.message}`);
    process.exit(2);
  }
  throw err;
}

for (const warning of cfg.warnings) log(`warning: ${warning}`);
const metrics = new Metrics(version);
const stopping = new AbortController(); // no new work from here on
const hard = new AbortController(); // the shutdown grace is over: what is still publishing gives up
let driver = null; // set once the broker, and the stream or topic, are there
let publishFn = null;
const publish = async (records, mode, signal) => {
  if (!publishFn) throw new PublishError("the broker connection is not set up yet");
  return publishFn(records, mode, signal);
};
const isReady = () => Boolean(driver?.isUp());

const handler = cfg.mode === "webhook" ? webhookHandler({ cfg: cfg.webhook, keyField: cfg.keyField, publish, metrics, log, isReady }) : healthHandler(isReady);
const server = createWebhookServer(handler, cfg.webhook?.requestTimeoutMs, cfg.webhook?.maxConnections ?? 0);
let poller = null;
let polling = null;

async function shutdown(signal) {
  if (stopping.signal.aborted) return;
  log(`${signal}: stopping; new requests get 503, in-flight ones have ${cfg.shutdownGraceMs} ms`);
  const deadline = Date.now() + cfg.shutdownGraceMs;
  stopping.abort();
  handler.stop();
  if (cfg.mode === "webhook") {
    await handler.drain(cfg.shutdownGraceMs);
  } else if (polling) {
    await Promise.race([polling, new Promise((r) => setTimeout(r, cfg.shutdownGraceMs))]);
  }
  hard.abort();
  // The poll in progress is cut by `hard` (both drivers stop between chunks or windows and during one); waiting for it
  // is still bounded, by what is left of the grace (at least 1 s).
  if (polling) await Promise.race([polling.catch(() => undefined), new Promise((r) => setTimeout(r, Math.max(1000, deadline - Date.now())).unref())]);
  const held = poller?.held() ?? 0;
  if (held) log(`${held} polled record(s) the broker had not taken are dropped: they were held in memory only`);
  server.close();
  server.closeIdleConnections();
  setTimeout(() => server.closeAllConnections(), 1000).unref();
  // Closing the broker connection gets what is left of the grace (at least 1 s): a broker that is down cannot hold it up.
  if (driver) await driver.close(Math.max(1000, deadline - Date.now()));
  log("stopped");
  process.exit(0);
}
process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));

async function main() {
  if (cfg.metrics.port) {
    await serveMetrics(cfg.metrics.port, metrics, cfg.metrics.host);
    log(`metrics on :${cfg.metrics.port}/metrics`);
  }
  // The listener is up first, so /healthz answers and data is refused with 503 while the broker is being reached.
  await new Promise((resolve, reject) => {
    server.once("error", (err) => reject(new Error(`listener on port ${cfg.port}: ${err.code || err.message}`)));
    server.listen(cfg.port, resolve);
  });
  log(`listening on :${cfg.port}: ${cfg.mode === "webhook" ? `POST ${cfg.webhook.path}, ` : ""}GET /healthz, GET /readyz`);
  // Only the client of the broker in use is loaded.
  const { connect } = cfg.output === "nats" ? { connect: (await import("./src/publish-nats.js")).natsDriver } : { connect: (await import("./src/publish-kafka.js")).kafkaDriver };
  const d = await connect({ cfg, log, metrics, signal: stopping.signal });
  publishFn = publisher(d, cfg.publish, { metrics, log });
  driver = d;
  if (stopping.signal.aborted) return;
  if (cfg.mode === "poll") {
    const p = cfg.poll;
    poller = new Poller({ cfg: p, keyField: cfg.keyField, publish, log, metrics });
    log(`polling ${p.method} ${p.safeUrl} every ${p.intervalMs / 1000} s${p.idField ? `, ids at ${p.idField.join(".")}, emitting ${p.emit}` : ""}`);
    polling = poller.run(stopping.signal, hard.signal);
    await polling;
  }
}

main().catch((err) => {
  if (stopping.signal.aborted) return;
  console.error(`fatal: ${err.message}`);
  process.exit(1);
});
