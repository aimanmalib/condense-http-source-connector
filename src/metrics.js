// Prometheus metrics, served on METRICS_PORT when it is set (off by default; never the webhook port, so a scraper does
// not need to reach the public listener and the public listener does not reveal counts).
//   GET /metrics  Prometheus text format
import http from "node:http";

const P = "condense_http_source";
const label = (v) => String(v).replace(/\\/g, "\\\\").replace(/"/g, '\\"').replace(/\n/g, "\\n");

export class Metrics {
  constructor(version, now = () => Date.now()) {
    this.version = version;
    this.now = now;
    this.up = false;
    this.publishedByMode = new Map(); // mode -> records
    this.requests = new Map(); // webhook answer status -> count
    this.polls = new Map(); // ok | not_modified | failed -> count
    this.droppedByReason = new Map(); // reason -> records
    this.publishFailures = 0;
    this.kafkaSends = 0; // produce calls to Kafka; with group commit, fewer than requests
    this.lastPublish = 0;
  }

  published(mode, n) {
    this.publishedByMode.set(mode, (this.publishedByMode.get(mode) || 0) + n);
    this.lastPublish = this.now() / 1000;
  }

  dropped(reason) {
    this.droppedByReason.set(reason, (this.droppedByReason.get(reason) || 0) + 1);
  }

  publishFailed() {
    this.publishFailures += 1;
  }

  request(status) {
    this.requests.set(status, (this.requests.get(status) || 0) + 1);
  }

  poll(outcome) {
    this.polls.set(outcome, (this.polls.get(outcome) || 0) + 1);
  }

  render() {
    const out = [];
    const gauge = (name, help, value) => out.push(`# HELP ${P}_${name} ${help}`, `# TYPE ${P}_${name} gauge`, `${P}_${name} ${value}`);
    const counter = (name, help, map, key) => {
      out.push(`# HELP ${P}_${name} ${help}`, `# TYPE ${P}_${name} counter`);
      for (const [k, v] of map) out.push(`${P}_${name}{${key}="${label(k)}"} ${v}`);
    };
    out.push(`# HELP ${P}_info Connector version.`, `# TYPE ${P}_info gauge`, `${P}_info{version="${label(this.version)}"} 1`);
    gauge("up", "1 while the broker connection is up.", this.up ? 1 : 0);
    counter("records_published_total", "Records the broker confirmed as stored (NATS duplicates included).", this.publishedByMode, "mode");
    counter("records_dropped_total", "Polled records dropped because the broker will never take them.", this.droppedByReason, "reason");
    counter("requests_total", "Webhook answers by HTTP status.", this.requests, "status");
    counter("polls_total", "Polls by outcome.", this.polls, "outcome");
    out.push(`# HELP ${P}_publish_failures_total Requests or polls whose records could not all be stored after every retry.`, `# TYPE ${P}_publish_failures_total counter`, `${P}_publish_failures_total ${this.publishFailures}`);
    out.push(`# HELP ${P}_kafka_sends_total Produce calls to Kafka (requests sent together count once; a split counts each half).`, `# TYPE ${P}_kafka_sends_total counter`, `${P}_kafka_sends_total ${this.kafkaSends}`);
    gauge("last_publish_timestamp_seconds", "Unix time of the last successful publish.", this.lastPublish);
    return out.join("\n") + "\n";
  }
}

export function serveMetrics(port, metrics, host = "0.0.0.0") {
  const server = http.createServer((req, res) => {
    if (req.method !== "GET") res.writeHead(405, { allow: "GET" }).end();
    else if (req.url === "/metrics") res.writeHead(200, { "content-type": "text/plain; version=0.0.4" }).end(metrics.render());
    else res.writeHead(404).end();
  });
  return new Promise((resolve, reject) => {
    server.once("error", (err) => reject(new Error(`metrics server on ${host}:${port}: ${err.code || err.message}`)));
    server.listen(port, host, () => resolve(server));
  });
}
