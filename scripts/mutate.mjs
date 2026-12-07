// Mutation checks: removes one guarantee from a COPY of the connector, so a test can be shown to fail without it.
//   cp -r . /tmp/mut && node scripts/mutate.mjs /tmp/mut a && (cd /tmp/mut && npm test; E2E_STEPS=2 node test/e2e.mjs)
// Each name below lists the end-to-end step that must then fail (CONTRIBUTING.md has the table). Exits 3 when a text to
// change is no longer in the code (update the case with the code). Never run it on your working tree.
import { readFileSync, writeFileSync, realpathSync } from "node:fs";

const [dir, name] = process.argv.slice(2);
const M = {
  // a: answer 200 before the publish is awaited (step 2)
  a: [["src/webhook.js", 'const outcome = await Promise.race([publish(records, "webhook", hardStop.signal).then(() => "stored", (err) => err), stopped]);', 'publish(records, "webhook", hardStop.signal).catch(() => undefined); const outcome = "stored";']],
  // b: webhook dedup id without the record bytes (step 9)
  b: [["src/dedup.js", "update(`${key}\\n${index}\\n`).update(bytes)", "update(`${key}\\n${index}\\n`)"]],
  // c: skip the HMAC check after the body (step 7)
  c: [["src/auth.js", "  if (!cfg.hmacSecret) return null;\n  return verify(", "  return null;\n  return verify("]],
  // d2: a failed poll batch treated as stored (step 6)
  d2: [["src/poll.js", "          batch.items = part.concat(items.slice(i));\n          return false;", "          this.#remember(part);\n          batch.items = items.slice(i);\n          return false;"]],
  // e: MAX_IN_FLIGHT counts body reads (step 10)
  e: [["src/webhook.js", "    if (publishing >= cfg.maxInFlight) return refuse(req, res, 429", "    if (active >= cfg.maxInFlight) return refuse(req, res, 429"]],
  // h: a connection cap of 128 again, MAX_READING not enforced (step 19)
  h: [
    ["src/config.js", 'maxConnections: int(env, "MAX_CONNECTIONS", 0, 0, 1000000)', 'maxConnections: int(env, "MAX_CONNECTIONS", 128, 0, 1000000)'],
    ["src/webhook.js", "    if (reading >= cfg.maxReading) return refuse(", "    if (false) return refuse("],
  ],
  // i: no size check before publishing to NATS (step 17)
  i: [["src/publish-nats.js", "  if (rejected.length) {\n    const err = new SendError(`NATS: record(s)", "  if (false) {\n    const err = new SendError(`NATS: record(s)"]],
  // k: one Kafka send per request whatever its size, no halving (steps 16 and 21)
  k: [
    ["src/publish-kafka.js", "    let todo = chunks(records, limit);", "    let todo = [[0, records.length]];"],
    ["src/publish-kafka.js", "        if (b - a === 1) throw new SendError(", "        if (true) throw new SendError("],
  ],
  // l: one publish for a whole poll response (unit test; step 22 when the broker is slower than in CI)
  l: [["src/poll.js", "        part = items.slice(i, Math.min(items.length, i + this.cfg.sliceRecords));", "        part = items.slice(i);"]],
  // m: no second read of the stream's max_msg_size (unit test; step 24)
  m: [["src/publish-nats.js", "      if (!err.byStream || !refresh || Date.now() - lastRefresh < 1000) throw err;", "      throw err;"]],
  // n: the lowered Kafka batch size is forgotten after each request (step 23)
  n: [["src/publish-kafka.js", "  let limit = batchBytes;\n  return async function send(records, signal) {\n", "  return async function send(records, signal) {\n    let limit = batchBytes;\n"]],
  // o: shutdown does not cut a Kafka chunk in flight (unit test)
  o: [["src/publish-kafka.js", "const outcome = await Promise.race([sending, late, stop]);", "const outcome = await Promise.race([sending, late]);"]],
  // f, g: the two precautions that could not be shown to matter (README, "How the guarantee works")
  f: [["src/publish-kafka.js", "    idempotent: false,", "    idempotent: true,"], ["src/publish-kafka.js", "    retry: { retries: 0 },", "    retry: { retries: 1 },"]],
  g: [["src/publish-nats.js", "      await Promise.race([nc.drain().catch(() => undefined), late]);", "      await nc.drain().catch(() => undefined);"]],
};

if (!M[name] || !dir) {
  console.error(`usage: node scripts/mutate.mjs <copy of the repo> <${Object.keys(M).join("|")}>`);
  process.exit(2);
}
if (realpathSync(dir) === realpathSync(new URL("..", import.meta.url))) {
  console.error("refusing to change the working tree: give a copy");
  process.exit(2);
}
for (const [file, from, to] of M[name]) {
  const path = `${dir}/${file}`;
  const text = readFileSync(path, "utf8");
  if (text.split(from).length !== 2) {
    console.error(`mutation ${name}: text not found exactly once in ${file}`);
    process.exit(3);
  }
  writeFileSync(path, text.replace(from, to));
  console.log(`mutation ${name} applied to ${file}`);
}
