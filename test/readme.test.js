import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

// The configuration table must list exactly the variables src/config.js reads, so the README cannot drift from the code.
test("README configuration table = the variables src/config.js reads", () => {
  const code = readFileSync(new URL("../src/config.js", import.meta.url), "utf8");
  const readme = readFileSync(new URL("../README.md", import.meta.url), "utf8");
  const values = new Set(["NONE", "JWT_NKEY_FILE", "JWT_NKEY", "NKEY", "TOKEN", "USERNAME_PASSWORD", "ONE_WAY_TLS", "MUTUAL_TLS"]);
  const read = new Set([...code.matchAll(/env\.([A-Z][A-Z0-9_]+)/g)].map((m) => m[1]));
  for (const m of code.matchAll(/"([A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+)"/g)) if (!values.has(m[1])) read.add(m[1]);
  for (const m of code.matchAll(/\(env, "([A-Z][A-Z0-9_]*)"/g)) read.add(m[1]); // int(env, "PORT", ...) and the like
  const documented = new Set([...readme.matchAll(/^\| `([A-Z][A-Z0-9_]+)` \|/gm)].map((m) => m[1]));
  assert.deepEqual([...read].filter((v) => !documented.has(v)).sort(), [], "read by the code, missing from the README table");
  assert.deepEqual([...documented].filter((v) => !read.has(v)).sort(), [], "in the README table, not read by the code");
});

// The defaults in the table must be the ones the code uses (numbers passed to int(); durations to duration(), in ms).
test("README configuration table defaults = src/config.js defaults", () => {
  const code = readFileSync(new URL("../src/config.js", import.meta.url), "utf8");
  const readme = readFileSync(new URL("../README.md", import.meta.url), "utf8");
  const documented = Object.fromEntries([...readme.matchAll(/^\| `([A-Z][A-Z0-9_]+)` \| ([^|]*) \|/gm)].map((m) => [m[1], m[2].trim().replace(/`/g, "")]));
  const ms = { s: 1000, m: 60000 };
  const wrong = [];
  for (const [, name, value] of code.matchAll(/\bint\(env, "([A-Z_]+)", (\d+)/g)) {
    if (documented[name] !== value) wrong.push(`${name}: code ${value}, README ${documented[name]}`);
  }
  for (const [, name, value] of code.matchAll(/\bduration\(env, "([A-Z_]+)", (\d+)/g)) {
    const m = /^(\d+)([sm])$/.exec(documented[name] || "");
    if (!m || Number(m[1]) * ms[m[2]] !== Number(value)) wrong.push(`${name}: code ${value} ms, README ${documented[name]}`);
  }
  assert.deepEqual(wrong, []);
});

