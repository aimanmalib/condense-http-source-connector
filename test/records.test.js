import { test } from "node:test";
import assert from "node:assert/strict";
import { toRecords, fieldText, subjectToken, locate, arrayElements, BodyError } from "../src/records.js";
import { webhookDedupId, pollDedupId, Memory } from "../src/dedup.js";
import { createHash } from "node:crypto";

const B = (s) => Buffer.from(s);
const texts = (records) => records.map((r) => r.toString());
const status = (fn) => {
  try {
    fn();
  } catch (err) {
    assert.ok(err instanceof BodyError, err.message);
    return err.status;
  }
  return 0;
};

test("auto: ndjson content types give one record per non-empty line, CRLF and blank lines included", () => {
  for (const type of ["application/x-ndjson", "application/jsonl", "application/x-ndjson; charset=utf-8"]) {
    assert.deepEqual(texts(toRecords(B('{"a":1}\r\n\n  \n{"b":2}\n'), type, "auto", 10)), ['{"a":1}', '{"b":2}'], type);
  }
});

test("auto: application/json array gives exact text slices of each element", () => {
  const body = '[ {"id":12345678901234567890, "fuel":1.10,"s":"a,]}\\"b"} ,\n 2.50, "x", null,[1, [2]], {"z":{}} ]';
  assert.deepEqual(texts(toRecords(B(body), "application/json", "auto", 100)), [
    '{"id":12345678901234567890, "fuel":1.10,"s":"a,]}\\"b"}',
    "2.50",
    '"x"',
    "null",
    "[1, [2]]",
    '{"z":{}}',
  ]);
});

test("auto: application/json that is not an array is one record, bytes untouched", () => {
  const body = '{\n  "id": 12345678901234567890,\n  "v": 1.10\n}';
  assert.deepEqual(texts(toRecords(B(body), "application/json; charset=utf-8", "auto", 10)), [body]);
});

test("auto: any other content type (binary too) is one record, bytes untouched", () => {
  const bin = Buffer.from([0, 255, 10, 13, 0x7b]);
  const [r] = toRecords(bin, "application/octet-stream", "auto", 10);
  assert.ok(r.equals(bin));
  assert.deepEqual(texts(toRecords(B("[1,2]"), "text/plain", "auto", 10)), ["[1,2]"]);
  assert.deepEqual(texts(toRecords(B("[1,2]"), undefined, "auto", 10)), ["[1,2]"]);
});

test("forced formats ignore the content type; ndjson and json-array answer 400 when the body is not that", () => {
  assert.deepEqual(texts(toRecords(B('{"a":1}\n{"b":2}'), "text/plain", "ndjson", 10)), ['{"a":1}', '{"b":2}']);
  assert.deepEqual(texts(toRecords(B("[1,2]"), "text/plain", "json-array", 10)), ["1", "2"]);
  assert.deepEqual(texts(toRecords(B("[1,2]"), "application/json", "single", 10)), ["[1,2]"]);
  assert.equal(status(() => toRecords(B('{"a":1}\nnot json'), "", "ndjson", 10)), 400);
  assert.equal(status(() => toRecords(B('{"a":1}'), "", "json-array", 10)), 400);
  assert.equal(status(() => toRecords(B("[1,"), "", "json-array", 10)), 400);
  assert.equal(status(() => toRecords(B("{oops"), "application/json", "auto", 10)), 400);
  assert.equal(status(() => toRecords(B("not json"), "application/x-ndjson", "auto", 10)), 400);
});

test("empty body, zero records, too many records, invalid UTF-8 JSON", () => {
  assert.equal(status(() => toRecords(B(""), "", "single", 10)), 400);
  assert.equal(status(() => toRecords(B("[]"), "application/json", "auto", 10)), 400);
  assert.equal(status(() => toRecords(B("[1,2,3]"), "application/json", "auto", 2)), 413);
  assert.equal(status(() => toRecords(Buffer.from([0x5b, 0x22, 0xff, 0x22, 0x5d]), "application/json", "auto", 2)), 400);
  assert.equal(toRecords(B("[1,2]"), "application/json", "auto", 2).length, 2);
});

test("multi-byte UTF-8 survives slicing", () => {
  assert.deepEqual(texts(toRecords(B('["é ✓ 😀", {"k":"ü"}]'), "application/json", "auto", 10)), ['"é ✓ 😀"', '{"k":"ü"}']);
});

test("locate and arrayElements: nested paths, last duplicate key wins like JSON.parse", () => {
  const s = '{"a":{"b":[1,2]},"a2":3,"d":1,"d":2,"q":"x\\"y"}';
  const at = locate(s, ["a", "b"]);
  assert.equal(s.slice(...at), "[1,2]");
  assert.equal(s.slice(...locate(s, ["d"])), "2");
  assert.equal(locate(s, ["a", "zz"]), null);
  assert.equal(locate(s, ["a2", "x"]), null);
  assert.equal(arrayElements('{"a":1}'), null);
});

test("fieldText: strings and numbers at a dot path; big numbers kept as written; others null", () => {
  const r = B('{"vehicle":{"id":12345678901234567891,"name":"V 1"},"flag":true,"o":{}}');
  assert.equal(fieldText(r, ["vehicle", "id"]), "12345678901234567891");
  assert.equal(fieldText(r, ["vehicle", "name"]), "V 1");
  assert.equal(fieldText(r, ["flag"]), null);
  assert.equal(fieldText(r, ["o"]), null);
  assert.equal(fieldText(r, ["missing"]), null);
  assert.equal(fieldText(B("[1]"), ["a"]), null);
  assert.equal(fieldText(B("not json {"), ["a"]), null);
  assert.equal(fieldText(Buffer.from([0x7b, 0xff]), ["a"]), null);
  assert.equal(fieldText(r, null), null);
  assert.equal(fieldText('  {"id":"x"}', ["id"]), "x");
});

test("subject token: safe values as they are, anything else the first 16 hex digits of its SHA-256", () => {
  assert.equal(subjectToken("V-12_a"), "V-12_a");
  assert.equal(subjectToken("a".repeat(64)), "a".repeat(64));
  const hash = (s) => createHash("sha256").update(s).digest("hex").slice(0, 16);
  for (const v of ["a.b", "a b", "*", ">", "a".repeat(65), "ü", "", "1.5"]) assert.equal(subjectToken(v), hash(v), v);
});

test("dedup ids: webhook = sha256(key, index, bytes)[:32]; poll = sha256(id, text)[:32], plus the poll for POLL_EMIT=all", () => {
  const h = (s) => createHash("sha256").update(s).digest("hex").slice(0, 32);
  assert.equal(webhookDedupId("req-1", 4, Buffer.from('{"a":1}')), h('req-1\n4\n{"a":1}'));
  // A reused key with a different body is different records; the same body (a true retry) is the same.
  assert.notEqual(webhookDedupId("order-1", 0, Buffer.from('{"order":1}')), webhookDedupId("order-1", 0, Buffer.from('{"order":2}')));
  assert.equal(webhookDedupId("order-1", 0, Buffer.from('{"order":1}')), webhookDedupId("order-1", 0, Buffer.from('{"order":1}')));
  assert.notEqual(webhookDedupId("k", 0, Buffer.from("x")), webhookDedupId("k", 1, Buffer.from("x")));
  assert.equal(pollDedupId("V1", '{"a":1}'), h('V1\n{"a":1}'));
  assert.notEqual(pollDedupId("V1", '{"a":1}'), pollDedupId("V1", '{"a":2}'));
  assert.notEqual(pollDedupId("V1", "x"), pollDedupId("V2", "x"));
  assert.equal(pollDedupId("V1", "x", { at: 5, index: 2 }), h("V1\n5\n2\nx"));
  assert.notEqual(pollDedupId("V1", "x", { at: 5, index: 0 }), pollDedupId("V1", "x", { at: 6, index: 0 }));
});

test("ndjson: only empty lines and lines of spaces, tabs and CRs are skipped; anything else must be JSON", () => {
  assert.deepEqual(texts(toRecords(B('{"a":1}\n \t\r\n\r\n'), "application/x-ndjson", "auto", 10)), ['{"a":1}']);
  assert.equal(status(() => toRecords(Buffer.from('{"a":1}\n\xa0\n', "latin1"), "application/x-ndjson", "auto", 10)), 400);
  assert.equal(status(() => toRecords(Buffer.from('{"a":1}\n\x0c\n', "latin1"), "application/x-ndjson", "auto", 10)), 400);
});

test("MAX_RECORDS_PER_REQUEST is enforced while splitting: the element after the limit is never parsed", () => {
  // The broken tail lies after element max + 1: a limit applied after parsing everything would answer 400.
  assert.equal(status(() => toRecords(B("[1,2,3,4,{broken"), "application/json", "auto", 3)), 413);
  assert.equal(status(() => toRecords(B("[1,2,3,4,{broken"), "", "json-array", 3)), 413);
  assert.equal(status(() => toRecords(B("1\n2\n3\n4\n{broken\n"), "application/x-ndjson", "auto", 3)), 413);
  assert.equal(status(() => toRecords(B("[1,2,{broken"), "application/json", "auto", 3)), 400);
});

test("arrays are validated element by element: bad structure is 400, never a hang", () => {
  for (const bad of ['["abc', "[1 2]", "[1,,2]", "[1,]", "[1]x", '[{"a":[}]', "[", "[tru]", '["a\\"]']) {
    assert.equal(status(() => toRecords(B(bad), "application/json", "auto", 100)), 400, bad);
  }
  assert.deepEqual(texts(toRecords(B(' [ 1 , "a" ] \n'), "application/json", "auto", 100)), ["1", '"a"']);
});

test("memory: bounded, the id updated longest ago is forgotten first", () => {
  const m = new Memory(2);
  m.set("a", "1");
  m.set("b", "1");
  m.set("a", "2"); // a is now the newest
  m.set("c", "1");
  assert.equal(m.size, 2);
  assert.equal(m.get("b"), undefined);
  assert.equal(m.get("a"), "2");
  assert.equal(m.get("c"), "1");
});
