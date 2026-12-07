// Turns a request or response body into records, and reads fields out of a record, without re-serialising anything:
// every record is the exact bytes (or the exact text slice of a JSON array element) that arrived, so numbers beyond
// 2^53, "1.10" and key order reach the broker as written. Network-free; driven by test/records.test.js.
import { createHash } from "node:crypto";
import { isUtf8 } from "node:buffer";

export class BodyError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

const WS = new Set([" ", "\t", "\n", "\r"]);
const skipWs = (s, i) => {
  while (i < s.length && WS.has(s[i])) i++;
  return i;
};

// End (exclusive) of the JSON value that starts at s[i]. The scan knows strings and nesting, nothing more: callers
// either scan text that JSON.parse accepted, or JSON.parse the slice it returns. It never runs past the end of `s`.
function skipValue(s, i) {
  const c = s[i];
  if (c === '"') {
    for (i++; i < s.length && s[i] !== '"'; i++) if (s[i] === "\\") i++;
    return Math.min(i + 1, s.length);
  }
  if (c === "{" || c === "[") {
    let depth = 0;
    for (; i < s.length; i++) {
      const d = s[i];
      if (d === '"') i = skipValue(s, i) - 1;
      else if (d === "{" || d === "[") depth++;
      else if ((d === "}" || d === "]") && --depth === 0) return i + 1;
    }
    return i;
  }
  while (i < s.length && !WS.has(s[i]) && s[i] !== "," && s[i] !== "]" && s[i] !== "}") i++;
  return i;
}

// [start, end] of the value at `path` (a list of object keys) in valid JSON text `s`, or null. A key that appears twice
// resolves to the last one, as JSON.parse does.
export function locate(s, path) {
  let i = skipWs(s, 0);
  for (const key of path) {
    if (s[i] !== "{") return null;
    let found = null;
    i = skipWs(s, i + 1);
    while (s[i] !== "}") {
      const keyEnd = skipValue(s, i);
      const k = JSON.parse(s.slice(i, keyEnd));
      const valueStart = skipWs(s, skipWs(s, keyEnd) + 1); // past the colon
      const valueEnd = skipValue(s, valueStart);
      if (k === key) found = valueStart;
      i = skipWs(s, valueEnd);
      if (s[i] === ",") i = skipWs(s, i + 1);
    }
    if (found === null) return null;
    i = found;
  }
  return [i, skipValue(s, i)];
}

const parses = (text) => {
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
};

// Text of a JSON array's elements, or null when `text` is valid JSON but not an array. Throws SyntaxError on invalid
// JSON, and BodyError 413 as soon as it meets element max + 1: the elements are validated and sliced one at a time, so
// a body of a million tiny elements is refused without parsing the rest of it.
export function arrayElements(text, max = Infinity) {
  let i = skipWs(text, 0);
  if (text[i] !== "[") {
    JSON.parse(text);
    return null;
  }
  const out = [];
  i = skipWs(text, i + 1);
  while (text[i] !== "]") {
    if (out.length === max) throw new BodyError(413, `more than MAX_RECORDS_PER_REQUEST (${max}) records`);
    const end = skipValue(text, i);
    if (end === i) throw new SyntaxError(`unexpected "${text[i] ?? "end"}" at ${i}`);
    const part = text.slice(i, end);
    JSON.parse(part); // the scan only found where the element ends; this checks it is JSON
    out.push(part);
    i = skipWs(text, end);
    if (text[i] === ",") {
      i = skipWs(text, i + 1);
      if (text[i] === "]") throw new SyntaxError(`trailing comma at ${i}`);
    } else if (text[i] !== "]") throw new SyntaxError(`expected "," or "]" at ${i}`);
  }
  if (skipWs(text, i + 1) !== text.length) throw new SyntaxError("text after the array");
  return out;
}

const NDJSON_TYPES = ["application/x-ndjson", "application/jsonl", "application/x-jsonlines", "application/jsonlines"];
const mediaType = (contentType) => (contentType || "").split(";")[0].trim().toLowerCase();

function utf8(body) {
  if (!isUtf8(body)) throw new BodyError(400, "body is not valid UTF-8 JSON");
  return body.toString("utf8");
}

// Only an empty line, or one of spaces, tabs and carriage returns, is skipped; any other line must be JSON.
const blank = (line) => line.every((b) => b === 0x20 || b === 0x09 || b === 0x0d);

function ndjson(body, max) {
  const out = [];
  let start = 0;
  // Split on the bytes: a line is a byte range of the body, so nothing is re-encoded.
  while (start <= body.length) {
    let end = body.indexOf(0x0a, start);
    if (end === -1) end = body.length;
    const line = body.subarray(start, end);
    if (!blank(line)) {
      if (out.length === max) throw new BodyError(413, `more than MAX_RECORDS_PER_REQUEST (${max}) records`);
      const record = line[line.length - 1] === 0x0d ? line.subarray(0, -1) : line;
      if (!parses(utf8(record))) throw new BodyError(400, `line ${out.length + 1} of the ndjson body is not JSON`);
      out.push(record);
    }
    start = end + 1;
  }
  return out;
}

function jsonArray(body, max) {
  let parts;
  try {
    parts = arrayElements(utf8(body), max);
  } catch (err) {
    if (err instanceof BodyError) throw err;
    throw new BodyError(400, "body is not valid JSON");
  }
  if (!parts) throw new BodyError(400, "body is JSON but not an array");
  return parts.map((p) => Buffer.from(p, "utf8"));
}

// Records of one request body (already inflated). `format` = BODY_FORMAT.
export function toRecords(body, contentType, format, maxRecords) {
  if (!body.length) throw new BodyError(400, "empty body");
  const type = mediaType(contentType);
  let records;
  if (format === "ndjson" || (format === "auto" && NDJSON_TYPES.includes(type))) records = ndjson(body, maxRecords);
  else if (format === "json-array") records = jsonArray(body, maxRecords);
  else if (format === "auto" && type === "application/json") {
    const text = utf8(body);
    let parts;
    try {
      parts = arrayElements(text, maxRecords);
    } catch (err) {
      if (err instanceof BodyError) throw err;
      throw new BodyError(400, "body is not valid JSON");
    }
    records = parts ? parts.map((p) => Buffer.from(p, "utf8")) : [body];
  } else records = [body];
  if (!records.length) throw new BodyError(400, "no records in the body");
  return records;
}

// The text of a string or number at `path` in a record, or null (no field, another type, not a JSON object). Numbers
// are read from the text, so 12345678901234567891 stays itself instead of becoming 12345678901234567000.
export function fieldText(record, path) {
  if (!path) return null;
  const buf = Buffer.isBuffer(record) ? record : Buffer.from(record);
  let i = 0;
  while (i < buf.length && (buf[i] === 0x20 || buf[i] === 0x09 || buf[i] === 0x0a || buf[i] === 0x0d)) i++;
  if (buf[i] !== 0x7b || !isUtf8(buf)) return null; // only a JSON object has fields
  const text = buf.toString("utf8");
  if (!parses(text)) return null;
  const at = locate(text, path);
  if (!at) return null;
  const raw = text.slice(at[0], at[1]);
  if (raw[0] === '"') return JSON.parse(raw);
  return /^-?\d/.test(raw) ? raw : null;
}

export const sha256hex = (s) => createHash("sha256").update(s).digest("hex");

// One NATS subject token for a key value: the value itself when it is a safe token, else a short stable hash.
export function subjectToken(value) {
  return /^[A-Za-z0-9_-]{1,64}$/.test(value) ? value : sha256hex(value).slice(0, 16);
}
