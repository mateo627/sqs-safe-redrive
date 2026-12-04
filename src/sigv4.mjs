// Minimal AWS Signature Version 4 signer (header-based), built on node:crypto.
// Implemented from the public SigV4 specification. Verified by a known-answer
// test against the published "get-vanilla" example.

import crypto from "node:crypto";

function sha256Hex(data) {
  return crypto.createHash("sha256").update(data, "utf8").digest("hex");
}

function hmac(key, data) {
  return crypto.createHmac("sha256", key).update(data, "utf8").digest();
}

function encodeRfc3986(str) {
  return encodeURIComponent(str).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);
}

export function amzDate(date) {
  return date.toISOString().replace(/[:-]/g, "").replace(/\.\d{3}/, "");
}

function canonicalQuery(searchParams) {
  const pairs = [];
  for (const [k, v] of searchParams) pairs.push([encodeRfc3986(k), encodeRfc3986(v)]);
  pairs.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0));
  return pairs.map(([k, v]) => `${k}=${v}`).join("&");
}

// headers: plain object of the headers that will be sent (host is added from url).
// Returns a new headers object including authorization and x-amz-date.
export function signRequest({ method, url, headers = {}, body = "", region, service, credentials, date = new Date() }) {
  if (!credentials || !credentials.accessKeyId || !credentials.secretAccessKey) {
    throw new TypeError("credentials with accessKeyId and secretAccessKey are required");
  }
  const u = new URL(url);
  const stamp = amzDate(date);
  const day = stamp.slice(0, 8);
  const all = { ...headers, host: u.host, "x-amz-date": stamp };
  if (credentials.sessionToken) all["x-amz-security-token"] = credentials.sessionToken;

  const lower = {};
  for (const [k, v] of Object.entries(all)) lower[k.toLowerCase()] = String(v).trim().replace(/\s+/g, " ");
  const names = Object.keys(lower).sort();
  const canonicalHeaders = names.map((n) => `${n}:${lower[n]}\n`).join("");
  const signedHeaders = names.join(";");
  const path = u.pathname
    .split("/")
    .map((seg) => encodeRfc3986(decodeURIComponent(seg)))
    .join("/") || "/";

  const canonicalRequest = [
    method.toUpperCase(),
    path,
    canonicalQuery(u.searchParams),
    canonicalHeaders,
    signedHeaders,
    sha256Hex(body)
  ].join("\n");

  const scope = `${day}/${region}/${service}/aws4_request`;
  const stringToSign = ["AWS4-HMAC-SHA256", stamp, scope, sha256Hex(canonicalRequest)].join("\n");
  const kDate = hmac(`AWS4${credentials.secretAccessKey}`, day);
  const kRegion = hmac(kDate, region);
  const kService = hmac(kRegion, service);
  const kSigning = hmac(kService, "aws4_request");
  const signature = crypto.createHmac("sha256", kSigning).update(stringToSign, "utf8").digest("hex");

  const out = { ...headers, "x-amz-date": stamp };
  if (credentials.sessionToken) out["x-amz-security-token"] = credentials.sessionToken;
  out.authorization = `AWS4-HMAC-SHA256 Credential=${credentials.accessKeyId}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;
  return out;
}
