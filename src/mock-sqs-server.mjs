// Local HTTP mock of the SQS JSON 1.0 protocol with a seeded fault-injection
// harness and an audit API for message-conservation invariants.
//
// Fault kinds per action (receive, send, delete, visibility):
//   stall        hold the request without applying it until the client gives up
//   resetBefore  destroy the socket before applying anything
//   resetAfter   apply the action, then destroy the socket (the response is lost)
//   error        reply 500 InternalError without applying anything
// Plus `duplicate`: probability that a receive also redelivers one message that
// is already in flight, under a new receipt handle (the old handle stops working).
//
// Receipt handles are strict: only the newest handle of a message is valid for
// delete and visibility changes, so a client that keeps stale handles is caught.

import http from "node:http";
import { randomUUID } from "node:crypto";

export function mulberry32(seed) {
  let a = seed >>> 0;
  return function next() {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const ACTIONS = { ReceiveMessage: "receive", SendMessage: "send", DeleteMessage: "delete", ChangeMessageVisibilityBatch: "visibility", ChangeMessageVisibility: "visibility", GetQueueAttributes: "attributes" };
const KINDS = ["stall", "resetBefore", "resetAfter", "error"];

function emptyStats() {
  const s = { duplicateDeliveries: 0, requests: 0 };
  for (const a of ["receive", "send", "delete", "visibility", "attributes"]) {
    s[a] = { calls: 0, applied: 0, stall: 0, resetBefore: 0, resetAfter: 0, error: 0, scripted: 0 };
  }
  return s;
}

export async function startMockSqs({
  seed = 1,
  faults = {},
  latencyMs = 0,
  host = "127.0.0.1",
  forceVisibilityTimeoutSeconds = null,
  requireSigV4 = false
} = {}) {
  const rand = mulberry32(seed);
  const queues = new Map();
  const stats = emptyStats();
  const script = [];
  let clockOffset = 0;
  let handleCounter = 0;
  const mockNow = () => Date.now() + clockOffset;

  function queue(name) {
    let q = queues.get(name);
    if (!q) {
      q = { name, messages: new Map(), order: [] };
      queues.set(name, q);
    }
    return q;
  }

  function addMessage(q, body, messageAttributes) {
    const id = randomUUID();
    q.messages.set(id, { id, body, messageAttributes: messageAttributes ?? {}, visibleAt: 0, handle: null, receiveCount: 0, deliveries: 0 });
    q.order.push(id);
    return id;
  }

  function queueFromUrl(url) {
    if (typeof url !== "string") return null;
    const name = url.split("/").filter(Boolean).pop();
    return name && queues.has(name) ? queues.get(name) : null;
  }

  function pickFault(action) {
    const st = stats[action];
    st.calls += 1;
    const idx = script.findIndex((s) => s.action === action && s.nth === st.calls);
    if (idx !== -1) {
      const [s] = script.splice(idx, 1);
      st.scripted += 1;
      return s.kind;
    }
    const cfg = faults[action] ?? {};
    for (const kind of KINDS) {
      const p = cfg[kind] ?? 0;
      if (p > 0 && rand() < p) return kind;
    }
    return null;
  }

  function newHandle(m) {
    handleCounter += 1;
    m.handle = `rh-${m.id}-${handleCounter}`;
    return m.handle;
  }

  function findByHandle(q, handle) {
    if (typeof handle !== "string") return null;
    const id = handle.slice(3, 39);
    const m = q.messages.get(id);
    return m && m.handle === handle ? m : null;
  }

  function visibleMessages(q, t) {
    const out = [];
    for (const id of q.order) {
      const m = q.messages.get(id);
      if (m && m.visibleAt <= t) out.push(m);
    }
    return out;
  }

  function wire(m, handle) {
    return {
      MessageId: m.id,
      ReceiptHandle: handle,
      Body: m.body,
      Attributes: { ApproximateReceiveCount: String(m.receiveCount) },
      MessageAttributes: m.messageAttributes
    };
  }

  async function doReceive(body, isGone) {
    const q = queueFromUrl(body.QueueUrl);
    if (!q) return [400, { __type: "com.amazonaws.sqs#QueueDoesNotExist", message: "queue does not exist" }];
    const max = Math.min(10, Math.max(1, body.MaxNumberOfMessages ?? 1));
    const waitMs = Math.min(20, Math.max(0, body.WaitTimeSeconds ?? 0)) * 1000;
    const vt = forceVisibilityTimeoutSeconds ?? body.VisibilityTimeout ?? 30;
    const until = Date.now() + waitMs;
    let visible = visibleMessages(q, mockNow());
    while (visible.length === 0 && Date.now() < until) {
      await new Promise((r) => setTimeout(r, 10));
      if (isGone()) return null;
      visible = visibleMessages(q, mockNow());
    }
    if (isGone()) return null;
    const t = mockNow();
    const chosen = visible.slice(0, max);
    const out = [];
    for (const m of chosen) {
      m.receiveCount += 1;
      m.visibleAt = t + vt * 1000;
      out.push([m, newHandle(m)]);
    }
    const dupP = faults.duplicate ?? 0;
    if (dupP > 0 && rand() < dupP) {
      const inFlight = [...q.messages.values()].filter((m) => m.visibleAt > t && m.handle !== null && !chosen.includes(m));
      if (inFlight.length > 0) {
        const m = inFlight[Math.floor(rand() * inFlight.length)];
        m.receiveCount += 1;
        m.visibleAt = t + vt * 1000;
        out.push([m, newHandle(m)]);
      }
    }
    for (const [m] of out) {
      m.deliveries += 1;
      if (m.deliveries > 1) stats.duplicateDeliveries += 1;
    }
    return [200, out.length ? { Messages: out.map(([m, h]) => wire(m, h)) } : {}];
  }

  function doSend(body) {
    const q = queueFromUrl(body.QueueUrl);
    if (!q) return [400, { __type: "com.amazonaws.sqs#QueueDoesNotExist", message: "queue does not exist" }];
    if (typeof body.MessageBody !== "string" || body.MessageBody.length === 0) {
      return [400, { __type: "com.amazonaws.sqs#InvalidParameterValue", message: "empty body" }];
    }
    const id = addMessage(q, body.MessageBody, body.MessageAttributes);
    return [200, { MessageId: id }];
  }

  function doDelete(body) {
    const q = queueFromUrl(body.QueueUrl);
    if (!q) return [400, { __type: "com.amazonaws.sqs#QueueDoesNotExist", message: "queue does not exist" }];
    const m = findByHandle(q, body.ReceiptHandle);
    if (!m) return [400, { __type: "com.amazonaws.sqs#ReceiptHandleIsInvalid", message: "invalid handle" }];
    q.messages.delete(m.id);
    q.order = q.order.filter((id) => id !== m.id);
    return [200, {}];
  }

  function doVisibility(action, body) {
    const q = queueFromUrl(body.QueueUrl);
    if (!q) return [400, { __type: "com.amazonaws.sqs#QueueDoesNotExist", message: "queue does not exist" }];
    const t = mockNow();
    const entries = action === "ChangeMessageVisibility"
      ? [{ Id: "single", ReceiptHandle: body.ReceiptHandle, VisibilityTimeout: body.VisibilityTimeout }]
      : Array.isArray(body.Entries) ? body.Entries : [];
    const Successful = [];
    const Failed = [];
    for (const e of entries) {
      const m = findByHandle(q, e.ReceiptHandle);
      if (!m) {
        Failed.push({ Id: e.Id, SenderFault: true, Code: "ReceiptHandleIsInvalid", Message: "invalid handle" });
        continue;
      }
      m.visibleAt = t + Number(e.VisibilityTimeout ?? 0) * 1000;
      Successful.push({ Id: e.Id });
    }
    if (action === "ChangeMessageVisibility") {
      return Failed.length ? [400, { __type: "com.amazonaws.sqs#ReceiptHandleIsInvalid", message: "invalid handle" }] : [200, {}];
    }
    return [200, { Successful, Failed }];
  }

  function doAttributes(body) {
    const q = queueFromUrl(body.QueueUrl);
    if (!q) return [400, { __type: "com.amazonaws.sqs#QueueDoesNotExist", message: "queue does not exist" }];
    const t = mockNow();
    let visible = 0;
    for (const m of q.messages.values()) if (m.visibleAt <= t) visible += 1;
    return [200, { Attributes: { ApproximateNumberOfMessages: String(visible), ApproximateNumberOfMessagesNotVisible: String(q.messages.size - visible) } }];
  }

  const server = http.createServer((req, res) => {
    let gone = false;
    res.on("close", () => {
      if (!res.writableFinished) gone = true;
    });
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", async () => {
      stats.requests += 1;
      const target = String(req.headers["x-amz-target"] ?? "");
      const actionName = target.startsWith("AmazonSQS.") ? target.slice("AmazonSQS.".length) : "";
      const action = ACTIONS[actionName];
      const reply = (status, payload) => {
        if (gone || res.destroyed) return;
        const text = JSON.stringify(payload);
        res.writeHead(status, { "content-type": "application/x-amz-json-1.0", "content-length": Buffer.byteLength(text) });
        res.end(text);
      };
      if (!action) return reply(400, { __type: "com.amazonaws.sqs#InvalidAction", message: "unknown action" });
      if (requireSigV4) {
        const auth = String(req.headers.authorization ?? "");
        if (!/^AWS4-HMAC-SHA256 Credential=[^/]+\/\d{8}\/[a-z0-9-]+\/sqs\/aws4_request, SignedHeaders=[a-z0-9;-]+, Signature=[0-9a-f]{64}$/.test(auth) || !req.headers["x-amz-date"]) {
          return reply(403, { __type: "com.amazonaws.sqs#MissingAuthenticationToken", message: "missing signature" });
        }
      }
      let body;
      try {
        body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
      } catch {
        return reply(400, { __type: "com.amazonaws.sqs#MalformedQueryString", message: "bad json" });
      }
      if (latencyMs > 0) await new Promise((r) => setTimeout(r, latencyMs));
      const fault = pickFault(action);
      if (fault) stats[action][fault] += 1;
      if (fault === "resetBefore") return req.socket.destroy();
      if (fault === "error") return reply(500, { __type: "com.amazonaws.sqs#InternalError", message: "injected" });
      if (fault === "stall") {
        // Held until the client gives up; never applied.
        await new Promise((resolve) => {
          if (gone) return resolve();
          res.on("close", resolve);
        });
        return undefined;
      }
      let result;
      if (action === "receive") result = await doReceive(body, () => gone);
      else if (action === "send") result = doSend(body);
      else if (action === "delete") result = doDelete(body);
      else if (action === "visibility") result = doVisibility(actionName, body);
      else result = doAttributes(body);
      if (result === null) return undefined;
      if (result[0] === 200) stats[action].applied += 1;
      if (fault === "resetAfter") return req.socket.destroy();
      return reply(result[0], result[1]);
    });
  });

  await new Promise((resolve) => server.listen(0, host, resolve));
  const endpoint = `http://${host}:${server.address().port}`;

  return {
    endpoint,
    stats,
    queueUrl: (name) => {
      queue(name);
      return `${endpoint}/000000000000/${name}`;
    },
    seedMessages(name, count, makeBody = (i) => JSON.stringify({ orig: `m-${String(i).padStart(6, "0")}`, n: i })) {
      const q = queue(name);
      const bodies = [];
      for (let i = 0; i < count; i += 1) {
        const body = makeBody(i);
        addMessage(q, body, { origin: { DataType: "String", StringValue: "seed" } });
        bodies.push(body);
      }
      return bodies;
    },
    // Start a fresh duplicate count (for example per redrive run).
    resetDeliveryTracking() {
      for (const q of queues.values()) for (const m of q.messages.values()) m.deliveries = 0;
      stats.duplicateDeliveries = 0;
    },
    scriptFault(action, nth, kind) {
      script.push({ action, nth, kind });
    },
    advanceClock(ms) {
      clockOffset += ms;
    },
    snapshot(name) {
      const q = queue(name);
      const t = mockNow();
      return [...q.messages.values()].map((m) => ({ id: m.id, body: m.body, visible: m.visibleAt <= t, receiveCount: m.receiveCount, messageAttributes: m.messageAttributes }));
    },
    // Conservation audit: every original body must exist in source or target.
    audit({ source, target, originals }) {
      const src = this.snapshot(source);
      const tgt = target ? this.snapshot(target) : [];
      const srcBodies = new Set(src.map((m) => m.body));
      const copies = new Map();
      for (const m of tgt) copies.set(m.body, (copies.get(m.body) ?? 0) + 1);
      const originalSet = new Set(originals);
      const lost = originals.filter((b) => !srcBodies.has(b) && !copies.has(b));
      const strangers = [...copies.keys()].filter((b) => !originalSet.has(b));
      return {
        originals: originals.length,
        lost: lost.length,
        strangers: strangers.length,
        sourceRemaining: src.length,
        sourceInvisible: src.filter((m) => !m.visible).length,
        targetTotal: tgt.length,
        targetUnique: copies.size,
        targetExtraCopies: tgt.length - copies.size,
        inBoth: originals.filter((b) => srcBodies.has(b) && copies.has(b)).length
      };
    },
    async close() {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
    }
  };
}
