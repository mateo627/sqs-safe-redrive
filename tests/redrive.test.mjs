// End-to-end behaviour suite: real HTTP against the local mock SQS server,
// real deadlines, injected faults, and conservation audits. SR_SRC_DIR points
// it at a mutated src/ copy during mutation testing, where it must fail.

import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { srcModule, srcDir, FAKE_CREDENTIALS } from "./helpers.mjs";

const { startMockSqs } = await srcModule("mock-sqs-server.mjs");
const { createSqsClient } = await srcModule("sqs-client.mjs");
const { redrive, DEFAULTS } = await srcModule("redrive.mjs");
const { signRequest } = await srcModule("sigv4.mjs");
const { runDryRunBench, runApplyBench, BENCH_DEADLINES, SLACK_MS } = await srcModule("bench.mjs");

const FAST = Object.freeze({
  waitTimeSeconds: 0,
  receiveGraceMs: 200,
  sendTimeoutMs: 200,
  deleteTimeoutMs: 200,
  visibilityTimeoutMs: 200,
  budgetMs: 30000,
  cleanupBudgetMs: 5000
});

async function world({ messages = 30, seed = 1, faults = {}, latencyMs = 0, forceVisibilityTimeoutSeconds = null } = {}) {
  const mock = await startMockSqs({ seed, faults, latencyMs, forceVisibilityTimeoutSeconds, requireSigV4: true });
  const source = mock.queueUrl("dlq");
  const target = mock.queueUrl("main");
  const originals = mock.seedMessages("dlq", messages);
  const client = createSqsClient({ endpoint: mock.endpoint, credentials: FAKE_CREDENTIALS });
  return { mock, source, target, originals, client, audit: () => mock.audit({ source: "dlq", target: "main", originals }) };
}

// ---------------------------------------------------------------------------
// The 5,000-message live fault-injection proofs
// ---------------------------------------------------------------------------

describe("5,000 messages under injected stalls, resets, failed calls and duplicates", () => {
  test("dry-run: 0 lost, 0 left invisible, exact duplicate accounting, inside budget", async () => {
    const r = await runDryRunBench({ messages: 5000, seed: 1 });
    const s = r.summary;
    const st = r.injected;
    assert.ok(st.receive.stall + st.receive.resetBefore + st.receive.error > 0, "receive faults were injected");
    assert.ok(st.visibility.stall + st.visibility.resetBefore + st.visibility.error > 0, "visibility faults were injected");
    assert.ok(st.duplicateDeliveries > 0, "duplicates were injected");
    assert.equal(r.audit.lost, 0);
    assert.equal(r.audit.sourceRemaining, 5000);
    assert.equal(r.audit.sourceInvisible, 0, "every message visible again after the dry-run");
    assert.equal(s.visibilityResetFailed, 0);
    assert.equal(s.visibilityReset, 5000);
    assert.equal(s.processed, 5000);
    assert.equal(s.duplicates, st.duplicateDeliveries, "client duplicates equal mock redeliveries");
    assert.equal(s.received, 5000 + s.duplicates);
    assert.equal(s.receiveErrors, st.receive.stall + st.receive.resetBefore + st.receive.error);
    assert.equal(s.sent + s.deleted, 0);
    assert.equal(s.stoppedReason, "drained");
    assert.ok(s.intakeElapsedMs <= BENCH_DEADLINES.budgetMs + SLACK_MS);
    assert.ok(s.elapsedMs <= BENCH_DEADLINES.budgetMs + BENCH_DEADLINES.cleanupBudgetMs + SLACK_MS);
    for (const inv of r.invariants) assert.ok(inv.ok, inv.name);
  });

  test("apply (repeated until drained): 0 lost, every halt on a failed delete, exact extra-copy accounting", async () => {
    const r = await runApplyBench({ messages: 5000, seed: 1 });
    const st = r.injected;
    assert.ok(st.delete.stall + st.delete.resetBefore + st.delete.resetAfter + st.delete.error > 0, "delete faults were injected");
    assert.ok(st.send.stall + st.send.resetBefore + st.send.resetAfter + st.send.error > 0, "send faults were injected");
    assert.equal(r.audit.lost, 0, "zero messages lost");
    assert.equal(r.audit.strangers, 0);
    assert.equal(r.audit.sourceRemaining, 0);
    assert.equal(r.audit.targetUnique, 5000);
    assert.equal(r.audit.targetExtraCopies, st.send.resetAfter + st.delete.stall + st.delete.resetBefore + st.delete.error);
    assert.equal(r.totals.deleteErrors, r.totals.stops.delete_failed, "every failed delete halted intake");
    assert.equal(r.totals.deleted, st.delete.applied - st.delete.resetAfter);
    assert.ok(r.runs > 1, "faults forced several runs");
    for (const inv of r.invariants) assert.ok(inv.ok, `${inv.name}: ${JSON.stringify(inv.detail)}`);
  });
});

// ---------------------------------------------------------------------------
// Safety behaviours, one at a time
// ---------------------------------------------------------------------------

describe("failed or stalled calls halt intake without dropping anything", () => {
  for (const kind of ["error", "stall", "resetBefore", "resetAfter"]) {
    test(`delete fault "${kind}" on the 5th message halts with no loss`, async () => {
      const w = await world({ messages: 30 });
      try {
        w.mock.scriptFault("delete", 5, kind);
        const s = await redrive({ client: w.client, sourceQueueUrl: w.source, targetQueueUrl: w.target, mode: "apply", ...FAST });
        assert.equal(s.stoppedReason, "delete_failed");
        assert.equal(s.sent, 5);
        assert.equal(s.deleted, 4);
        assert.equal(s.deleteErrors, 1);
        assert.equal(s.processed, 4);
        const a = w.audit();
        assert.equal(a.lost, 0);
        assert.equal(a.sourceInvisible, 0, "unprocessed messages are visible again");
        assert.equal(a.targetTotal, 5);
        // A delete that was applied but lost its response leaves no duplicate;
        // one that was not applied leaves the message in both queues.
        assert.equal(a.inBoth, kind === "resetAfter" ? 0 : 1);
        assert.equal(a.sourceRemaining, kind === "resetAfter" ? 25 : 26);
      } finally {
        await w.mock.close();
      }
    });
  }

  test("a failed send halts before any delete of that message", async () => {
    const w = await world({ messages: 30 });
    try {
      w.mock.scriptFault("send", 3, "error");
      const s = await redrive({ client: w.client, sourceQueueUrl: w.source, targetQueueUrl: w.target, mode: "apply", ...FAST });
      assert.equal(s.stoppedReason, "send_failed");
      assert.deepEqual([s.sent, s.deleted, s.sendErrors], [2, 2, 1]);
      const a = w.audit();
      assert.deepEqual([a.lost, a.sourceRemaining, a.sourceInvisible, a.targetTotal], [0, 28, 0, 2]);
    } finally {
      await w.mock.close();
    }
  });

  test("three consecutive receive errors stop intake; two do not", async () => {
    const w = await world({ messages: 12 });
    try {
      for (const n of [1, 2, 3]) w.mock.scriptFault("receive", n, "error");
      const s = await redrive({ client: w.client, sourceQueueUrl: w.source, mode: "dry-run", ...FAST });
      assert.equal(s.stoppedReason, "receive_errors");
      assert.equal(s.receiveErrors, 3);
    } finally {
      await w.mock.close();
    }
    const w2 = await world({ messages: 12 });
    try {
      for (const n of [1, 2]) w2.mock.scriptFault("receive", n, "resetBefore");
      const s = await redrive({ client: w2.client, sourceQueueUrl: w2.source, mode: "dry-run", ...FAST });
      assert.equal(s.stoppedReason, "drained");
      assert.equal(s.receiveErrors, 2);
      assert.equal(s.processed, 12);
    } finally {
      await w2.mock.close();
    }
  });
});

describe("dry-run visibility restoration and deduplication", () => {
  test("heavy duplicate redelivery: newest receipt handles restore every message", async () => {
    const w = await world({ messages: 200, seed: 9, faults: { duplicate: 0.6 } });
    try {
      const s = await redrive({ client: w.client, sourceQueueUrl: w.source, mode: "dry-run", ...FAST });
      assert.ok(s.duplicates > 10, "duplicates happened");
      assert.equal(s.duplicates, w.mock.stats.duplicateDeliveries);
      assert.equal(s.visibilityResetFailed, 0, "no stale receipt handle was used");
      assert.equal(s.visibilityReset, 200);
      assert.equal(w.audit().sourceInvisible, 0);
    } finally {
      await w.mock.close();
    }
  });

  test("halts after 3 consecutive batches of repeats and still restores visibility", async () => {
    const w = await world({ messages: 25, forceVisibilityTimeoutSeconds: 0 });
    try {
      const s = await redrive({ client: w.client, sourceQueueUrl: w.source, mode: "dry-run", ...FAST, budgetMs: 5000 });
      assert.equal(s.stoppedReason, "repeats");
      assert.deepEqual([s.received, s.unique, s.duplicates, s.processed], [40, 10, 30, 10]);
      assert.equal(s.visibilityReset, 10);
      assert.equal(w.audit().sourceInvisible, 0);
    } finally {
      await w.mock.close();
    }
  });

  test("a batch with any fresh message resets the repeat streak", async () => {
    const m = (id) => ({ messageId: id, receiptHandle: `h-${id}-${Math.random()}`, body: id, attributes: {}, messageAttributes: {} });
    const script = [[m("a")], [m("a")], [m("a")], [m("a"), m("b")], [m("a")], [m("b")], [m("a")], [m("c")], []];
    const restored = [];
    const client = {
      async receive() {
        return script.length ? script.shift() : [];
      },
      async changeVisibilityBatch(q, entries) {
        restored.push(...entries.map((e) => e.receiptHandle));
        return { successful: entries.map((e) => e.id), failed: [] };
      }
    };
    const s = await redrive({ client, sourceQueueUrl: "q", mode: "dry-run", ...FAST });
    // Repeat streaks: [a,a] then (a,b fresh) then [a,b,a] reaches 3: stop.
    assert.equal(s.stoppedReason, "repeats");
    assert.equal(s.unique, 2);
    assert.equal(s.duplicates, 6);
    assert.equal(restored.length, 2);
  });

  test("apply: a redelivered copy of an already-moved message is held and restored, not abandoned", async () => {
    const msg = (handle) => ({ messageId: "a", receiptHandle: handle, body: "payload-a", attributes: {}, messageAttributes: {} });
    const script = [[msg("h1")], [msg("h2")], []];
    const restored = [];
    const client = {
      async receive() { return script.shift() ?? []; },
      async send() { return { messageId: "t1" }; },
      async delete() {},
      async changeVisibilityBatch(q, entries) {
        restored.push(...entries.map((e) => e.receiptHandle));
        return { successful: entries.map((e) => e.id), failed: [] };
      }
    };
    const s = await redrive({ client, sourceQueueUrl: "q", targetQueueUrl: "t", mode: "apply", ...FAST });
    assert.deepEqual([s.sent, s.deleted, s.duplicates], [1, 1, 1]);
    assert.deepEqual(restored, ["h2"], "the copy under the newest handle is made visible again");
  });

  test("a lost receive response leaves those messages hidden only until their timeout, never lost", async () => {
    const w = await world({ messages: 15 });
    try {
      w.mock.scriptFault("receive", 1, "resetAfter");
      const s = await redrive({ client: w.client, sourceQueueUrl: w.source, mode: "dry-run", ...FAST });
      assert.equal(s.receiveErrors, 1);
      assert.equal(s.processed, 5);
      assert.equal(w.audit().sourceInvisible, 10, "the client never saw these handles");
      w.mock.advanceClock((Math.ceil((FAST.budgetMs + FAST.cleanupBudgetMs) / 1000) + 31) * 1000);
      const a = w.audit();
      assert.equal(a.sourceInvisible, 0);
      assert.equal(a.lost, 0);
    } finally {
      await w.mock.close();
    }
  });

  test("dry-run never writes, and message attributes survive an apply", async () => {
    const w = await world({ messages: 12 });
    try {
      const dry = await redrive({ client: w.client, sourceQueueUrl: w.source, targetQueueUrl: w.target, mode: "dry-run", ...FAST });
      assert.deepEqual([dry.sent, dry.deleted, w.audit().targetTotal, w.audit().sourceRemaining], [0, 0, 0, 12]);
      const s = await redrive({ client: w.client, sourceQueueUrl: w.source, targetQueueUrl: w.target, mode: "apply", ...FAST });
      assert.equal(s.stoppedReason, "drained");
      const moved = w.mock.snapshot("main");
      assert.equal(moved.length, 12);
      assert.ok(moved.every((m) => m.messageAttributes.origin?.StringValue === "seed"));
    } finally {
      await w.mock.close();
    }
  });
});

describe("time budget", () => {
  test("apply: budget is checked before every message, so intake never overruns", async () => {
    const w = await world({ messages: 400, latencyMs: 25 });
    try {
      const opts = { ...FAST, budgetMs: 800, sendTimeoutMs: 150, deleteTimeoutMs: 150, receiveGraceMs: 150, cleanupBudgetMs: 1000 };
      const s = await redrive({ client: w.client, sourceQueueUrl: w.source, targetQueueUrl: w.target, mode: "apply", ...opts });
      assert.equal(s.stoppedReason, "budget");
      assert.ok(s.processed > 0);
      assert.ok(s.intakeElapsedMs <= opts.budgetMs + 60, `intake ${s.intakeElapsedMs}ms within ${opts.budgetMs}ms`);
      assert.ok(s.elapsedMs <= opts.budgetMs + opts.cleanupBudgetMs + 60);
      const a = w.audit();
      assert.deepEqual([a.lost, a.sourceInvisible, a.targetTotal], [0, 0, s.processed]);
    } finally {
      await w.mock.close();
    }
  });

  test("apply, virtual clock: the per-message check stops a batch mid-way, exactly at the reserve", async () => {
    // Each call costs 30 ms of virtual time. Receives are allowed while 150 ms
    // remain, so only the per-message check (reserve = send + delete deadlines
    // = 300 ms) can stop the batch that would otherwise run to 1,260 ms.
    let t = 0;
    let n = 0;
    const restored = [];
    const client = {
      async receive() {
        t += 30;
        return Array.from({ length: 10 }, () => {
          n += 1;
          return { messageId: `m${n}`, receiptHandle: `h${n}`, body: `b${n}`, attributes: {}, messageAttributes: {} };
        });
      },
      async send() { t += 30; return { messageId: "x" }; },
      async delete() { t += 30; },
      async changeVisibilityBatch(q, entries) {
        restored.push(...entries.map((e) => e.receiptHandle));
        return { successful: entries.map((e) => e.id), failed: [] };
      }
    };
    const s = await redrive({
      client, sourceQueueUrl: "q", targetQueueUrl: "t", mode: "apply", now: () => t,
      waitTimeSeconds: 0, budgetMs: 800, receiveGraceMs: 150, sendTimeoutMs: 150, deleteTimeoutMs: 150
    });
    assert.equal(s.stoppedReason, "budget");
    assert.equal(s.processed, 8, "messages start only while more than 300 ms remain");
    assert.equal(s.intakeElapsedMs, 510);
    assert.ok(s.intakeElapsedMs <= 800);
    assert.deepEqual(restored, ["h9", "h10"], "the two unprocessed messages are made visible again");
  });

  test("dry-run: budget stop, then every held message is restored inside the cleanup budget", async () => {
    const w = await world({ messages: 3000, latencyMs: 15 });
    try {
      const opts = { ...FAST, budgetMs: 400, receiveGraceMs: 150, cleanupBudgetMs: 2000 };
      const s = await redrive({ client: w.client, sourceQueueUrl: w.source, mode: "dry-run", ...opts });
      assert.equal(s.stoppedReason, "budget");
      assert.ok(s.intakeElapsedMs <= opts.budgetMs + 60);
      assert.ok(s.elapsedMs <= opts.budgetMs + opts.cleanupBudgetMs + 60);
      assert.equal(s.visibilityReset, s.unique);
      assert.equal(w.audit().sourceInvisible, 0);
    } finally {
      await w.mock.close();
    }
  });

  test("maxMessages stops exactly at the cap", async () => {
    const w = await world({ messages: 30 });
    try {
      const s = await redrive({ client: w.client, sourceQueueUrl: w.source, targetQueueUrl: w.target, mode: "apply", ...FAST, maxMessages: 7 });
      assert.equal(s.stoppedReason, "max_messages");
      assert.equal(s.processed, 7);
      const a = w.audit();
      assert.deepEqual([a.sourceRemaining, a.sourceInvisible, a.targetTotal], [23, 0, 7]);
    } finally {
      await w.mock.close();
    }
  });

  test("an external abort stops intake and still restores visibility", async () => {
    const w = await world({ messages: 50 });
    try {
      const controller = new AbortController();
      let seen = 0;
      const s = await redrive({
        client: w.client, sourceQueueUrl: w.source, mode: "dry-run", ...FAST, abortSignal: controller.signal,
        onMessage: () => { seen += 1; if (seen === 13) controller.abort(); }
      });
      assert.equal(s.stoppedReason, "aborted");
      assert.equal(s.processed, 13);
      assert.equal(w.audit().sourceInvisible, 0);
    } finally {
      await w.mock.close();
    }
  });
});

describe("default per-call deadlines (real time)", { concurrency: true }, () => {
  test("a stalled delete is abandoned after 5 s and halts intake", async () => {
    const w = await world({ messages: 3 });
    try {
      w.mock.scriptFault("delete", 1, "stall");
      const t0 = performance.now();
      const s = await redrive({ client: w.client, sourceQueueUrl: w.source, targetQueueUrl: w.target, mode: "apply", waitTimeSeconds: 0 });
      const ms = performance.now() - t0;
      assert.equal(s.stoppedReason, "delete_failed");
      assert.ok(ms >= 4900 && ms < 7000, `took ${Math.round(ms)}ms`);
      assert.equal(w.audit().lost, 0);
    } finally {
      await w.mock.close();
    }
  });

  test("a stalled send is abandoned after 5 s and halts intake", async () => {
    const w = await world({ messages: 3 });
    try {
      w.mock.scriptFault("send", 1, "stall");
      const t0 = performance.now();
      const s = await redrive({ client: w.client, sourceQueueUrl: w.source, targetQueueUrl: w.target, mode: "apply", waitTimeSeconds: 0 });
      const ms = performance.now() - t0;
      assert.equal(s.stoppedReason, "send_failed");
      assert.ok(ms >= 4900 && ms < 7000, `took ${Math.round(ms)}ms`);
    } finally {
      await w.mock.close();
    }
  });

  test("a stalled receive is abandoned after waitTime + 5 s", async () => {
    const w = await world({ messages: 3 });
    try {
      w.mock.scriptFault("receive", 1, "stall");
      const t0 = performance.now();
      const s = await redrive({ client: w.client, sourceQueueUrl: w.source, mode: "dry-run", waitTimeSeconds: 1, maxConsecutiveReceiveErrors: 1 });
      const ms = performance.now() - t0;
      assert.equal(s.stoppedReason, "receive_errors");
      assert.ok(ms >= 5900 && ms < 8000, `took ${Math.round(ms)}ms`);
    } finally {
      await w.mock.close();
    }
  });

  test("a full long poll on an empty queue is not cut short by its own deadline", async () => {
    const w = await world({ messages: 0 });
    try {
      const t0 = performance.now();
      const s = await redrive({ client: w.client, sourceQueueUrl: w.source, mode: "dry-run", waitTimeSeconds: 1 });
      const ms = performance.now() - t0;
      assert.equal(s.receiveErrors, 0);
      assert.equal(s.stoppedReason, "drained");
      assert.ok(ms >= 950 && ms < 3000, `took ${Math.round(ms)}ms`);
    } finally {
      await w.mock.close();
    }
  });

  test("defaults match the documented deadlines", () => {
    assert.equal(DEFAULTS.receiveGraceMs, 5000);
    assert.equal(DEFAULTS.deleteTimeoutMs, 5000);
    assert.equal(DEFAULTS.maxRepeatBatches, 3);
  });
});

describe("configuration fails closed", () => {
  const client = { receive: async () => [], changeVisibilityBatch: async () => ({ successful: [], failed: [] }) };
  for (const [name, args] of [
    ["unknown mode", { mode: "move", sourceQueueUrl: "q" }],
    ["apply without target", { mode: "apply", sourceQueueUrl: "q" }],
    ["FIFO source", { mode: "dry-run", sourceQueueUrl: "https://sqs.example/1/dlq.fifo" }],
    ["FIFO target", { mode: "apply", sourceQueueUrl: "q", targetQueueUrl: "https://sqs.example/1/main.fifo" }],
    ["batch over 10", { mode: "dry-run", sourceQueueUrl: "q", batchSize: 11 }],
    ["negative budget", { mode: "dry-run", sourceQueueUrl: "q", budgetMs: -5 }]
  ]) {
    test(name, async () => {
      await assert.rejects(redrive({ client, ...args }), TypeError);
    });
  }
});

describe("SigV4", () => {
  test("matches the published get-vanilla known answer", () => {
    const h = signRequest({
      method: "GET",
      url: "https://example.amazonaws.com/",
      region: "us-east-1",
      service: "service",
      credentials: { accessKeyId: "AKIDEXAMPLE", secretAccessKey: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY" },
      date: new Date("2015-08-30T12:36:00Z")
    });
    assert.equal(
      h.authorization,
      "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
    );
    assert.equal(h["x-amz-date"], "20150830T123600Z");
  });

  test("canonicalization: query parameter and header order do not change the signature", () => {
    const base = { method: "GET", region: "eu-west-1", service: "sqs", credentials: { accessKeyId: "AKIDLOCALMOCK", secretAccessKey: "local-mock-secret-not-real" }, date: new Date("2026-01-02T03:04:05Z") };
    const a = signRequest({ ...base, url: "https://sqs.example.test/q?b=2&a=1&a=0", headers: { "x-amz-target": "T", "content-type": "c" } });
    const b = signRequest({ ...base, url: "https://sqs.example.test/q?a=0&a=1&b=2", headers: { "content-type": "c", "x-amz-target": "T" } });
    assert.equal(a.authorization, b.authorization);
    const c = signRequest({ ...base, url: "https://sqs.example.test/q?a=0&a=1&b=3" });
    assert.notEqual(a.authorization, c.authorization, "a changed value changes the signature");
  });

  test("unsigned requests are refused by the mock, so the signing path is exercised", async () => {
    const w = await world({ messages: 2 });
    try {
      const unsigned = createSqsClient({ endpoint: w.mock.endpoint });
      const s = await redrive({ client: unsigned, sourceQueueUrl: w.source, mode: "dry-run", ...FAST });
      assert.equal(s.stoppedReason, "receive_errors");
      assert.equal(w.mock.stats.receive.applied, 0);
    } finally {
      await w.mock.close();
    }
  });
});

// ---------------------------------------------------------------------------
// CLI end to end
// ---------------------------------------------------------------------------

function runCli(args, env = {}) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [path.join(srcDir, "cli.mjs"), ...args], {
      env: { ...process.env, AWS_ACCESS_KEY_ID: FAKE_CREDENTIALS.accessKeyId, AWS_SECRET_ACCESS_KEY: FAKE_CREDENTIALS.secretAccessKey, ...env },
      stdio: ["ignore", "pipe", "pipe"]
    });
    let out = "";
    let err = "";
    child.stdout.on("data", (d) => { out += d; });
    child.stderr.on("data", (d) => { err += d; });
    child.on("exit", (code) => resolve({ code, out, err }));
  });
}

describe("CLI", () => {
  test("redrive --dry-run then --apply against the mock", async () => {
    const w = await world({ messages: 25 });
    try {
      const common = ["--endpoint", w.mock.endpoint, "--source", w.source, "--wait-seconds", "0", "--budget-ms", "20000"];
      const dry = await runCli(["redrive", ...common, "--dry-run"]);
      assert.equal(dry.code, 0, dry.err);
      const ds = JSON.parse(dry.out);
      assert.deepEqual([ds.mode, ds.processed, ds.visibilityReset, ds.stoppedReason], ["dry-run", 25, 25, "drained"]);
      assert.equal(w.audit().sourceInvisible, 0);
      const apply = await runCli(["redrive", ...common, "--target", w.target, "--apply"]);
      assert.equal(apply.code, 0, apply.err);
      const as = JSON.parse(apply.out);
      assert.deepEqual([as.mode, as.deleted, as.stoppedReason], ["apply", 25, "drained"]);
      assert.deepEqual([w.audit().targetUnique, w.audit().sourceRemaining], [25, 0]);
    } finally {
      await w.mock.close();
    }
  });

  test("a safety halt exits 3", async () => {
    const w = await world({ messages: 5 });
    try {
      w.mock.scriptFault("delete", 2, "error");
      const r = await runCli(["redrive", "--endpoint", w.mock.endpoint, "--source", w.source, "--target", w.target, "--apply", "--wait-seconds", "0"]);
      assert.equal(r.code, 3);
      assert.equal(JSON.parse(r.out).stoppedReason, "delete_failed");
    } finally {
      await w.mock.close();
    }
  });

  for (const [name, args] of [
    ["no mode", ["redrive", "--source", "http://127.0.0.1:9/000000000000/q"]],
    ["both modes", ["redrive", "--source", "http://127.0.0.1:9/000000000000/q", "--dry-run", "--apply"]],
    ["apply without target", ["redrive", "--source", "http://127.0.0.1:9/000000000000/q", "--apply"]],
    ["unknown option", ["redrive", "--source", "x", "--dry-run", "--yolo", "1"]],
    ["unknown command", ["move"]]
  ]) {
    test(`usage error: ${name} exits 2`, async () => {
      const r = await runCli(args);
      assert.equal(r.code, 2);
      assert.equal(r.out, "");
    });
  }

  test("bench writes a passing evidence file", async () => {
    const out = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "sr-bench-")), "bench.json");
    const r = await runCli(["bench", "--messages", "300", "--seed", "4", "--out", out]);
    assert.equal(r.code, 0, r.err);
    const report = JSON.parse(fs.readFileSync(out, "utf8"));
    assert.equal(report.ok, true);
    assert.equal(report.messages, 300);
    fs.rmSync(path.dirname(out), { recursive: true, force: true });
  });
});
