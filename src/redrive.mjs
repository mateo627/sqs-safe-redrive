// Safe, bounded SQS dead-letter-queue redrive.
//
// Invariants:
//   * At-least-once: a message is deleted from the source only after the send
//     to the target succeeded. Any failed or stalled delete halts intake, so
//     nothing is ever dropped silently (the worst case is a duplicate).
//   * Every call has its own deadline (AbortSignal.timeout): receive is
//     waitTime + 5 s, delete 5 s, send 5 s, visibility change 5 s.
//   * The time budget is checked before every single message and before every
//     receive, with room for that step's worst-case deadline, so intake never
//     runs past budgetMs.
//   * Messages are deduplicated by MessageId and the newest ReceiptHandle is
//     kept (older handles stop working once SQS redelivers).
//   * Intake halts after maxRepeatBatches (default 3) consecutive batches that
//     contain only repeats.
//   * In a finally block, every message still held (all of them in dry-run)
//     gets its visibility reset to 0, bounded by cleanupBudgetMs.

export const DEFAULTS = Object.freeze({
  batchSize: 10,
  waitTimeSeconds: 1,
  receiveGraceMs: 5000,
  sendTimeoutMs: 5000,
  deleteTimeoutMs: 5000,
  visibilityTimeoutMs: 5000,
  budgetMs: 60000,
  cleanupBudgetMs: 30000,
  maxMessages: Number.POSITIVE_INFINITY,
  maxRepeatBatches: 3,
  maxConsecutiveReceiveErrors: 3,
  maxEmptyReceives: 1,
  visibilityRetries: 3
});

export const STOP_REASONS = Object.freeze([
  "drained", "max_messages", "budget", "aborted", "repeats", "receive_errors", "send_failed", "delete_failed"
]);
export const CLEAN_STOPS = new Set(["drained", "max_messages", "budget"]);

function deadline(ms) {
  return AbortSignal.timeout(Math.max(1, Math.floor(ms)));
}

function positiveInt(v, name, { allowZero = false } = {}) {
  if (!Number.isInteger(v) || v < (allowZero ? 0 : 1)) throw new TypeError(`${name} must be a ${allowZero ? "non-negative" : "positive"} integer`);
}

export async function redrive({
  client,
  sourceQueueUrl,
  targetQueueUrl,
  mode,
  now = () => performance.now(),
  abortSignal,
  onMessage,
  ...overrides
} = {}) {
  if (mode !== "dry-run" && mode !== "apply") throw new TypeError("mode must be dry-run or apply");
  if (!client) throw new TypeError("client is required");
  if (typeof sourceQueueUrl !== "string" || sourceQueueUrl.length === 0) throw new TypeError("sourceQueueUrl is required");
  if (mode === "apply" && (typeof targetQueueUrl !== "string" || targetQueueUrl.length === 0)) {
    throw new TypeError("targetQueueUrl is required in apply mode");
  }
  for (const url of [sourceQueueUrl, targetQueueUrl]) {
    if (typeof url === "string" && url.endsWith(".fifo")) throw new TypeError("FIFO queues are not supported");
  }
  const o = { ...DEFAULTS, ...overrides };
  positiveInt(o.batchSize, "batchSize");
  if (o.batchSize > 10) throw new TypeError("batchSize must be at most 10");
  positiveInt(o.waitTimeSeconds, "waitTimeSeconds", { allowZero: true });
  if (o.waitTimeSeconds > 20) throw new TypeError("waitTimeSeconds must be at most 20");
  for (const k of ["receiveGraceMs", "sendTimeoutMs", "deleteTimeoutMs", "visibilityTimeoutMs", "budgetMs", "cleanupBudgetMs"]) {
    positiveInt(o[k], k);
  }
  if (o.maxMessages !== Number.POSITIVE_INFINITY) positiveInt(o.maxMessages, "maxMessages");

  const start = now();
  const intakeEnd = start + o.budgetMs;
  const remaining = () => intakeEnd - now();
  // Worst-case time one message can take; checked before each message.
  const perMessageReserve = mode === "apply" ? o.sendTimeoutMs + o.deleteTimeoutMs : 0;
  // Keep received messages hidden for the whole run, cleanup included.
  const holdSeconds = Math.min(43200, Math.ceil((o.budgetMs + o.cleanupBudgetMs) / 1000) + 30);

  const summary = {
    mode,
    received: 0,
    unique: 0,
    processed: 0,
    duplicates: 0,
    sent: 0,
    deleted: 0,
    visibilityReset: 0,
    visibilityResetFailed: 0,
    receiveErrors: 0,
    sendErrors: 0,
    deleteErrors: 0,
    stoppedReason: null,
    intakeElapsedMs: 0,
    elapsedMs: 0
  };

  const seen = new Map(); // messageId -> { receiptHandle, held, message }
  let repeatBatches = 0;
  let receiveErrorStreak = 0;
  let emptyReceives = 0;

  const stop = (reason) => {
    summary.stoppedReason = reason;
  };

  try {
    outer: for (;;) {
      if (abortSignal?.aborted) { stop("aborted"); break; }
      if (summary.processed >= o.maxMessages) { stop("max_messages"); break; }
      const rem = remaining();
      if (rem < o.receiveGraceMs) { stop("budget"); break; }
      const wait = Math.min(o.waitTimeSeconds, Math.floor((rem - o.receiveGraceMs) / 1000));

      let batch;
      try {
        batch = await client.receive(
          sourceQueueUrl,
          { max: o.batchSize, waitTimeSeconds: wait, visibilityTimeout: holdSeconds },
          { signal: deadline(wait * 1000 + o.receiveGraceMs) }
        );
        receiveErrorStreak = 0;
      } catch {
        summary.receiveErrors += 1;
        receiveErrorStreak += 1;
        if (receiveErrorStreak >= o.maxConsecutiveReceiveErrors) { stop("receive_errors"); break; }
        continue;
      }

      if (batch.length === 0) {
        emptyReceives += 1;
        if (emptyReceives >= o.maxEmptyReceives) { stop("drained"); break; }
        continue;
      }
      emptyReceives = 0;
      summary.received += batch.length;

      const fresh = [];
      for (const m of batch) {
        const prev = seen.get(m.messageId);
        if (prev) {
          summary.duplicates += 1;
          prev.receiptHandle = m.receiptHandle; // newest handle wins
          prev.held = true;
          continue;
        }
        const entry = { receiptHandle: m.receiptHandle, held: true, message: m };
        seen.set(m.messageId, entry);
        summary.unique += 1;
        fresh.push(entry);
      }
      if (fresh.length === 0) {
        repeatBatches += 1;
        if (repeatBatches >= o.maxRepeatBatches) { stop("repeats"); break; }
        continue;
      }
      repeatBatches = 0;

      for (const entry of fresh) {
        if (abortSignal?.aborted) { stop("aborted"); break outer; }
        if (summary.processed >= o.maxMessages) { stop("max_messages"); break outer; }
        if (remaining() <= perMessageReserve) { stop("budget"); break outer; }

        if (mode === "dry-run") {
          summary.processed += 1;
          if (onMessage) {
            try { onMessage(entry.message); } catch { /* an observer must not break the run */ }
          }
          continue;
        }

        try {
          await client.send(
            targetQueueUrl,
            { body: entry.message.body, messageAttributes: entry.message.messageAttributes },
            { signal: deadline(o.sendTimeoutMs) }
          );
          summary.sent += 1;
        } catch {
          summary.sendErrors += 1;
          stop("send_failed");
          break outer;
        }
        try {
          await client.delete(sourceQueueUrl, entry.receiptHandle, { signal: deadline(o.deleteTimeoutMs) });
          summary.deleted += 1;
          summary.processed += 1;
          entry.held = false;
        } catch {
          // The copy is already in the target. Halting keeps the source copy
          // (a duplicate at worst) instead of risking a silent drop.
          summary.deleteErrors += 1;
          stop("delete_failed");
          break outer;
        }
      }
    }
  } finally {
    summary.intakeElapsedMs = now() - start;
    await restoreVisibility(client, sourceQueueUrl, [...seen.values()].filter((e) => e.held), o, now, summary);
    summary.elapsedMs = now() - start;
  }
  return summary;
}

async function restoreVisibility(client, queueUrl, held, o, now, summary) {
  if (held.length === 0) return;
  const cleanupEnd = now() + o.cleanupBudgetMs;
  for (let i = 0; i < held.length; i += 10) {
    let pending = held.slice(i, i + 10).map((e, idx) => ({ id: String(idx), entry: e }));
    for (let attempt = 0; attempt < o.visibilityRetries && pending.length > 0; attempt += 1) {
      const left = cleanupEnd - now();
      if (left <= 0) break;
      try {
        const res = await client.changeVisibilityBatch(
          queueUrl,
          pending.map((p) => ({ id: p.id, receiptHandle: p.entry.receiptHandle, visibilityTimeout: 0 })),
          { signal: deadline(Math.min(o.visibilityTimeoutMs, left)) }
        );
        const ok = new Set(res.successful);
        for (const p of pending) {
          if (ok.has(p.id)) {
            p.entry.held = false;
            summary.visibilityReset += 1;
          }
        }
        pending = pending.filter((p) => !ok.has(p.id));
      } catch {
        // Retry the whole chunk on the next attempt.
      }
    }
    summary.visibilityResetFailed += pending.length;
  }
}
