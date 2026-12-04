// Fault-injection bench: a dry run and a full apply redrive of N messages
// against the local mock under injected stalls, connection resets, failed
// calls and duplicate deliveries. Returns a report with every invariant
// checked and the evidence behind it.

import { startMockSqs } from "./mock-sqs-server.mjs";
import { createSqsClient } from "./sqs-client.mjs";
import { redrive } from "./redrive.mjs";

export const BENCH_DEADLINES = Object.freeze({
  waitTimeSeconds: 0,
  receiveGraceMs: 250,
  sendTimeoutMs: 250,
  deleteTimeoutMs: 250,
  visibilityTimeoutMs: 250,
  budgetMs: 60000,
  cleanupBudgetMs: 20000,
  maxConsecutiveReceiveErrors: 5
});

// Scheduling slack allowed on top of the configured budgets.
export const SLACK_MS = 150;

export const DRY_RUN_FAULTS = Object.freeze({
  receive: { stall: 0.005, resetBefore: 0.005, error: 0.005 },
  visibility: { stall: 0.005, resetBefore: 0.01, error: 0.005 },
  duplicate: 0.05
});

export const APPLY_FAULTS = Object.freeze({
  receive: { stall: 0.005, resetBefore: 0.005, error: 0.005 },
  send: { stall: 0.001, resetBefore: 0.001, resetAfter: 0.001, error: 0.001 },
  delete: { stall: 0.001, resetBefore: 0.001, resetAfter: 0.001, error: 0.001 },
  visibility: { resetBefore: 0.005 },
  duplicate: 0.02
});

const FAKE_CREDENTIALS = Object.freeze({ accessKeyId: "AKIDLOCALMOCK", secretAccessKey: "local-mock-secret-not-real" });

function check(list, name, ok, detail) {
  list.push({ name, ok: Boolean(ok), detail });
}

export async function runDryRunBench({ messages = 5000, seed = 1 } = {}) {
  const mock = await startMockSqs({ seed, faults: DRY_RUN_FAULTS, requireSigV4: true });
  try {
    const source = mock.queueUrl("dlq");
    const originals = mock.seedMessages("dlq", messages);
    const client = createSqsClient({ endpoint: mock.endpoint, credentials: FAKE_CREDENTIALS });
    const summary = await redrive({ client, sourceQueueUrl: source, mode: "dry-run", ...BENCH_DEADLINES });
    const audit = mock.audit({ source: "dlq", originals });
    const st = mock.stats;
    const invariants = [];
    check(invariants, "dry-run inspected every message once", summary.processed === messages && summary.unique === messages, { processed: summary.processed, unique: summary.unique });
    check(invariants, "zero messages lost", audit.lost === 0 && audit.sourceRemaining === messages, audit);
    check(invariants, "zero messages left invisible after dry-run", audit.sourceInvisible === 0 && summary.visibilityResetFailed === 0, { sourceInvisible: audit.sourceInvisible, visibilityResetFailed: summary.visibilityResetFailed });
    check(invariants, "every received message had its visibility restored", summary.visibilityReset === messages, { visibilityReset: summary.visibilityReset });
    check(invariants, "dry-run wrote nothing anywhere", summary.sent === 0 && summary.deleted === 0, { sent: summary.sent, deleted: summary.deleted });
    check(invariants, "duplicate accounting is exact", summary.duplicates === st.duplicateDeliveries && summary.received === summary.unique + summary.duplicates, { clientDuplicates: summary.duplicates, mockDuplicateDeliveries: st.duplicateDeliveries, received: summary.received });
    const injectedReceiveFaults = st.receive.stall + st.receive.resetBefore + st.receive.error;
    check(invariants, "every injected receive fault was counted", summary.receiveErrors === injectedReceiveFaults, { receiveErrors: summary.receiveErrors, injected: injectedReceiveFaults });
    check(invariants, "budget respected", summary.intakeElapsedMs <= BENCH_DEADLINES.budgetMs + SLACK_MS && summary.elapsedMs <= BENCH_DEADLINES.budgetMs + BENCH_DEADLINES.cleanupBudgetMs + SLACK_MS, { intakeElapsedMs: Math.round(summary.intakeElapsedMs), elapsedMs: Math.round(summary.elapsedMs) });
    check(invariants, "stopped because the queue drained", summary.stoppedReason === "drained", { stoppedReason: summary.stoppedReason });
    return { phase: "dry-run", messages, seed, summary, audit, injected: st, invariants, ok: invariants.every((i) => i.ok) };
  } finally {
    await mock.close();
  }
}

export async function runApplyBench({ messages = 5000, seed = 1, maxRuns = 2000 } = {}) {
  const mock = await startMockSqs({ seed: seed + 1000, faults: APPLY_FAULTS, requireSigV4: true });
  try {
    const source = mock.queueUrl("dlq");
    const target = mock.queueUrl("main");
    const originals = mock.seedMessages("dlq", messages);
    const client = createSqsClient({ endpoint: mock.endpoint, credentials: FAKE_CREDENTIALS });
    const runs = [];
    const perRunFailures = [];
    let clockAdvances = 0;
    for (let i = 0; i < maxRuns; i += 1) {
      mock.resetDeliveryTracking();
      const s = await redrive({ client, sourceQueueUrl: source, targetQueueUrl: target, mode: "apply", ...BENCH_DEADLINES });
      runs.push(s);
      if (s.duplicates !== mock.stats.duplicateDeliveries) perRunFailures.push({ run: i, why: "duplicate accounting", s });
      if (s.received !== s.unique + s.duplicates) perRunFailures.push({ run: i, why: "received != unique + duplicates", s });
      if (s.intakeElapsedMs > BENCH_DEADLINES.budgetMs + SLACK_MS) perRunFailures.push({ run: i, why: "intake budget", s });
      if (s.elapsedMs > BENCH_DEADLINES.budgetMs + BENCH_DEADLINES.cleanupBudgetMs + SLACK_MS) perRunFailures.push({ run: i, why: "total budget", s });
      if (s.deleted > s.sent) perRunFailures.push({ run: i, why: "deleted more than sent", s });
      const snap = mock.snapshot("dlq");
      if (snap.length === 0) break;
      if (s.stoppedReason === "drained" && snap.every((m) => !m.visible)) {
        // Only messages whose visibility restore failed are left; let them time out.
        mock.advanceClock(3600 * 1000);
        clockAdvances += 1;
      }
    }
    const audit = mock.audit({ source: "dlq", target: "main", originals });
    const st = mock.stats;
    const totals = runs.reduce((acc, s) => {
      for (const k of ["received", "processed", "duplicates", "sent", "deleted", "visibilityReset", "visibilityResetFailed", "receiveErrors", "sendErrors", "deleteErrors"]) acc[k] = (acc[k] ?? 0) + s[k];
      acc.stops[s.stoppedReason] = (acc.stops[s.stoppedReason] ?? 0) + 1;
      return acc;
    }, { stops: {} });
    const expectedExtra = st.send.resetAfter + st.delete.stall + st.delete.resetBefore + st.delete.error;
    const invariants = [];
    check(invariants, "zero messages lost", audit.lost === 0 && audit.strangers === 0, audit);
    check(invariants, "source fully drained", audit.sourceRemaining === 0, { sourceRemaining: audit.sourceRemaining });
    check(invariants, "every original reached the target", audit.targetUnique === messages, { targetUnique: audit.targetUnique });
    check(invariants, "extra target copies exactly match injected ambiguous faults", audit.targetExtraCopies === expectedExtra, { targetExtraCopies: audit.targetExtraCopies, sendResetAfter: st.send.resetAfter, deleteNotApplied: st.delete.stall + st.delete.resetBefore + st.delete.error });
    check(invariants, "every failed delete halted intake", totals.deleteErrors === (totals.stops.delete_failed ?? 0), { deleteErrors: totals.deleteErrors, haltsOnDelete: totals.stops.delete_failed ?? 0 });
    check(invariants, "client-observed deletes equal applied deletes minus lost responses", totals.deleted === st.delete.applied - st.delete.resetAfter, { clientDeleted: totals.deleted, mockApplied: st.delete.applied, lostResponses: st.delete.resetAfter });
    check(invariants, "per-run accounting and budgets held", perRunFailures.length === 0, perRunFailures.slice(0, 3));
    return { phase: "apply", messages, seed, runs: runs.length, clockAdvances, totals, audit, injected: st, invariants, ok: invariants.every((i) => i.ok) };
  } finally {
    await mock.close();
  }
}

export async function runFaultBench({ messages = 5000, seed = 1 } = {}) {
  const started = performance.now();
  const dryRun = await runDryRunBench({ messages, seed });
  const apply = await runApplyBench({ messages, seed });
  return {
    tool: "sqs-safe-redrive fault-bench",
    node: process.version,
    platform: process.platform,
    messages,
    seed,
    durationMs: Math.round(performance.now() - started),
    ok: dryRun.ok && apply.ok,
    dryRun,
    apply
  };
}
