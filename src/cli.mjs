#!/usr/bin/env node
// sqs-safe-redrive CLI
//
//   redrive --source <queue-url> [--target <queue-url>] (--dry-run | --apply)
//           [--endpoint <url>] [--region <region>] [--budget-ms N] [--cleanup-budget-ms N]
//           [--max-messages N] [--wait-seconds N] [--batch-size N]
//   bench   [--messages N] [--seed N] [--out <file>]
//
// Credentials come from AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and
// AWS_SESSION_TOKEN. Output is one JSON document on stdout.
// Exit codes: 0 clean stop (drained, max_messages, budget), 2 usage error,
// 3 halted for safety (delete_failed, send_failed, receive_errors, repeats,
// aborted) or a bench invariant failed.

import fs from "node:fs";
import path from "node:path";
import { createSqsClient, credentialsFromEnv } from "./sqs-client.mjs";
import { redrive, CLEAN_STOPS } from "./redrive.mjs";
import { runFaultBench } from "./bench.mjs";

const USAGE = `usage:
  sqs-safe-redrive redrive --source <queue-url> [--target <queue-url>] (--dry-run | --apply) [options]
  sqs-safe-redrive bench [--messages N] [--seed N] [--out file]

redrive options:
  --endpoint <url>          SQS endpoint (default https://sqs.<region>.amazonaws.com)
  --region <region>         default AWS_REGION or us-east-1
  --budget-ms N             intake time budget (default 60000)
  --cleanup-budget-ms N     visibility-restore budget (default 30000)
  --max-messages N          stop after N messages
  --wait-seconds N          long-poll wait per receive, 0..20 (default 1)
  --batch-size N            messages per receive, 1..10 (default 10)`;

class UsageError extends Error {}

function parseArgs(argv) {
  const [command, ...rest] = argv;
  const flags = {};
  for (let i = 0; i < rest.length; i += 1) {
    const a = rest[i];
    if (!a.startsWith("--")) throw new UsageError(`unexpected argument: ${a}`);
    const key = a.slice(2);
    if (key === "dry-run" || key === "apply" || key === "help") {
      flags[key] = true;
      continue;
    }
    const value = rest[i + 1];
    if (value === undefined || value.startsWith("--")) throw new UsageError(`--${key} needs a value`);
    flags[key] = value;
    i += 1;
  }
  return { command, flags };
}

function intFlag(flags, key, fallback) {
  if (flags[key] === undefined) return fallback;
  if (!/^\d+$/.test(flags[key])) throw new UsageError(`--${key} must be a non-negative integer`);
  return Number(flags[key]);
}

const KNOWN = {
  redrive: new Set(["source", "target", "dry-run", "apply", "endpoint", "region", "budget-ms", "cleanup-budget-ms", "max-messages", "wait-seconds", "batch-size"]),
  bench: new Set(["messages", "seed", "out"])
};

async function main(argv) {
  const { command, flags } = parseArgs(argv);
  if (!command || flags.help || !KNOWN[command]) {
    process.stderr.write(`${USAGE}\n`);
    return command && !flags.help ? 2 : flags.help ? 0 : 2;
  }
  for (const k of Object.keys(flags)) if (!KNOWN[command].has(k)) throw new UsageError(`unknown option --${k}`);

  if (command === "bench") {
    const report = await runFaultBench({ messages: intFlag(flags, "messages", 5000), seed: intFlag(flags, "seed", 1) });
    const text = `${JSON.stringify(report, null, 2)}\n`;
    if (flags.out) {
      fs.mkdirSync(path.dirname(path.resolve(flags.out)), { recursive: true });
      fs.writeFileSync(flags.out, text);
    }
    const lines = [...report.dryRun.invariants, ...report.apply.invariants].map((i) => `${i.ok ? "PASS" : "FAIL"} ${i.name}`);
    process.stderr.write(`${lines.join("\n")}\n`);
    process.stdout.write(JSON.stringify({ ok: report.ok, messages: report.messages, seed: report.seed, durationMs: report.durationMs, applyRuns: report.apply.runs, injected: { dryRun: report.dryRun.injected, apply: report.apply.injected } }) + "\n");
    return report.ok ? 0 : 3;
  }

  if (Boolean(flags["dry-run"]) === Boolean(flags.apply)) throw new UsageError("choose exactly one of --dry-run or --apply");
  if (!flags.source) throw new UsageError("--source is required");
  if (flags.apply && !flags.target) throw new UsageError("--target is required with --apply");
  const region = flags.region ?? process.env.AWS_REGION ?? "us-east-1";
  const endpoint = flags.endpoint ?? `https://sqs.${region}.amazonaws.com`;
  const client = createSqsClient({ endpoint, region, credentials: credentialsFromEnv() });
  const controller = new AbortController();
  const onSignal = () => controller.abort();
  process.once("SIGINT", onSignal);
  process.once("SIGTERM", onSignal);
  const options = {};
  for (const [flag, key] of [["budget-ms", "budgetMs"], ["cleanup-budget-ms", "cleanupBudgetMs"], ["max-messages", "maxMessages"], ["wait-seconds", "waitTimeSeconds"], ["batch-size", "batchSize"]]) {
    const v = intFlag(flags, flag, undefined);
    if (v !== undefined) options[key] = v;
  }
  let summary;
  try {
    summary = await redrive({
      client,
      sourceQueueUrl: flags.source,
      targetQueueUrl: flags.target,
      mode: flags.apply ? "apply" : "dry-run",
      abortSignal: controller.signal,
      ...options
    });
  } catch (err) {
    if (err instanceof TypeError) throw new UsageError(err.message);
    throw err;
  } finally {
    process.removeListener("SIGINT", onSignal);
    process.removeListener("SIGTERM", onSignal);
  }
  summary.intakeElapsedMs = Math.round(summary.intakeElapsedMs);
  summary.elapsedMs = Math.round(summary.elapsedMs);
  process.stdout.write(`${JSON.stringify(summary)}\n`);
  return CLEAN_STOPS.has(summary.stoppedReason) && summary.visibilityResetFailed === 0 ? 0 : 3;
}

main(process.argv.slice(2)).then(
  (code) => {
    process.exitCode = code;
  },
  (err) => {
    if (err instanceof UsageError) {
      process.stderr.write(`error: ${err.message}\n${USAGE}\n`);
      process.exitCode = 2;
    } else {
      process.stderr.write(`error: ${err && err.name ? err.name : "Error"}\n`);
      process.exitCode = 3;
    }
  }
);
