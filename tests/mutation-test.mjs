#!/usr/bin/env node
// Source-level mutation testing.
//
// For each mutant: copy src/ to a temporary directory, apply one realistic
// defect (the search text must occur exactly once), and run the real suite
// against the copy through SR_SRC_DIR. Every mutant must make the suite fail.
// The report lists which tests failed for each mutant, so a kill can be
// traced to the behaviour it broke. Written to artifacts/mutation-report.json.

import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const root = path.resolve(import.meta.dirname, "..");
const srcDir = path.join(root, "src");
const suite = path.join(root, "tests", "redrive.test.mjs");

const MUTANTS = [
  {
    id: "no-visibility-restore",
    file: "redrive.mjs",
    find: "    await restoreVisibility(client, sourceQueueUrl, [...seen.values()].filter((e) => e.held), o, now, summary);\n",
    replace: "",
    why: "dry-run leaves every received message invisible"
  },
  {
    id: "keep-oldest-receipt-handle",
    file: "redrive.mjs",
    find: "prev.receiptHandle = m.receiptHandle; // newest handle wins",
    replace: "/* keep the first handle */",
    why: "stale receipt handles cannot restore visibility after a redelivery"
  },
  {
    id: "budget-checked-per-batch-only",
    file: "redrive.mjs",
    find: "        if (remaining() <= perMessageReserve) { stop(\"budget\"); break outer; }\n",
    replace: "",
    why: "a slow batch runs past the time budget"
  },
  {
    id: "delete-failure-continues",
    file: "redrive.mjs",
    find: "          summary.deleteErrors += 1;\n          stop(\"delete_failed\");\n          break outer;",
    replace: "          summary.deleteErrors += 1;\n          continue;",
    why: "intake keeps going after a failed delete"
  },
  {
    id: "send-failure-continues",
    file: "redrive.mjs",
    find: "          summary.sendErrors += 1;\n          stop(\"send_failed\");\n          break outer;",
    replace: "          summary.sendErrors += 1;\n          continue;",
    why: "intake keeps going after a failed send"
  },
  {
    id: "delete-without-deadline",
    file: "redrive.mjs",
    find: "await client.delete(sourceQueueUrl, entry.receiptHandle, { signal: deadline(o.deleteTimeoutMs) });",
    replace: "await client.delete(sourceQueueUrl, entry.receiptHandle, {});",
    why: "a stalled delete hangs the redrive forever"
  },
  {
    id: "send-without-deadline",
    file: "redrive.mjs",
    find: "{ signal: deadline(o.sendTimeoutMs) }",
    replace: "{}",
    why: "a stalled send hangs the redrive forever"
  },
  {
    id: "receive-deadline-without-grace",
    file: "redrive.mjs",
    find: "{ signal: deadline(wait * 1000 + o.receiveGraceMs) }",
    replace: "{ signal: deadline(Math.max(wait * 1000, 50)) }",
    why: "the receive deadline does not leave room past the long-poll wait"
  },
  {
    id: "repeats-never-halt",
    file: "redrive.mjs",
    find: "if (repeatBatches >= o.maxRepeatBatches) { stop(\"repeats\"); break; }",
    replace: "if (false) { stop(\"repeats\"); break; }",
    why: "repeated redeliveries loop until the budget runs out"
  },
  {
    id: "repeat-streak-not-reset",
    file: "redrive.mjs",
    find: "      repeatBatches = 0;\n\n      for (const entry of fresh)",
    replace: "\n      for (const entry of fresh)",
    why: "non-consecutive repeat batches trigger a halt"
  },
  {
    id: "duplicates-not-counted",
    file: "redrive.mjs",
    find: "          summary.duplicates += 1;",
    replace: "          summary.duplicates += 0;",
    why: "duplicate accounting drifts from what was received"
  },
  {
    id: "visibility-no-retry",
    file: "redrive.mjs",
    find: "attempt < o.visibilityRetries && pending.length > 0",
    replace: "attempt < 1 && pending.length > 0",
    why: "one transient fault leaves messages invisible"
  },
  {
    id: "dry-run-writes",
    file: "redrive.mjs",
    find: "if (mode === \"dry-run\") {\n          summary.processed += 1;",
    replace: "if (mode === \"dry-run\" && false) {\n          summary.processed += 1;",
    why: "dry-run sends and deletes"
  },
  {
    id: "fifo-accepted",
    file: "redrive.mjs",
    find: "if (typeof url === \"string\" && url.endsWith(\".fifo\"))",
    replace: "if (false)",
    why: "FIFO queues are redriven without group ids"
  },
  {
    id: "max-messages-per-batch-only",
    file: "redrive.mjs",
    find: "        if (summary.processed >= o.maxMessages) { stop(\"max_messages\"); break outer; }\n",
    replace: "",
    why: "maxMessages overshoots by up to a batch"
  },
  {
    id: "restore-skips-held-after-dedup",
    file: "redrive.mjs",
    find: "          prev.held = true;\n",
    replace: "",
    prelude: { find: "          summary.deleted += 1;\n          summary.processed += 1;\n          entry.held = false;", replace: "          summary.deleted += 1;\n          summary.processed += 1;\n          entry.held = false;\n          entry.done = true;" },
    why: "redelivered copies are not tracked as held"
  },
  {
    id: "sigv4-wrong-terminator",
    file: "sigv4.mjs",
    find: "const kSigning = hmac(kService, \"aws4_request\");",
    replace: "const kSigning = hmac(kService, \"aws4\");",
    why: "signatures stop matching the SigV4 specification"
  },
  {
    id: "sigv4-unsorted-query",
    file: "sigv4.mjs",
    find: "  pairs.sort(",
    replace: "  pairs.reverse(",
    why: "canonical query string is not sorted"
  }
];

function applyOnce(text, find, replace, label) {
  const first = text.indexOf(find);
  if (first === -1) throw new Error(`${label}: search text not found`);
  if (text.indexOf(find, first + 1) !== -1) throw new Error(`${label}: search text occurs more than once`);
  return text.slice(0, first) + replace + text.slice(first + find.length);
}

function copySrc(target) {
  fs.mkdirSync(target, { recursive: true });
  for (const name of fs.readdirSync(srcDir)) {
    const text = fs.readFileSync(path.join(srcDir, name), "utf8").replace(/\r\n/g, "\n");
    fs.writeFileSync(path.join(target, name), text);
  }
}

function runSuite(dir) {
  return new Promise((resolve) => {
    const env = { ...process.env };
    if (dir) env.SR_SRC_DIR = dir;
    else delete env.SR_SRC_DIR;
    const child = spawn(process.execPath, ["--test", "--test-reporter=spec", "--test-timeout=30000", "--test-force-exit", suite], { env, stdio: ["ignore", "pipe", "pipe"] });
    let out = "";
    child.stdout.on("data", (d) => { out += d; });
    child.stderr.on("data", (d) => { out += d; });
    const timer = setTimeout(() => child.kill("SIGKILL"), 180000);
    child.on("exit", (code, signal) => {
      clearTimeout(timer);
      const failed = [...new Set(out.split("\n").filter((l) => /^\s*\u2716 /.test(l)).map((l) => l.replace(/^\s*\u2716 /, "").replace(/ \([\d.]+m?s\)$/, "").trim()))];
      resolve({ code, signal, out, failed });
    });
  });
}

async function pool(items, limit, fn) {
  const results = new Array(items.length);
  let next = 0;
  await Promise.all(Array.from({ length: limit }, async () => {
    while (next < items.length) {
      const i = next;
      next += 1;
      results[i] = await fn(items[i]);
    }
  }));
  return results;
}

// Fail fast if a mutant no longer matches the source.
for (const m of MUTANTS) {
  const text = fs.readFileSync(path.join(srcDir, m.file), "utf8").replace(/\r\n/g, "\n");
  const pre = m.prelude ? applyOnce(text, m.prelude.find, m.prelude.replace, `${m.id} prelude`) : text;
  applyOnce(pre, m.find, m.replace, m.id);
}

const started = Date.now();
const baseline = await runSuite(null);
if (baseline.code !== 0) {
  console.error(baseline.out);
  console.error("Baseline suite failed: mutation testing needs a passing baseline.");
  process.exit(1);
}
console.log(`baseline passed in ${Date.now() - started}ms`);

const workRoot = fs.mkdtempSync(path.join(os.tmpdir(), "sr-mutants-"));
let results;
try {
  results = await pool(MUTANTS, Math.max(1, Math.min(3, os.cpus().length)), async (m) => {
    const dir = path.join(workRoot, m.id);
    copySrc(dir);
    const file = path.join(dir, m.file);
    let text = fs.readFileSync(file, "utf8");
    if (m.prelude) text = applyOnce(text, m.prelude.find, m.prelude.replace, `${m.id} prelude`);
    text = applyOnce(text, m.find, m.replace, m.id);
    fs.writeFileSync(file, text);
    const t0 = Date.now();
    const r = await runSuite(dir);
    const killed = r.code !== 0;
    console.log(`${killed ? "KILLED  " : "SURVIVED"} ${m.id} (${Date.now() - t0}ms): ${m.why}`);
    if (killed) console.log(`         failed: ${r.failed.slice(0, 3).join(" | ")}`);
    return { id: m.id, file: m.file, why: m.why, killed, exitCode: r.code, signal: r.signal, failedTests: r.failed.slice(0, 10) };
  });
} finally {
  fs.rmSync(workRoot, { recursive: true, force: true });
}

const killed = results.filter((r) => r.killed).length;
const report = {
  tool: "sqs-safe-redrive mutation-test",
  node: process.version,
  platform: process.platform,
  baselinePassed: true,
  mutants: results.length,
  killed,
  survived: results.length - killed,
  killRate: killed / results.length,
  durationMs: Date.now() - started,
  results
};
fs.mkdirSync(path.join(root, "artifacts"), { recursive: true });
fs.writeFileSync(path.join(root, "artifacts", "mutation-report.json"), `${JSON.stringify(report, null, 2)}\n`);
console.log(`\nmutants: ${results.length}  killed: ${killed}  survived: ${results.length - killed}  kill rate: ${(100 * killed / results.length).toFixed(1)}%`);
process.exit(killed === results.length ? 0 : 1);
