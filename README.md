# sqs-safe-redrive

Safe, bounded redrive of an SQS dead-letter queue back to its source queue: per-call deadlines, a time budget checked before every message, at-least-once guarantees under failure, and a dry run that leaves every message visible again. Ships with a local mock SQS server and a fault-injection harness that proves those properties on 5,000 messages.

Clean-room, written from scratch. Node.js 22+, ESM, zero runtime dependencies (the SigV4 signer and the SQS JSON-protocol client are included).

## Guarantees

| Property | How |
| --- | --- |
| No silent drops | A message is deleted from the source only after the send to the target succeeded. A failed or stalled delete **halts intake**. The worst case is a duplicate in the target, never a loss. |
| Per-call deadlines | `AbortSignal.timeout` on every call: receive = `waitTimeSeconds` + 5 s, send 5 s, delete 5 s, visibility change 5 s. |
| Strict time budget | Checked before every receive (with room for that receive's deadline) and **before every single message** (with room for its send and delete deadlines), so intake never runs past `budgetMs`. |
| Deduplication | By `MessageId`, keeping the **newest** `ReceiptHandle` (older handles stop working after a redelivery). |
| Runaway protection | Halts after 3 consecutive batches that contain only repeats. |
| Dry run leaves nothing hidden | In a `finally` block, every message still held gets its visibility reset to 0 (batched, retried), inside `cleanupBudgetMs`. |
| Accountable | A JSON summary: `received`, `unique`, `processed`, `duplicates`, `sent`, `deleted`, `visibilityReset`, `visibilityResetFailed`, `receiveErrors`, `sendErrors`, `deleteErrors`, `stoppedReason`, `intakeElapsedMs`, `elapsedMs`. |

## CLI

```sh
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_REGION=eu-west-1
npx sqs-safe-redrive redrive --source https://sqs.eu-west-1.amazonaws.com/123456789012/orders-dlq --dry-run
npx sqs-safe-redrive redrive --source <dlq-url> --target <queue-url> --apply --budget-ms 120000
npx sqs-safe-redrive bench --messages 5000 --seed 1 --out artifacts/fault-bench.json
```

Options: `--endpoint`, `--region`, `--budget-ms`, `--cleanup-budget-ms`, `--max-messages`, `--wait-seconds` (0..20), `--batch-size` (1..10). Exactly one of `--dry-run` or `--apply` is required.

Exit codes: `0` clean stop (`drained`, `max_messages`, `budget`), `2` usage error, `3` safety halt (`delete_failed`, `send_failed`, `receive_errors`, `repeats`, `aborted`), a failed visibility restore, or a failed bench invariant. `SIGINT` and `SIGTERM` stop intake and still restore visibility.

## Library

```js
import { redrive } from "sqs-safe-redrive";
import { createSqsClient, credentialsFromEnv } from "sqs-safe-redrive/client";

const client = createSqsClient({ endpoint: "https://sqs.eu-west-1.amazonaws.com", region: "eu-west-1", credentials: credentialsFromEnv() });
const summary = await redrive({ client, sourceQueueUrl, targetQueueUrl, mode: "apply", budgetMs: 120_000 });
```

## Verify it yourself

```sh
npm test               # 41 behaviour tests over real HTTP against the mock
npm run fault-bench    # 5,000-message fault-injection bench, writes artifacts/fault-bench.json
npm run mutation-test  # 18 source mutants, all must be killed; writes artifacts/mutation-report.json
```

The mock (`src/mock-sqs-server.mjs`) speaks the SQS JSON 1.0 protocol over real HTTP, requires a SigV4-shaped `Authorization` header, enforces strict receipt handles (only the newest handle of a message works), and injects seeded faults per call: **stall** (held until the client gives up, never applied), **resetBefore** (socket destroyed before anything happens), **resetAfter** (applied, then the response is lost), **error** (500, not applied), plus **duplicate** redeliveries of in-flight messages under fresh handles. Its audit API checks message conservation against the original bodies.

What the 5,000-message proofs check (seed 1, deterministic):

- **Dry run:** 0 lost, 0 left invisible, all 5,000 restored, client duplicate count equal to the mock's redelivery count, every injected receive fault counted, nothing written, inside budget.
- **Apply, repeated until drained:** 0 lost, every original in the target, every failed delete halted intake, and the number of extra target copies equals exactly the injected faults that leave the outcome ambiguous: sends applied with a lost response, plus deletes that were not applied.
- Per run: `received = unique + duplicates`, intake within `budgetMs`, total within `budgetMs + cleanupBudgetMs`.

Other tests cover each delete fault kind on a chosen message, a failed send, receive-error streaks, the repeat halt and its reset, heavy duplicate redelivery (stale handles would fail), a lost receive response (hidden only until its timeout, never lost), the per-message budget check under a virtual clock, the real 5-second default deadlines, `maxMessages`, external abort, fail-closed configuration (FIFO refused), the published SigV4 known answer, canonicalization, and the CLI end to end.

## Limits

- **FIFO queues are refused.** They need message group and deduplication ids, which this version does not carry over.
- **A lost receive response** (the service applied the receive, the response never arrived) leaves those messages hidden until their visibility timeout. The client never saw their handles, so it cannot restore them early. They are not lost.
- **Verified against the bundled mock**, implemented from the public SQS API reference. The SigV4 signer matches the published known-answer example. It has not been run here against live AWS.
- Message system attributes and the original `SentTimestamp` are not preserved; bodies and message attributes are.
- See [FAILURE_MODES.md](FAILURE_MODES.md).

## License

MIT, see [LICENSE](LICENSE).
