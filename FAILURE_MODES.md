# Failure modes

Core rule: under any failure, keep the source copy. A duplicate in the target is acceptable; a lost message is not.

## Calls and deadlines

| Failure mode | Trigger | Behaviour | Proof |
| --- | --- | --- | --- |
| Delete stalls | Network partition, overloaded endpoint | Aborted after 5 s; intake halts with `delete_failed`; the message stays in the source (and is in the target). | `a stalled delete is abandoned after 5 s`; mutant `delete-without-deadline` |
| Delete fails outright | 5xx, reset before apply | Same halt; no loss. | `delete fault "error"`, `"resetBefore"` |
| Delete applied, response lost | Reset after apply | Counted as a delete error, intake halts; the message is gone from the source and in the target: no duplicate. | `delete fault "resetAfter"`; bench `deletes equal applied deletes minus lost responses` |
| Intake continues after a failed delete | Implementation bug | Prevented: any delete error stops intake. | mutant `delete-failure-continues` |
| Send stalls or fails | Target throttled or unreachable | Aborted after 5 s; halts with `send_failed`; nothing is deleted; message made visible again. | `a stalled send is abandoned after 5 s`, `a failed send halts`; mutants `send-without-deadline`, `send-failure-continues` |
| Send applied, response lost | Reset after apply | Halts; the source copy is restored, so the next run sends it again: one extra copy, exactly accounted for. | bench `extra target copies exactly match injected ambiguous faults` |
| Receive stalls | Long poll never returns | Aborted at `waitTimeSeconds` + 5 s; counted; 3 in a row stop intake with `receive_errors`. | `a stalled receive is abandoned after waitTime + 5 s` |
| Deadline shorter than the long poll | Deadline equal to the wait time | Prevented: the receive deadline always adds the 5 s grace. | `a full long poll ... is not cut short`; mutant `receive-deadline-without-grace` |
| Receive applied, response lost | Reset after the service dequeued | The client never sees the handles; those messages stay hidden until their visibility timeout, then reappear. Not lost. | `a lost receive response leaves those messages hidden only until their timeout` |

## Budget

| Failure mode | Trigger | Behaviour | Proof |
| --- | --- | --- | --- |
| A slow batch overruns the budget | Budget checked only per batch | The budget is checked before every message, with room for that message's send and delete deadlines. | virtual-clock test (8 of 10 messages, stops at 510 of 800 ms); mutant `budget-checked-per-batch-only` |
| A receive overruns the budget | Long poll started near the end | A receive starts only if its full deadline fits; the wait is shortened to fit. | `apply: budget is checked before every message` |
| Cleanup runs forever | Visibility restore stalls | Bounded by `cleanupBudgetMs`, each call capped by its 5 s deadline. Total wall clock is at most `budgetMs + cleanupBudgetMs`. | bench per-run budget checks |

## Duplicates and repeats

| Failure mode | Trigger | Behaviour | Proof |
| --- | --- | --- | --- |
| Duplicate delivery | SQS at-least-once delivery, visibility expiry | Deduplicated by `MessageId`; counted in `duplicates`. | bench `duplicate accounting is exact`; mutant `duplicates-not-counted` |
| Stale receipt handle | Redelivery issues a new handle, the old one stops working | The newest handle is kept, so restore and delete use a valid handle. | `heavy duplicate redelivery`; mutant `keep-oldest-receipt-handle` |
| Copy of an already-moved message | Redelivery after a successful delete | The copy is held again and made visible at the end (at worst a duplicate on the next run). | `a redelivered copy of an already-moved message is held and restored`; mutant `restore-skips-held-after-dedup` |
| Infinite loop over the same messages | Visibility timeout shorter than the run | Halts after 3 consecutive batches with only repeats; any fresh message resets the streak. | `halts after 3 consecutive batches of repeats`, `a batch with any fresh message resets the repeat streak`; mutants `repeats-never-halt`, `repeat-streak-not-reset` |

## Dry run

| Failure mode | Trigger | Behaviour | Proof |
| --- | --- | --- | --- |
| Messages left invisible | Restore skipped or failed | `finally` restores every held message to visibility 0, in batches of 10, retried up to 3 times. | bench `zero messages left invisible after dry-run`; mutants `no-visibility-restore`, `visibility-no-retry` |
| Dry run writes | Mode check bug | Dry run never sends or deletes. | `dry-run never writes`; mutant `dry-run-writes` |
| Restore cannot complete | Endpoint down after intake | Reported in `visibilityResetFailed` and exit code 3; messages reappear after their timeout. | CLI exit code rule |

## Configuration and input

| Failure mode | Trigger | Behaviour | Proof |
| --- | --- | --- | --- |
| FIFO queue | `.fifo` URL | Refused (group and deduplication ids are not carried). | `FIFO source`, `FIFO target`; mutant `fifo-accepted` |
| Ambiguous mode | Neither or both of `--dry-run` and `--apply` | Usage error, exit 2, nothing called. | CLI usage tests |
| Overshooting `maxMessages` | Cap checked per batch | Checked before every message. | `maxMessages stops exactly at the cap`; mutant `max-messages-per-batch-only` |
| Broken signing | SigV4 bug | Known-answer test and canonicalization property; the mock refuses unsigned requests. | SigV4 tests; mutants `sigv4-wrong-terminator`, `sigv4-unsorted-query` |
| Service error text in output | Error messages echo queue URLs or account ids | Errors keep only the AWS error code and HTTP status. | `src/sqs-client.mjs` |
