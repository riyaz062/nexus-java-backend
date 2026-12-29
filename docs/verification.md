# Local verification

Run on Windows with Docker Desktop Linux containers, Java 21, Node 24, Chrome and Compose. The checks use a synthetic customer. The generated order IDs below are examples from one run and will differ in a fresh installation.

| Check | Observed result |
|---|---|
| Gradle tests | 4 decision/replay tests and 4 Testcontainers PostgreSQL tests passed |
| Stock under contention | 32 different reservations, five available units, Redis unavailable. Five holds, zero remaining after release, late duplicate reserve fenced |
| Wallet under contention | 32 distinct $1,000 payment requests against $5,000. Five debits, five refunds after concurrent repeat attempts. Audit sum zero |
| Transaction boundaries | Aborted debit removed journal effects, event and outbox. Redelivery posted once. Database rejected an incomplete transfer and mutable history |
| HTTP and messaging | Five concurrent identical submissions returned one order ID. Same key with changed intent returned 409. One receipt per terminal order |
| Live confirmation | Order 38b603c4-4d04-41bc-9107-1710c97fb51f confirmed with two signed ledger entries |
| Inventory delayed six seconds | Order 23213e16-b58a-4fb0-9791-f62614ea9967 cancelled with no payment, free stock restored |
| Payment exit after commit | Order c627c396-759a-49f8-88f8-ebab418196b5 confirmed after a container restart. One debit pair and one receipt |
| Final 35-second demo deadline | Five simultaneous submissions returned order 9a77f9d7-a409-4060-8033-8d64e9a61e55. Payment exited after commit and restarted once. The order confirmed with two signed entries, one receipt and a clean audit |
| Payment exit mid-transaction | Order 8476694c-0f59-4e31-9377-f5d3449451cb timed out during Kafka group recovery. Redelivery and reversal produced one debit pair and one refund pair, a cancelled receipt, restored wallet and released stock. This exposed the long group timeout, so the Payment demo consumer session was subsequently shortened to 10 seconds |
| Replay | One trace ID across checkout decisions, sequence 1 reconstructed as RESERVING. Lost reply branch reversed the charge and released the stock. Live totals remained correct |
| Browser | Playwright checked checkout total $25, SSE connection, historical cursor, refund simulation, live journal and mobile viewport at 390 px |
| Monitoring | Prometheus reported six healthy targets. The Grafana Tempo data source returned traces |
| Startup | PowerShell startup rebuilt the apps, recreated service containers, preserved history and passed the API probes |

## k6 smoke measurement

One local Docker network, single demo wallet, one unit of BLUE per checkout. Two arrivals per second for five seconds. HTTP acceptance latency measured by k6 from the load container to the gateway. The session and warmup requests are excluded from the custom trend.

| Accepted | Dropped iterations | Failed HTTP requests | Median | p95 | p99 | Maximum |
|---|---|---|---|---|---|---|
| 10 of 10 | 0 | 0 | 26.14 ms | 40.84 ms | 44.32 ms | 45.20 ms |

This is an initial functional smoke sample. Quantiles from ten requests have little statistical power. No throughput claim at 1,000 orders/s, production failover claim or long-duration SLA follows from this run. See the [architecture](../Nexus-Architecture.md) for the proposed capacity workload and the [README](../README.md) for commands.

## Failure injection semantics

The original 20-second payment deadline exposed two valid outcomes. During one run the container restarted before the deadline and the order confirmed. On a slower restart, the reply arrived after about 24 seconds. The recorded path was CancellationStarted → LateResultObserved → ReversalAccepted → OrderCancelled. The wallet and stock both returned to their starting values. After measuring this behavior, the local demo deadline was increased to 35 seconds. The normal non-demo decision budget is five seconds. A payment timeout remains a request to reverse, never evidence that a debit failed.

MID_DEBIT consumes a one-shot trigger through a separate committed control transaction and exits while both journal entries are still uncommitted. PostgreSQL rolls back the business transaction and Kafka redelivers the unacknowledged command. AFTER_DEBIT_COMMIT commits the journal, inbox, payment fact and outbox, then exits before the handler acknowledges the Kafka record. In demo mode the relay shares a monitor with the Payment consumer so publication cannot slip through the crash boundary. In either case a late restart may trigger cancellation. Check both wallet and stock after the saga settles.
