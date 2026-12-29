# Nexus · Time Travel Debugger

A runnable Java 21 distributed checkout with a recorded decision history. Crash Payment immediately after a debit commits, watch it recover and then fork the same order into a simulated refund. The live ledger and stock stay untouched by the fork.

![Recorded debugger walkthrough](docs/demo.gif)

[Architecture and interview guide](Nexus-Architecture.md) · [HTTP route reference](contracts/openapi.json) · [Kafka envelope](contracts/envelope.schema.json) · [Verification notes](docs/verification.md)

## Start locally

If you have the **Nexus-Ready** bundle, extract it and run `docker compose up -d` from its Nexus folder with Docker Desktop running. It already contains the built JARs and browser bundle. Allow time for image downloads and application startup. Open [the workspace](http://127.0.0.1:3000) when the containers are ready. The source build below is for developers.

Install JDK 21, Node.js 22.12+ or 24, npm and Docker Compose v2 with Linux containers. Use Docker Desktop with several GB of RAM available. The first build downloads dependencies and images. A Gradle wrapper is included.

**Windows PowerShell**, from this directory

```powershell
.\start.ps1
```

**Linux or macOS**

```sh
sh start.sh
```

The script builds both executable JARs and React, starts the data and monitoring stack, recreates the application containers and probes the APIs. After the first build, use `docker compose up -d` and `node tests/ready.mjs` to start without rebuilding. Run the full script again after code changes. Close other local apps using ports 3000, 3001, 8080 or 9090 before starting.

| Local link | Purpose |
|---|---|
| [Order workspace](http://127.0.0.1:3000) | Checkout, saga history, simulations and chaos |
| [Nexus dashboard](http://127.0.0.1:3001/d/nexus) | Health, transitions, pending messages, audit errors, database pools and HTTP traffic |
| [Prometheus targets](http://127.0.0.1:9090/targets) | Six application targets |
| [Gateway](http://127.0.0.1:8080/actuator/health) | Application health |

**Local demo only.** Loopback ports, bootstrap credentials and publicly issued demo JWTs are intentional. Anyone with access to the demo API can operate the synthetic wallet and interrupt demo services. Never expose this Compose network or use real funds or credentials. The local demo has one customer, one USD wallet seeded with $5,000, three products and no external payment provider.

## Present it in 60 seconds

1. Open the workspace. Select **Chaos controls → Payment → Exit after debit commit**. Arm the fault.
2. Place the default two-headphone order for $25 within 30 seconds. Observe DEBITING as Payment restarts. Its durable outbox survives the process exit. A slow restart can instead result in compensation after the 35-second demo deadline.
3. Select **Ledger**. A confirmed order has two signed entries for one transfer. Check **Services** to see the receipt, participant messages and trace link. Allow a few seconds for trace export.
4. Click decision 2, then **What if? → Debit commits, reply lost → Run simulation**. Check the assumed wallet balance. The branch reverses the transfer, releases the units and ends CANCELLED.
5. Close the dialog and select **Live**. Verify the confirmed order and unchanged ledger. To show real compensation, delay Inventory by six seconds and place another order. Its three-second reservation deadline wins.

A cold checkout or a busy laptop may take longer. Warm the stack with one successful order before recording. Seed data persists across restarts. The workspace lists the last 100 orders. Open an older timeline through the API by ID.

## Runtime structure

```mermaid
flowchart LR
  UI[React + nginx] --> GW[Spring Cloud Gateway]
  GW --> O[Order]
  GW --> I[Inventory]
  GW --> P[Payment]
  GW --> N[Notification]
  GW --> R[Replay]
  GW --> C[(Redis)]
  I --> C
  O -->|commands| K[Kafka]
  K --> I & P
  I & P -->|results| K
  K --> O
  O -->|decisions| K
  K --> N & R
  N --> K
  R -. history .-> O & I & P & N
  O --> A[(nx_order)]
  I --> B[(nx_inventory)]
  P --> D[(nx_payment)]
  N --> E[(nx_notification)]
  R --> F[(nx_replay)]
```

- **gateway/** runs Spring Cloud Gateway WebFlux, JWT validation and a Redis rate limiter. The local issuer gives the demo user customer, debug and admin scopes. Access tokens expire after one hour.
- **backend/** builds one versioned artifact launched as five independent processes via ROLE. Each uses its own database login, Flyway migrations, consumer group and HTTP controllers. The shared artifact keeps the pure saga policy identical between live decisions and simulation. Independent deployments must coordinate compatible wire schemas.
- **Orders.java and Saga.java** own the serial decision stream, expected version, checkout identity, timers, retries, review and compensation. The API returns 202 once the local transaction commits. The event payload retains the normalized input, resulting snapshot and outgoing command. Historical reconstruction validates every sequence and state boundary.
- **Bus.java** writes durable outbox messages with each transaction and marks publication after Kafka acknowledgement. Incoming IDs, participant effects and new facts commit together before offset acknowledgement. A crash can duplicate delivery. Unique operation keys and cancellation fences protect local business effects. Poison messages go to local quarantine and a group DLT after retries.
- **Participants.java** serializes stock rows in SKU order with a conditional version and supply check. Redis leases are advisory. Payment locks the wallet, posts signed entries into order-specific escrow and fences a late debit after reversal. PostgreSQL checks journal balance at commit. Notification inserts one in-app receipt.
- **Replay.java and Simulation.java** index participant facts, retrieve service histories, stream decisions over authenticated fetch/SSE and run isolated in-memory branches. Simulations fork at the reservation result. They support success, decline, timeout before commit and commit with lost reply. Displayed time across services is observational. Follow causeId to establish causality.
- **infra/** holds PostgreSQL bootstrap, nginx and telemetry provisioning. Spring Boot emits JSON logs and exports spans via OpenTelemetry Collector to Tempo. Grafana queries Tempo and Prometheus. **ui/** uses React, TypeScript and Vite.

## API example

```powershell
$base = 'http://127.0.0.1:3000/v1'
$headers = @{
  Authorization = 'Bearer ' + (Invoke-RestMethod "$base/session").token
  'Idempotency-Key' = [guid]::NewGuid().ToString()
}
$body = @{
  checkoutId = [guid]::NewGuid().ToString()
  walletId = 'demo'
  currency = 'USD'
  lines = @(@{sku='BLUE';qty=2})
} | ConvertTo-Json -Depth 4
$order = Invoke-RestMethod "$base/orders" -Headers $headers -Method Post -ContentType 'application/json' -Body $body
Invoke-RestMethod "$base/orders/$($order.orderId)" -Headers $headers
Invoke-RestMethod "$base/debug/$($order.orderId)/timeline" -Headers $headers
```

Retry an uncertain HTTP result with the same key and body. Changing the body under an existing key yields 409. Mutating requests require an Idempotency-Key. Cancellation and review resume require the current quoted version in If-Match. All monetary API values represent cents. API simulation and trace results use the live, generated IDs.

## Tests and operations

Run tests sequentially against an otherwise idle demo. Successful real checkouts use the seeded balance and stock.

```powershell
.\gradlew.bat test
node tests/e2e.mjs
node tests/e2e.mjs --delay
node tests/e2e.mjs --mid-debit
node tests/e2e.mjs --crash
$env:CHROME_CHANNEL = 'chrome'
Push-Location ui
.\node_modules\.bin\playwright.cmd test
Pop-Location
```

On Linux run `sh gradlew test`, use the same Node commands, then run `cd ui && npx playwright install --with-deps chromium && npx playwright test`. Docker is required for the PostgreSQL tests. The test JVM uses Docker API 1.44 by default, overridable with DOCKER_API_VERSION. From ui, `node record.mjs` recreates the GIF with Playwright and ffmpeg when the most recent order is confirmed.

For a small k6 smoke run in PowerShell

```powershell
docker run --rm --network nexus_default -v "${PWD}/tests:/work:ro" grafana/k6:1.0.0 run --quiet /work/load.js
```

The default workload is two orders/s for five seconds. Set RATE and DURATION inside the k6 container for other runs. One demo principal is limited to 60 tokens/s with a burst of 100 per route. The single wallet, stock, trace sampling and broker are deliberately local. This environment cannot demonstrate the architecture's 1,000 orders/s target.

- `docker compose ps` lists containers. `docker compose logs --tail 100 order payment` shows decisions and participant work. Inspect the order ID, trace ID and journal before retrying.
- After manually recreating backend containers, Docker can assign different IPs. If routes return 404 despite healthy services, run `docker compose restart gateway` and `node tests/ready.mjs` to refresh cached destinations. The startup scripts recreate the gateway with the backend.
- If a response is missing, check the oldest pending outbox, broker health and participant database before intervening. A REVIEW needs a diagnosis, then a resume with a ticket. Avoid manually changing projections or balances.
- `docker compose stop` pauses the stack. `docker compose down` removes the runtime containers but keeps the named PostgreSQL and Kafka volumes. Do not remove these volumes if history matters.
- GitHub Actions builds and tests on pushes and pull requests and retains the JARs, frontend bundle, test report and screenshots. It does not deploy externally.

## Implementation boundaries

The linked architecture describes the larger production design. This implementation is a local portfolio system. It uses one PostgreSQL server with five databases, a single Kafka broker, a local JWT issuer, a shared backend build, short history streams and a restricted payment simulator. There is no production identity provider, high-availability failover, multi-tenant isolation, external settlement, archival pipeline or automated DLT redrive. The deployment and large-scale benchmarks in the design have not been performed. The event schema and OpenAPI files document the running demo's envelope and routes. They do not enforce every business payload field.

