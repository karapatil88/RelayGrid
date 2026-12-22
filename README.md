<div align="center">

# RelayGrid

**A reliability engineering lab for asynchronous event delivery**

ASP.NET Core • SQLite • Fenced leases • Idempotency • Retry scheduler • Dead-letter recovery

</div>


## Why this exists

A webhook or background job usually succeeds on the happy path. The difficult part is surviving duplicate requests, concurrent workers, timeouts, downstream failures, and restarts without losing the customer's intent or producing duplicate effects. RelayGrid demonstrates those problems in an end-to-end, locally runnable lab.

The dashboard has two visibly distinct modes: **Browser Simulation** (no backend needed, synthetic events reside in memory) and **Live API** (ASP.NET Core, durable SQLite, background worker). The live implementation performs synthetic delivery only, committing its receipt and job state in a single transaction. No actual payment, order, shipment, customer data, or external system is involved.

## 90-second walkthrough

1. Launch the dashboard; generate a batch of synthetic events.
2. In **Fault Injection**, send a healthy event; press **Repeat same**. The original ID is returned and the duplicate counter increases.
3. Press **Try conflict**; the same key with changed data is rejected.
4. Inject a transient fault. Watch the scheduled retries and eventual success.
5. Inject a poison event. Inspect its trace, then **Repair & replay** in the dead-letter detail panel.
6. Watch the audit stream and the pipeline state distribution. In API mode, restart the process and inspect the persisted events.

## Quick start

### Browser-only, no dependencies

From the repository root:

```sh
python -m http.server 8080 --directory docs
```

Open http://localhost:8080. The startup sample emits real state transitions in a deterministic in-memory simulation.

### Durable API + dashboard

Requires the .NET 10 SDK:

```sh
dotnet run --project src/RelayGrid.Api -- --urls http://localhost:8080
```

Open http://localhost:8080. The frontend detects the local API and switches to **Live API** automatically. Demo traffic is not generated automatically in live mode. Choose Generate 12 events to start. The database defaults to the build output's `data/relaygrid.db`; set `RELAYGRID_DB` to a stable path if you want the same database across build configurations.

Or use Docker:

```sh
docker compose up --build
```

The compose file binds only to localhost and persists the SQLite database on a named volume.

## Architecture

```mermaid
flowchart LR
  U[Operations dashboard] -->|POST event + key| A[ASP.NET Core API]
  A -->|validate + immediate transaction| DB[(SQLite WAL)]
  DB -->|202 accepted or 200 repeat / 409 conflict| A
  W[Background worker] -->|atomic claim + lease token| DB
  W --> S[Synthetic downstream]
  S -->|result| W
  W -->|leased completion + audit + receipt| DB
  DB --> Q[Retry-ready jobs]
  Q --> W
  DB --> D[Dead-letter]
  D -->|operator replay| A
  U -->|poll snapshot| A
```

### Engineering decisions

| Concern | Implementation | Why |
|---|---|---|
| Duplicate requests | UNIQUE(tenant, idem_key), SHA-256 envelope hash and transaction | Repeat returns original job ID; changed content receives 409. |
| Competing workers | Immediate SQLite write transaction, lease token, expiration | One worker claims a job; an expired worker cannot finalize it. |
| Retry | Four attempts, exponential backoff (0.5s, 1s, 2s before final attempt) | Avoid tight retry loops. Permanent 422 failures skip retries. |
| Crash recovery | Durable state, worker lease expiry, read-after-restart | Incomplete processing can be reclaimed without losing the persisted envelope. |
| Delivery receipt | Unique job ID receipt and status/audit in the same database transaction | Atomic local outcome; prevents duplicate local records. |
| Replay | Restricted to dead-letter state and tenant, preserves original fingerprint | Operator can simulate repairing the downstream dependency and requeue the original job. |
| Diagnostics | Transition audit records, stable IDs, aggregate counters | Decisions can be traced; no guessed success. |
| Limits | 16 KB JSON payload, tenant/key validation, per-IP ingress rate limit, bounded snapshot | Guardrails for the lab; not a complete production security model. |

The system intentionally avoids distributed-infrastructure theatre. SQLite makes the project reproducible on one machine and allows real transactional behavior. A production multi-host version would use PostgreSQL/SQL Server row-level claiming, authentication/authorization, a durable external broker or transactional outbox, alerting, and retention policies.

**Delivery semantics:** The job processing model is at-least-once. A unique receipt protects the local simulated side effect, not an arbitrary external API. A real external recipient must implement an idempotency key or transactional inbox. A worker crashing after a real external call but before local acknowledgement can cause redelivery. The project makes no claim of universal exactly-once delivery.

## API examples

```sh
curl -X POST http://localhost:8080/api/events \
  -H "Content-Type: application/json" -H "X-Tenant: demo" \
  -d '{"key":"order-1042","topic":"order.created","payload":"{\"orderId\":1042}","fault":"transient"}'
curl http://localhost:8080/api/snapshot -H "X-Tenant: demo"
# Replace <job-id> with a dead-lettered event ID:
curl -X POST http://localhost:8080/api/jobs/<job-id>/replay \
  -H 'Content-Type: application/json' -H 'X-Tenant: demo' \
  -d '{"repair":true}'
```

Status codes: 202 = accepted, 200 = identical duplicate receipt, 409 = idempotency conflict / invalid replay, 400 = invalid input, 429 = ingress rate limit. The payload fingerprint is intentionally byte-sensitive, including JSON whitespace.

## Verification

```sh
node --test tests/js/engine.test.mjs
dotnet build src/RelayGrid.Api/RelayGrid.Api.csproj -c Release
dotnet run --project tests/RelayGrid.Checks -c Release
```

The browser engine suite covers duplicate and conflicting envelopes, transient recovery, poison recovery, stale lease fencing, bounded attempts, validation, and preserving fingerprint identity on replay. The backend verification harness adds parallel idempotent ingress, competing worker claims, tenant scoping and persistence across repository recreation; CI is configured to compile and execute both suites.

The dashboard uses dependency-free ES modules for the browser lab and the same controls for the ASP.NET Core API, so a recruiter can explore immediately without installing anything. The JavaScript simulation is independent and explicitly marked; it does not prove the .NET backend test results.

## Boundaries and trade-offs

- Demonstration only: synthetic payloads, no authentication, no internet-accessible production deployment. The `X-Tenant` header scopes records, but is **not authentication**.
- Browser simulation loses its data on refresh and is not designed for high volume. Live mode retains data in SQLite until intentionally deleted. Snapshots expose the most recent 200 jobs and audit records; counters are cumulative.
- SQLite WAL with a single host is a suitable lab baseline, not a horizontally scalable cluster; SQLite lock contention at high throughput is expected. No unmeasured throughput or uptime claims.
- Leases use wall-clock time and fixed 15-second duration; the synthetic handler is bounded below that interval. Real long tasks need heartbeat/renewal, storage clock coordination, cancellation handling, and recipient idempotency.
- No retry jitter is needed for the deterministic learning scenario; production use should add jitter, circuit breakers, per-destination quotas and alerting.
- GitHub Actions and Docker integration are scaffolded as reproducible configuration; the .NET tests must be run in an SDK-enabled environment before treating this as verified on a given machine.

Built as an AI-assisted portfolio engineering project. Read and run the source before discussing it in an interview. No commercial production experience or performance metrics are implied.
