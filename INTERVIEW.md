# RelayGrid — technical walkthrough

Use this as a study guide, not a claim that you have already built or deployed a commercial system. Run the lab, read the implementation, make changes yourself, and explain your own understanding.

## 30-second introduction

RelayGrid is an AI-assisted portfolio lab for reliable asynchronous delivery. A minimal ASP.NET Core API stores an event and its idempotency key in SQLite; a background worker claims it with an expiring lease. The dashboard lets me simulate duplicate requests, temporary and permanent downstream failures, and dead-letter recovery. I can trace each decision instead of relying on a success message.

## Questions to practice

**Why is this not just CRUD?**  
There are concurrent state transitions, retry scheduling, crash recovery and a correctness invariant: a stale worker must not be able to finalize a job claimed by another worker.

**How is a duplicated event handled?**  
A unique tenant-and-key index and an immediate write transaction decide which request creates a new job. The fingerprint compares the original envelope to the new request. Matching content returns the original receipt; different content returns a conflict.

**How does the worker recover after a crash?**  
A claim writes a lease token and expiry atomically. Another worker can reclaim a job after expiry. Completion checks the current token and validity of the lease. SQLite persists both work and audit evidence.

**Does this guarantee exactly-once delivery?**  
No. The local synthetic receipt is unique and transactional with job state. External calls, however, can succeed just before a worker crashes. An actual recipient needs its own stable idempotency key or inbox. The processing model is at-least-once.

**Why SQLite, not SQL Server?**  
It makes the demonstration reproducible without infrastructure. Write locking limits multi-worker throughput. For a larger system, I would evaluate SQL Server row-level claiming and a broker or transactional outbox, while keeping the delivery contract explicit.

**How do you decide what to retry?**  
Temporary failures receive bounded backoff. Permanent validation errors go straight to dead letter. In production I would add jitter, per-destination budgets, circuit breaking, alerting and operator authorization.

**What would you improve next?**  
Authenticated tenant identities, proper authorization, pagination and retention, real downstream contracts with idempotency, observability, worker heartbeat and cancellation, and tests for concurrency under real load.

## Practice exercise

1. Run the in-memory demo and make a duplicate conflict.
2. Run the .NET API with a fixed database path and repeat the exercise.
3. Stop the process during delivery; restart it and observe persisted state.
4. Read JobStore.cs and explain why a stale lease is rejected.
5. Add a new fault type or improve the dashboard; open a commit with the change.
