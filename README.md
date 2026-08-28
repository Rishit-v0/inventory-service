# Distributed Inventory Service

Event-driven inventory reservation on Kafka and PostgreSQL, built to hold two
guarantees at once under concurrent load: **never oversell**, and **never
double-reserve** when the same order arrives twice.

Sustained throughput went from **390 to ~23,700 orders/sec** on a single
instance. This document explains how, and — just as importantly — how it was
measured, because the first three attempts at measuring it were wrong.

---

## Contents

- [The problem](#the-problem)
- [Architecture](#architecture)
- [How a reservation works](#how-a-reservation-works)
- [Correctness](#correctness)
- [Performance](#performance)
- [Benchmark methodology](#benchmark-methodology)
- [What didn't work](#what-didnt-work)
- [Running it](#running-it)

---

## The problem

An order arrives. Stock must be decremented atomically, a reservation recorded,
and an outcome published — with two hard constraints:

1. **Kafka delivers at least once.** The same `order.created` can arrive twice.
   Reserving twice for one order silently loses inventory.
2. **Many consumers hit the same SKU.** Twenty-four threads racing for the last
   unit of a hot product must not drive stock negative.

The naive implementation satisfies both and runs at 390 orders/sec. Everything
below is about keeping the guarantees while going ~60x faster.

---

## Architecture

```mermaid
flowchart TB
   subgraph UP[" Upstream topics "]
      direction LR
      OE["order.events<br/><small>24 partitions</small>"]
      PE["payment.events<br/><small>24 partitions</small>"]
   end

   subgraph SVC[" Inventory Service "]
      direction TB
      L["InventoryEventListener<br/><small>batch listener · 24 threads<br/>parse · affinity · replan retries</small>"]
      RS["ReservationService<br/><small>ONE transaction per batch</small>"]
      SP["StockPlanner<br/><small>pure in-memory allocation<br/>no DB · no locks</small>"]
      OD["OutboxDrainer<br/><small>6 threads · SKIP LOCKED</small>"]
   end

   subgraph PG[" PostgreSQL "]
      direction LR
      CO["consumer_offsets<br/><small>1 row per partition</small>"]
      SR["stock_reservations<br/><small>UNIQUE (order_id, sku)</small>"]
      IS["inventory_stock<br/><small>guarded UPDATE</small>"]
      OB["outbox_events"]
   end

   IE["inventory.events"]

   OE --> L
   PE --> L
   L --> RS
   RS -. "calls" .-> SP

   RS -- "1 · read watermark" --> CO
   RS -- "2 · snapshot (no lock)" --> IS
   RS -- "4 · INSERT ON CONFLICT" --> SR
   RS -- "5 · INSERT outcomes" --> OB
   RS -- "6 · guarded UPDATE" --> IS
   RS -- "7 · advance watermark" --> CO

   OB --> OD --> IE

   classDef svc fill:#1f6feb22,stroke:#1f6feb,color:inherit
   classDef db  fill:#2da44e22,stroke:#2da44e,color:inherit
   classDef up  fill:#8250df22,stroke:#8250df,color:inherit

   class SVC svc
   class PG db
   class UP up
```

The transactional outbox keeps the database write and the Kafka publish
consistent: outcomes are committed as rows in the same transaction as the stock
change, then drained to Kafka separately. A crash between the two loses nothing —
the rows are still there on restart.

---

## How a reservation works

Everything below happens in **one transaction**, and the order is the design.

```mermaid
sequenceDiagram
    participant K as Kafka
    participant L as Listener
    participant P as StockPlanner
    participant DB as PostgreSQL

    K->>L: batch of up to 2000 records
    L->>DB: 1. read watermarks (1 row/partition)
    Note over L: drop anything at or below watermark
    L->>DB: 2. read stock snapshot (NO LOCK)
    L->>P: 3. plan allocation (pure CPU)
    P-->>L: planned lines + failures
    L->>DB: 4. INSERT reservations ON CONFLICT DO NOTHING RETURNING
    Note over DB: rejected rows = replays.<br/>Deltas built ONLY from accepted rows.
    L->>DB: 5. INSERT outbox rows
    L->>DB: 6. guarded stock UPDATE ← only hot lock
    L->>DB: 7. advance watermarks
    Note over DB: COMMIT
```

**Six statements per batch, regardless of batch size.** At 2000 records that is
one round trip per ~333 orders. The previous implementation made round trips
proportional to the number of *orders* — and once stock ran low it made four per
failed order.

### Why the stock UPDATE is last

PostgreSQL holds a row lock until COMMIT. Putting the stock write at the end
means the window in which this transaction blocks another is the gap between
step 6 and COMMIT — microseconds — instead of spanning the reservation and
outbox inserts.

This only became possible because the bucket is chosen in application code
(step 3) rather than by the database. Reordering alone would have done nothing.

### Why the snapshot read takes no lock

Step 2 can return stale data. That is intentional and safe, because the
authoritative check lives in step 6:

```sql
UPDATE inventory_stock s
SET available_quantity = s.available_quantity - d.q,
    reserved_quantity  = s.reserved_quantity  + d.q
FROM unnest(?, ?, ?) AS d(sku, bucket, q)
WHERE s.sku = d.sku
  AND s.bucket_id = d.bucket
  AND s.available_quantity >= d.q   -- the overselling guard
```

If the plan was stale, fewer rows match, the count comes back short, and the
whole transaction rolls back for a replan against fresh data. **Overselling is
not prevented by application logic — it is prevented by a predicate PostgreSQL
evaluates while holding the row lock.**

---

## Correctness

### Deduplication: two layers

**Offset watermarks** are the cheap filter. Kafka gives per-partition ordering
and monotonic offsets, with one consumer per partition — so "have I seen this?"
collapses to "is its offset ≤ my durable watermark for this partition." That is
**one row per partition** instead of one row per message. The upsert uses
`GREATEST`, so a watermark can only move forward and a delayed retry can't
rewind it.

**The `(order_id, sku)` unique constraint** is the actual guarantee.
Reservations insert with `ON CONFLICT DO NOTHING ... RETURNING`, and stock
deltas are computed only from rows the database confirmed as new. Because the
insert precedes the decrement, a replay can never decrement twice.

Keying on the *business* identity is strictly stronger than keying on a message
id: a producer republishing the same order under a fresh `event_id` would defeat
message-id dedup, but not this.

> **Caveat worth stating plainly.** Watermarks alone are *weaker* than
> per-message dedup — they assume one consumer per partition and are defeated by
> cross-partition duplicates. They are safe here only because the uniqueness
> constraint does the real work. Don't lift the watermark trick into a service
> without a natural business key.

### The release path

`payment.failed` claims and reads in a single statement:

```sql
UPDATE stock_reservations
SET status = 'RELEASED', released_at = now()
WHERE order_id = ANY(?) AND status = 'RESERVED'
RETURNING order_id, sku, bucket_id, quantity
```

The earlier version did a `SELECT` and then released each row in a loop — a
read-then-write race where two concurrent `payment.failed` events for the same
order could both observe `RESERVED` and both release, returning stock twice.
Folding claim and read into one `UPDATE ... RETURNING` makes double-release
structurally impossible: the second caller matches zero rows.

### Verified

Across 1,000,000 orders, every run:

- exactly 1,000,000 reservations created
- `SUM(available) + SUM(reserved)` equal to seeded stock, to the unit
- zero oversell
- zero allocation replans

---

## Performance

**390 → ~23,700 orders/sec sustained**, single instance, steady state.

| Configuration | Runs | Range | Replans |
|---|---|---|---|
| 1 bucket   | 2 | 14,990 – 23,700 /s | 0 |
| 16 buckets | 4 | 8,000 – 22,490 /s  | 0 |

### Read the variance honestly

Run-to-run spread is up to **2.8x within a single configuration**. All infra —
Kafka, PostgreSQL, Redis, Jaeger, Prometheus, Grafana — plus the JVM and the load
generator share one laptop. In the slowest run, the sampling loop itself drifted
from 5s to 7s intervals, which is direct evidence the machine, not the service,
was the constraint.

**The variance exceeds any difference between the two configurations.** Quote
the range, not the peak.

### Where the gain came from

| Change | Effect |
|---|---|
| Bulk array writes (`unnest`) | round trips per batch: O(orders) → 6 |
| Offset watermarks | durable writes per order: 3 → 2 |
| Guarded UPDATE last in transaction | lock hold: whole batch → microseconds |
| Removed per-order stock-out fallback | eliminated 4 round trips per failed order |
| `= ANY(?)` in outbox delete | one cached query plan instead of one per batch size |
| Bounded backlog probe | replaced `count(*)` on the highest-churn table |
| `max-poll-records` 500 → 2000 | per-batch overhead 1.2% → 0.3% |

---

## Benchmark methodology

The first three attempts at measuring this produced numbers that looked fine and
meant nothing.

**Attempt 1 — producer-bound.** The load test produced and consumed
concurrently. Production took 3,955ms; total wall time was 3,973ms. The service
finished 18ms after the producer stopped, so the figure measured the test
harness, not the service.

**Attempt 2 — stale state.** A conservation check failed by 107 units. Not a
bug: a prior run had left `reserved_quantity` non-zero while
`available_quantity` was reset. The benchmark was measuring dirty state.

**Attempt 3 — wrong code path.** 20,000 units seeded against 25,000 orders meant
20% of the run exercised the stock-out branch. That is a legitimate thing to
measure, but it is not throughput.

### What the numbers here actually measure

1. Service **stopped**; topic and consumer group purged; tables truncated
2. Stock seeded well above order count, so the run stays on the success path
3. 1,000,000 events preloaded into Kafka with nothing consuming
4. Service started; first ~25s discarded (JIT, pool fill, group join)
5. Consumed count sampled every 5s from `consumer_offsets`
6. Throughput = delta between two mid-run samples ÷ elapsed seconds

No producer in the window. No cold start. No stock-out. Verified against
`inventory.reserve.ok` and a stock conservation check after every run.

---

## What didn't work

**Sharding stock across 16 buckets did not improve throughput.**

The idea was sound: spread a hot SKU across 16 rows so 16 writers proceed in
parallel. It was implemented with partition-derived bucket affinity, so each
consumer thread aims at a different row.

Six runs across both configurations recorded **zero replans** — the guarded
UPDATE never once came back short. There was no contention to remove. Batch
aggregation already collapses ~2000 orders into one row write per SKU, and the
lock is held for microseconds, so 24 threads serialising on a single row costs
nothing measurable at this scale.

The sharding code path remains, and `bucket_count` is configurable per SKU. It
is insurance against a regime this workload does not reach: longer transactions,
much higher concurrency, or far more writers per row. Where that crossover sits
has not been measured.

### Known limitation

A reservation row carries one `bucket_id`, so a single order line must be
satisfied from a single bucket. With 16 buckets of 100 units, an order for 150
fails even though 1,600 units exist. Fine for retail order sizes (1–5); wrong for
wholesale, which would need a reservation-to-bucket join table.

---

## Running it

```bash
docker compose up -d          # Kafka, PostgreSQL, Redis, Jaeger, Prometheus, Grafana
mvn spring-boot:run           # Flyway migrates; TopicConfig creates topics
```

### Load test

```bash
mvn test -Dtest=LoadTest -DfailIfNoTests=false -Dsku=LOAD-B16
```

### Steady-state throughput benchmark

```bash
# 1. service stopped
docker exec -it inv-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --delete --topic order.events
docker exec -it inv-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --delete --group inventory-service
docker exec -it inv-postgres psql -U app -d inventory_db -c \
  "TRUNCATE stock_reservations, outbox_events, consumer_offsets;
   UPDATE inventory_stock SET available_quantity=100000, reserved_quantity=0
   WHERE sku LIKE 'LOAD-%';"

# 2. start service once to recreate topics, then stop it

# 3. preload with nothing consuming
mvn test -Dtest=PreloadTest -DfailIfNoTests=false -Dsku=LOAD-B16 -Dorders=1000000

# 4. start the service, then sample from a second shell
```

```powershell
1..40 | ForEach-Object {
    $r = docker exec inv-postgres psql -U app -d inventory_db -t -A -c `
      "SELECT COALESCE(SUM(last_offset + 1),0) FROM consumer_offsets WHERE topic='order.events';"
    "{0}`t{1}" -f (Get-Date -Format "HH:mm:ss"), $r.Trim()
    Start-Sleep -Seconds 5
}
```

### Verify correctness after a run

```sql
SELECT SUM(available_quantity) AS avail,
       SUM(reserved_quantity)  AS reserved,
       SUM(available_quantity + reserved_quantity) AS total
FROM inventory_stock WHERE sku = 'LOAD-B16';
```

`total` must equal seeded stock exactly.

### Observability

| | |
|---|---|
| Metrics | `localhost:8080/actuator/prometheus` |
| Grafana | `localhost:3000` |
| Traces | `localhost:16686` (Jaeger) |
| Kafka UI | `localhost:8081` |

Key metrics: `inventory.batch` (p50/p95/p99 batch latency),
`inventory.replan` (allocation races — should stay near zero),
`inventory.duplicates` (tagged `watermark` / `reservation`),
`outbox.publish.wait` (broker ack latency).

---

## Stack

Java 21 · Spring Boot 3 · Apache Kafka 4.0 · PostgreSQL 16 · Redis · Docker ·
Flyway · Micrometer / Prometheus / Grafana · OpenTelemetry / Jaeger