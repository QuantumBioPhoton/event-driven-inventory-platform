# Event-Driven Inventory Platform

A runnable reference architecture for preserving warehouse inventory invariants while publishing reliable domain events to independently maintained consumers.

## Business problem

Two customers can attempt to reserve the same SKU at the same time. A fast availability feed is useful, but it cannot be the authority for accepting a reservation. The inventory write model must protect quantities, and downstream views must recover from delayed, repeated or interrupted delivery without overstating availability.

This implementation uses a warehouse/SKU aggregate, command idempotency, a transactional outbox, a durable append-only message transport, and an idempotent availability projection.

```mermaid
flowchart LR
    O[Order or fulfillment context] --> C[Inventory commands]
    C -->|Atomic transaction| W[(Stock and reservations)]
    C -->|Same transaction| X[(Outbox)]
    X --> R[Outbox relay]
    R --> B[(Durable event transport)]
    B --> P[Availability consumer]
    P -->|Atomic transaction| I[(Inbox and read model)]
    I --> S[Availability query]
```

Three separate SQLite databases model the inventory store, transport, and projection. This makes the example reproducible without infrastructure provisioning and preserves a genuine cross-database delivery boundary.

## Run it

Python 3.11+ with the standard library; no credentials or external services.

```bash
python -m unittest discover -s tests -v
python -m inventory
python -m inventory --directory demo-data
```

The default demo uses temporary databases. Use a new directory for each fresh persistent scenario. The second run against the same directory replays the same command identifiers rather than incrementing inventory again.

The scenario receives stock in two warehouses, reserves two orders, ships one and releases the other. An oversized reservation is rejected. The read model is empty before delivery and converges on the write model after delivery.

| Warehouse | SKU | Starting on hand | Final on hand | Final reserved | Final available |
|---|---|---:|---:|---:|---:|
| RDU | VALVE-34 | 25 | 17 | 0 | 17 |
| CLT | VALVE-34 | 10 | 10 | 0 | 10 |

See the captured [demo result](examples/demo-output.json).

## Domain model

| Command | Stock effect | Domain event |
|---|---|---|
| Receive | Increase on hand | StockReceived |
| Reserve | Increase reserved if available is sufficient | InventoryReserved |
| Release | Decrease reserved for an active reservation | InventoryReleased |
| Ship | Decrease on hand and reserved for an active reservation | InventoryShipped |

Available = on hand − reserved. The database enforces `0 <= reserved <= on_hand` and positive reservation quantities. Reserve and fulfillment operations use the command-side data, never the eventually consistent read model.

### Delivery guarantees

- A command and its corresponding event commit in one transaction.
- Repeating the same command ID and request returns the original result. Reusing it with different parameters fails.
- A relay may crash after the transport commits but before the outbox is acknowledged. Retrying the event ID is safe.
- The projection commits its inbox receipt, state and transport checkpoint together.
- Each warehouse/SKU aggregate has a contiguous event version; gaps halt consumption rather than silently advancing the checkpoint.
- Concurrent stock mutations serialize through the database write transaction.

The transport implementation deduplicates event IDs at publish time. The projection remains independently idempotent if an event is delivered more than once.

## Code map

- `inventory/store.py` — aggregate, reservations, command ledger, outbox, local transport and projection
- `inventory/__main__.py` — executable end-to-end scenario
- `tests/test_inventory.py` — concurrency, invariants, idempotency and recovery tests
- `examples/` — sample read model and event envelope
- `docs/architecture.md` — consistency and deployment decisions

## Scope

This is a single-node reference for distributed-system patterns, not a production warehouse management system. It models complete reservation shipment/release, not partial shipments, stock transfers, expiration, demand backorders, multi-region failover or external order orchestration. The local broker is not Kafka or another external messaging service. The architecture notes describe a migration path without claiming to implement those production integrations.
