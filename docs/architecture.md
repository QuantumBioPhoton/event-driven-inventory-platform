# Architecture decisions

## ADR-001: Separate reservation authority from availability queries

**Context:** A cached or asynchronously replicated stock count cannot safely authorize concurrent reservations.

**Decision:** Use the warehouse/SKU aggregate as the invariant boundary. A reservation is accepted only inside a write transaction where available inventory is calculated from authoritative values. The read model is a downstream projection, not a reservation decision service.

**Trade-off:** Query latency and write consistency are independent, but a customer can see stale availability. The order flow must handle a rejected reservation.

## ADR-002: Transactional outbox and idempotent consumer

**Context:** Updating stock and independently publishing a message creates a dual-write failure window.

**Decision:** Persist stock, command identity and outbox event atomically. Relay events to a separate durable database and mark outbox delivery only after the transport acknowledges the event. Record the consumer's event ID and update its projection in a single transaction.

**Trade-off:** Delivery is at least once at the relay boundary; this requires stable identities and idempotency. No claim of end-to-end exactly-once delivery is made.

```mermaid
sequenceDiagram
    participant C as Command
    participant W as Inventory database
    participant R as Relay
    participant B as Transport
    participant P as Projection
    C->>W: Commit stock, command, outbox
    R->>B: Publish event ID
    B-->>R: Durable acknowledgment
    R->>W: Mark outbox delivered
    B->>P: Consume event
    P->>P: Commit inbox, projection, checkpoint
```

## Event identity and ordering

An envelope includes event ID, event type, schema version, aggregate ID and version, timestamp, causation ID and payload. Aggregate IDs serialize the warehouse/SKU composite key unambiguously. The payload includes a post-transition inventory snapshot, which keeps the projection calculation trivial; version checks ensure a missing transition is visible.

## Deployment evolution

Replace the local append-only transport with a production broker adapter that partitions by the aggregate ID. Preserve per-key ordering, publish with acknowledgements, and maintain idempotent consumption. Use database locking at the aggregate level instead of the prototype's SQLite-wide write serialization. Provide relay metrics (unpublished age/count), consumer lag, retry backoff, dead-letter handling and an operator process for version gaps. Add reconciliation jobs comparing projected availability to authoritative inventory.

The implementation holds a source write lock during the local relay. This serializes competing relays correctly but limits throughput; a production design would use leased outbox work or CDC and preserve ordered delivery across workers.

## Operational failure cases

| Failure | Behavior |
|---|---|
| Command response lost | Replay the same command ID |
| Source transaction fails | Neither stock nor outbox event commits |
| Relay crashes after publish | Resend identical event ID |
| Duplicate event | Inbox suppresses duplicate projection |
| Event gap | Consumer stops without acknowledging the gap |
| Projection lost | Rebuild from retained event history into an empty projection database |
