"""Warehouse aggregate, durable outbox, and idempotent projection."""
from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4


class InventoryError(ValueError):
    pass


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


@contextmanager
def transaction(path: str | Path):
    conn = sqlite3.connect(path, timeout=10, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    try:
        conn.execute("BEGIN IMMEDIATE")
        yield conn
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()


def initialize(path: str | Path, schema: str) -> None:
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.executescript(schema)


INVENTORY_SCHEMA = """
CREATE TABLE IF NOT EXISTS stock (
    warehouse TEXT NOT NULL, sku TEXT NOT NULL, on_hand INTEGER NOT NULL CHECK(on_hand >= 0),
    reserved INTEGER NOT NULL CHECK(reserved >= 0 AND reserved <= on_hand),
    version INTEGER NOT NULL CHECK(version >= 0),
    PRIMARY KEY (warehouse, sku)
);
CREATE TABLE IF NOT EXISTS reservations (
    reservation_id TEXT PRIMARY KEY, warehouse TEXT NOT NULL, sku TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK(quantity > 0),
    status TEXT NOT NULL CHECK(status IN ('ACTIVE','RELEASED','SHIPPED')),
    FOREIGN KEY (warehouse,sku) REFERENCES stock(warehouse,sku)
);
CREATE TABLE IF NOT EXISTS commands (
    command_id TEXT PRIMARY KEY, request TEXT NOT NULL, result TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE,
    aggregate_id TEXT NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL,
    published INTEGER NOT NULL DEFAULT 0,
    UNIQUE(aggregate_id, version)
);
"""

BROKER_SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE,
    aggregate_id TEXT NOT NULL, body TEXT NOT NULL
);
"""

PROJECTION_SCHEMA = """
CREATE TABLE IF NOT EXISTS inventory_view (
    aggregate_id TEXT PRIMARY KEY, warehouse TEXT NOT NULL, sku TEXT NOT NULL,
    on_hand INTEGER NOT NULL, reserved INTEGER NOT NULL, version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS inbox (event_id TEXT PRIMARY KEY, body TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS checkpoints (
    consumer TEXT PRIMARY KEY, sequence INTEGER NOT NULL
);
"""


def _json(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


class InventoryStore:
    def __init__(self, path: str | Path):
        self.path = path
        initialize(path, INVENTORY_SCHEMA)

    def execute(self, command_id: str, kind: str, warehouse: str, sku: str,
                quantity: int, reservation_id: str | None = None) -> dict:
        if not all(isinstance(x, str) and x.strip() for x in (command_id, warehouse, sku)):
            raise InventoryError("command_id, warehouse and sku must be nonempty")
        if type(quantity) is not int or quantity <= 0:
            raise InventoryError("quantity must be a positive integer")
        if kind not in {"receive", "reserve", "release", "ship"}:
            raise InventoryError("Unknown command type")
        if kind != "receive" and (not isinstance(reservation_id, str) or not reservation_id.strip()):
            raise InventoryError("Reservation identifier required")
        if kind == "receive" and reservation_id is not None:
            raise InventoryError("Receive does not accept reservation identifier")
        request = _json([kind, warehouse, sku, quantity, reservation_id])
        aggregate_id = _json([warehouse, sku])
        with transaction(self.path) as db:
            prior = db.execute("SELECT request,result FROM commands WHERE command_id=?", (command_id,)).fetchone()
            if prior:
                if prior["request"] != request:
                    raise InventoryError("Command identifier reused with different parameters")
                return json.loads(prior["result"])
            db.execute("INSERT OR IGNORE INTO stock VALUES (?,?,0,0,0)", (warehouse, sku))
            stock = db.execute("SELECT * FROM stock WHERE warehouse=? AND sku=?", (warehouse, sku)).fetchone()
            on_hand, reserved, version = stock["on_hand"], stock["reserved"], stock["version"] + 1
            if kind == "receive":
                on_hand += quantity
                event_type = "StockReceived"
            elif kind == "reserve":
                if on_hand - reserved < quantity:
                    raise InventoryError("Insufficient available inventory")
                if db.execute("SELECT 1 FROM reservations WHERE reservation_id=?", (reservation_id,)).fetchone():
                    raise InventoryError("Reservation identifier already exists")
                db.execute("INSERT INTO reservations VALUES (?,?,?,?,'ACTIVE')",
                           (reservation_id, warehouse, sku, quantity))
                reserved += quantity
                event_type = "InventoryReserved"
            else:
                res = db.execute("SELECT * FROM reservations WHERE reservation_id=?", (reservation_id,)).fetchone()
                if not res or (res["warehouse"], res["sku"], res["quantity"], res["status"]) != (warehouse, sku, quantity, "ACTIVE"):
                    raise InventoryError("No matching active reservation")
                reserved -= quantity
                if kind == "ship":
                    on_hand -= quantity
                    event_type, status = "InventoryShipped", "SHIPPED"
                else:
                    event_type, status = "InventoryReleased", "RELEASED"
                db.execute("UPDATE reservations SET status=? WHERE reservation_id=?", (status, reservation_id))
            db.execute("UPDATE stock SET on_hand=?,reserved=?,version=? WHERE warehouse=? AND sku=?",
                       (on_hand, reserved, version, warehouse, sku))
            event = {
                "event_id": str(uuid4()), "event_type": event_type, "schema_version": 1,
                "aggregate_id": aggregate_id, "aggregate_version": version,
                "occurred_at": utc_now(), "causation_id": command_id,
                "payload": {"warehouse": warehouse, "sku": sku, "quantity": quantity,
                            "reservation_id": reservation_id, "on_hand": on_hand, "reserved": reserved},
            }
            body = _json(event)
            db.execute("INSERT INTO outbox(event_id,aggregate_id,version,body) VALUES (?,?,?,?)",
                       (event["event_id"], aggregate_id, version, body))
            db.execute("INSERT INTO commands VALUES (?,?,?)", (command_id, request, body))
            return event

    def stock(self) -> list[dict]:
        with transaction(self.path) as db:
            return [dict(r) | {"available": r["on_hand"] - r["reserved"]}
                    for r in db.execute("SELECT * FROM stock ORDER BY warehouse,sku")]


class DurableBroker:
    """Local append-only transport with event ID uniqueness and sequence cursors."""
    def __init__(self, path: str | Path):
        self.path = path
        initialize(path, BROKER_SCHEMA)

    def publish(self, event: dict) -> None:
        body = _json(event)
        with transaction(self.path) as db:
            prior = db.execute("SELECT body FROM messages WHERE event_id=?", (event["event_id"],)).fetchone()
            if prior and prior["body"] != body:
                raise InventoryError("Event identity collision")
            if not prior:
                db.execute("INSERT INTO messages(event_id,aggregate_id,body) VALUES (?,?,?)",
                           (event["event_id"], event["aggregate_id"], body))

    def read_after(self, offset: int, limit: int = 100) -> list[tuple[int, dict]]:
        with transaction(self.path) as db:
            return [(r["sequence"], json.loads(r["body"]))
                    for r in db.execute("SELECT * FROM messages WHERE sequence>? ORDER BY sequence LIMIT ?",
                                        (offset, limit))]


class OutboxRelay:
    def __init__(self, store: InventoryStore, broker: DurableBroker):
        self.store, self.broker = store, broker

    def flush(self, limit: int = 100, after_publish=None) -> int:
        # Keep the source write lock until delivery is acknowledged to serialize relays.
        # Separate database transactions deliberately leave a crash window.
        if type(limit) is not int or limit <= 0:
            raise InventoryError("limit must be positive")
        with transaction(self.store.path) as db:
            rows = db.execute("SELECT event_id,body FROM outbox WHERE published=0 ORDER BY sequence LIMIT ?",
                              (limit,)).fetchall()
            for row in rows:
                event = json.loads(row["body"])
                self.broker.publish(event)
                if after_publish is not None:
                    after_publish(event)
                db.execute("UPDATE outbox SET published=1 WHERE event_id=?", (row["event_id"],))
            return len(rows)


class AvailabilityProjection:
    """Transactional inbox and availability view; sequence gaps are not acknowledged."""
    def __init__(self, path: str | Path):
        self.path = path
        initialize(path, PROJECTION_SCHEMA)

    def apply(self, event: dict, offset: int | None = None) -> bool:
        p = event["payload"]
        if event["schema_version"] != 1 or event["event_type"] not in {
            "StockReceived", "InventoryReserved", "InventoryReleased", "InventoryShipped"
        }:
            raise InventoryError("Unsupported event contract")
        if event["aggregate_id"] != _json([p["warehouse"], p["sku"]]):
            raise InventoryError("Aggregate identity mismatch")
        if (type(p["on_hand"]) is not int or type(p["reserved"]) is not int or
                not 0 <= p["reserved"] <= p["on_hand"] or
                type(event["aggregate_version"]) is not int or event["aggregate_version"] <= 0):
            raise InventoryError("Invalid event state")
        body = _json(event)
        with transaction(self.path) as db:
            prior = db.execute("SELECT body FROM inbox WHERE event_id=?", (event["event_id"],)).fetchone()
            if prior:
                if prior["body"] != body:
                    raise InventoryError("Event identity collision")
            else:
                current = db.execute("SELECT version FROM inventory_view WHERE aggregate_id=?",
                                     (event["aggregate_id"],)).fetchone()
                expected = (current["version"] if current else 0) + 1
                if event["aggregate_version"] != expected:
                    raise InventoryError(f"Aggregate version gap: expected {expected}")
                db.execute("""
                    INSERT INTO inventory_view VALUES (?,?,?,?,?,?)
                    ON CONFLICT(aggregate_id) DO UPDATE SET
                    on_hand=excluded.on_hand,reserved=excluded.reserved,version=excluded.version
                """, (event["aggregate_id"], p["warehouse"], p["sku"], p["on_hand"],
                      p["reserved"], event["aggregate_version"]))
                db.execute("INSERT INTO inbox VALUES (?,?)", (event["event_id"], body))
            if offset is not None:
                db.execute("""INSERT INTO checkpoints VALUES ('availability',?)
                    ON CONFLICT(consumer) DO UPDATE SET sequence=max(sequence,excluded.sequence)""", (offset,))
            return prior is None

    def checkpoint(self) -> int:
        with transaction(self.path) as db:
            r = db.execute("SELECT sequence FROM checkpoints WHERE consumer='availability'").fetchone()
            return r["sequence"] if r else 0

    def consume(self, broker: DurableBroker, limit: int = 100) -> int:
        rows = broker.read_after(self.checkpoint(), limit)
        for offset, event in rows:
            self.apply(event, offset)
        return len(rows)

    def rows(self) -> list[dict]:
        with transaction(self.path) as db:
            return [dict(r) | {"available": r["on_hand"] - r["reserved"]}
                    for r in db.execute("SELECT * FROM inventory_view ORDER BY warehouse,sku")]
