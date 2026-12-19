import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from .store import AvailabilityProjection, DurableBroker, InventoryError, InventoryStore, OutboxRelay


def demo(directory: Path) -> dict:
    directory.mkdir(parents=True, exist_ok=True)
    store = InventoryStore(directory / "inventory.db")
    broker = DurableBroker(directory / "broker.db")
    view = AvailabilityProjection(directory / "availability.db")
    relay = OutboxRelay(store, broker)
    commands = [
        ("c1", "receive", "RDU", "VALVE-34", 25, None),
        ("c2", "receive", "CLT", "VALVE-34", 10, None),
        ("c3", "reserve", "RDU", "VALVE-34", 8, "r1"),
        ("c4", "reserve", "RDU", "VALVE-34", 4, "r2"),
        ("c5", "ship", "RDU", "VALVE-34", 8, "r1"),
        ("c6", "release", "RDU", "VALVE-34", 4, "r2"),
    ]
    events = [store.execute(*c) for c in commands]
    duplicate_is_same = store.execute(*commands[-1]) == events[-1]
    try:
        store.execute("c7", "reserve", "CLT", "VALVE-34", 99, "r3")
    except InventoryError as exc:
        rejected = str(exc)
    else:
        rejected = None
    before = view.rows()
    published = relay.flush()
    processed = view.consume(broker)
    return {"events": [{"event_type": e["event_type"], "version": e["aggregate_version"],
                       "warehouse": e["payload"]["warehouse"]} for e in events],
            "repeated_command_same_event": duplicate_is_same, "rejected_command": rejected,
            "projection_before_delivery": before, "published": published, "processed": processed,
            "write_model": store.stock(), "availability_view": view.rows()}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the inventory reference scenario")
    parser.add_argument("--directory", type=Path, help="Persist the three local database files")
    args = parser.parse_args()
    if args.directory:
        print(json.dumps(demo(args.directory), indent=2))
    else:
        with TemporaryDirectory() as temp:
            print(json.dumps(demo(Path(temp)), indent=2))
