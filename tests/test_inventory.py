import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from inventory.store import AvailabilityProjection, DurableBroker, InventoryError, InventoryStore, OutboxRelay


class InventoryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.store = InventoryStore(root / "inventory.db")
        self.broker = DurableBroker(root / "broker.db")
        self.projection = AvailabilityProjection(root / "projection.db")
        self.relay = OutboxRelay(self.store, self.broker)
        self.received = self.store.execute("c1", "receive", "RDU", "P-1", 10)

    def reserve(self, command="c2", identifier="r1", qty=6):
        return self.store.execute(command, "reserve", "RDU", "P-1", qty, identifier)

    def test_reservation_and_shipping(self):
        self.reserve()
        self.store.execute("c3", "ship", "RDU", "P-1", 6, "r1")
        row = self.store.stock()[0]
        self.assertEqual((row["on_hand"], row["reserved"], row["available"]), (4, 0, 4))

    def test_release(self):
        self.reserve()
        self.store.execute("c3", "release", "RDU", "P-1", 6, "r1")
        self.assertEqual(self.store.stock()[0]["available"], 10)

    def test_oversell_rejected_and_rolled_back(self):
        self.reserve()
        with self.assertRaises(InventoryError):
            self.reserve("c3", "r2", 5)
        self.assertEqual(self.store.stock()[0]["reserved"], 6)
        self.assertEqual(self.relay.flush(), 2)

    def test_duplicate_command_replayed(self):
        first = self.reserve()
        self.assertEqual(first, self.reserve())
        self.assertEqual(self.store.stock()[0]["version"], 2)

    def test_command_id_collision(self):
        self.reserve()
        with self.assertRaises(InventoryError):
            self.reserve(qty=3)

    def test_duplicate_reservation_rejected(self):
        self.reserve(qty=2)
        with self.assertRaises(InventoryError):
            self.reserve("c3", "r1", 2)

    def test_invalid_reservation_transition(self):
        self.reserve()
        self.store.execute("c3", "release", "RDU", "P-1", 6, "r1")
        with self.assertRaises(InventoryError):
            self.store.execute("c4", "ship", "RDU", "P-1", 6, "r1")

    def test_projection_is_eventually_consistent(self):
        self.reserve()
        self.assertEqual(self.projection.rows(), [])
        self.assertEqual(self.relay.flush(), 2)
        self.assertEqual(self.projection.consume(self.broker), 2)
        self.assertEqual(self.projection.rows()[0]["available"], 4)
        self.assertEqual(self.projection.consume(self.broker), 0)

    def test_redelivery_after_publish_crash(self):
        def crash(_):
            raise RuntimeError("simulated crash after broker acknowledgement")
        with self.assertRaises(RuntimeError):
            self.relay.flush(after_publish=crash)
        self.assertEqual(len(self.broker.read_after(0)), 1)
        self.assertEqual(self.relay.flush(), 1)
        self.assertEqual(len(self.broker.read_after(0)), 1)
        self.projection.consume(self.broker)
        self.assertFalse(self.projection.apply(self.received))
        self.assertEqual(self.projection.rows()[0]["on_hand"], 10)

    def test_out_of_order_event_not_acknowledged(self):
        later = self.reserve()
        with self.assertRaises(InventoryError):
            self.projection.apply(later, 2)
        self.assertEqual(self.projection.checkpoint(), 0)
        self.projection.apply(self.received, 1)
        self.projection.apply(later, 2)
        self.assertEqual(self.projection.rows()[0]["version"], 2)

    def test_concurrent_reservation_attempts(self):
        def attempt(i):
            try:
                self.reserve(f"c{i+2}", f"r{i+1}", 6)
                return True
            except InventoryError:
                return False
        with ThreadPoolExecutor(max_workers=2) as pool:
            accepted = list(pool.map(attempt, range(2)))
        self.assertEqual(sum(accepted), 1)
        self.assertEqual(self.store.stock()[0]["reserved"], 6)

    def test_projection_can_rebuild_from_retained_events(self):
        self.reserve()
        self.relay.flush()
        self.projection.consume(self.broker)
        replacement = AvailabilityProjection(Path(self.tmp.name) / "rebuild.db")
        replacement.consume(self.broker)
        self.assertEqual(replacement.rows(), self.projection.rows())

    def test_warehouse_isolation(self):
        self.store.execute("c2", "receive", "CLT", "P-1", 5)
        self.reserve("c3")
        self.assertEqual([r["available"] for r in self.store.stock()], [5, 4])


if __name__ == "__main__":
    unittest.main()
