import unittest

from segment_delivery.ledger import ConflictError, Ledger
from segment_delivery.operators import execute_stage


class LedgerRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.ledger = Ledger(":memory:")
        self.req = self.ledger.create_request("ledger test", stage_timeout_ms=100)
        self.rid = self.req["request_id"]

    def tearDown(self):
        self.ledger.close()

    def _deliver_stage(self, idx=0, worker="worker-1", epoch=1, attempt=1):
        upstream = {"prompt": "ledger test"} if idx == 0 else self.envelopes[idx - 1]
        envelope = execute_stage(idx, upstream, work_units=0)
        result = self.ledger.deliver(self.rid, idx, attempt, epoch, worker, envelope)
        return envelope, result

    def test_once_only_output_sequence_and_ordered_ack(self):
        attempt = self.ledger.begin_attempt(self.rid, 0, "worker-1")
        envelope, delivered = self._deliver_stage(epoch=attempt["epoch"], attempt=attempt["attempt_no"])
        self.assertFalse(delivered["duplicate"])
        self.assertEqual(delivered["seq"], 1)

        duplicate = self.ledger.deliver(
            self.rid, 0, attempt["attempt_no"], attempt["epoch"], "worker-1", envelope
        )
        self.assertTrue(duplicate["duplicate"])

        with self.assertRaises(ConflictError):
            self.ledger.consumer_ack(self.rid, 1)  # not returned yet

        messages = self.ledger.consumer_poll(self.rid, max_messages=10)
        self.assertEqual([m["seq"] for m in messages], [1])
        self.assertEqual(messages[0]["return_count"], 1)
        self.assertEqual(self.ledger.consumer_poll(self.rid), [])

        with self.assertRaises(ConflictError):
            self.ledger.consumer_ack(self.rid, 2)

        ack = self.ledger.consumer_ack(self.rid, 1)
        self.assertFalse(ack["idempotent"])
        again = self.ledger.consumer_ack(self.rid, 1)
        self.assertTrue(again["idempotent"])

        audit = self.ledger.audit_request(self.rid)
        self.assertTrue(audit["ok"], audit["violations"])

    def test_fenced_old_epoch_cannot_create_second_output(self):
        attempt = self.ledger.begin_attempt(self.rid, 0, "worker-old")
        envelope, delivered = self._deliver_stage(epoch=attempt["epoch"], attempt=attempt["attempt_no"])
        self.assertEqual(delivered["seq"], 1)

        fenced = self.ledger.fence_after_timeout(
            self.rid, 0, attempt["attempt_no"], attempt["epoch"]
        )
        self.assertTrue(fenced["has_delivered_intermediate"])
        self.assertEqual(fenced["new_epoch"], 2)

        stale = self.ledger.deliver(
            self.rid, 0, attempt["attempt_no"], attempt["epoch"], "worker-old", envelope
        )
        self.assertFalse(stale["accepted"])
        self.assertTrue(stale["stale"])

        req = self.ledger.get_request(self.rid)
        self.assertEqual([o["seq"] for o in req["outputs"]], [1])

        adoption = self.ledger.begin_attempt(self.rid, 0, "worker-new", mode="adopt")
        self.assertEqual(adoption["epoch"], 2)
        self.ledger.record_adoption(
            self.rid,
            0,
            adoption["attempt_no"],
            adoption["epoch"],
            "worker-new",
            envelope["output_checksum"],
        )
        audit = self.ledger.audit_request(self.rid)
        self.assertTrue(audit["ok"], audit["violations"])

    def test_timeout_without_intermediate_reports_reexecute(self):
        attempt = self.ledger.begin_attempt(self.rid, 1, "worker-old")
        fenced = self.ledger.fence_after_timeout(
            self.rid, 1, attempt["attempt_no"], attempt["epoch"]
        )
        self.assertFalse(fenced["has_delivered_intermediate"])
        replacement = self.ledger.begin_attempt(self.rid, 1, "worker-new")
        self.assertEqual(replacement["epoch"], 2)
        self.ledger.record_reexecute_choice(self.rid, 1, "worker-new", replacement["attempt_no"])
        req = self.ledger.get_request(self.rid)
        self.assertEqual(req["stages"][1]["recovery_choice"], "reexecute_slow_stage")


if __name__ == "__main__":
    unittest.main()
