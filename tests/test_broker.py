import json
import os
import tempfile
import unittest

from memory_broker import Decision, GrantBroker


class BrokerTestBase(unittest.TestCase):
    def make_broker(self, total=100, aging_interval=5, log_path=None):
        broker = GrantBroker(total, aging_interval=aging_interval,
                             log_path=log_path)
        for worker in ("w1", "w2", "w3"):
            broker.register_worker(worker)
        return broker

    def assert_budget_safe(self, broker):
        # Never overcommit, and never account less than operators use.
        self.assertGreaterEqual(broker.free, 0)
        self.assertGreaterEqual(broker.held_total, broker.used_total)


class TestBasicAdmission(BrokerTestBase):
    def test_approve_when_memory_available(self):
        broker = self.make_broker()
        self.assertEqual(broker.request("q1", "w1", 40), Decision.APPROVE)
        self.assertEqual(broker.free, 60)
        self.assert_budget_safe(broker)

    def test_wait_when_memory_exhausted(self):
        broker = self.make_broker()
        self.assertEqual(broker.request("q1", "w1", 80), Decision.APPROVE)
        self.assertEqual(broker.request("q2", "w2", 50), Decision.WAIT)
        self.assertEqual([w.query_id for w in broker.wait_order()], ["q2"])

    def test_release_admits_waiter(self):
        broker = self.make_broker()
        broker.request("q1", "w1", 80)
        broker.request("q2", "w2", 50)
        self.assertTrue(broker.release("q1", "w1"))
        self.assertEqual(broker.wait_order(), [])
        self.assertEqual(broker.free, 50)
        self.assert_budget_safe(broker)

    def test_priority_orders_wait_queue(self):
        broker = self.make_broker()
        broker.request("q1", "w1", 90)
        broker.request("q2", "w2", 20, priority=1)
        broker.request("q3", "w3", 20, priority=9)
        self.assertEqual([w.query_id for w in broker.wait_order()],
                         ["q3", "q2"])
        broker.release("q1", "w1")  # frees 90; both fit now
        self.assertEqual(broker.wait_order(), [])

    def test_reject_invalid_requests(self):
        broker = self.make_broker()
        with self.assertRaises(ValueError):
            broker.request("q1", "w1", 0)
        with self.assertRaises(ValueError):
            broker.request("q1", "w1", 101)
        broker.request("q1", "w1", 10)
        with self.assertRaises(ValueError):
            broker.request("q1", "w1", 10)  # duplicate active grant


class TestWorkerCrash(BrokerTestBase):
    def test_partial_crash_reclaims_only_unused_headroom(self):
        broker = self.make_broker()
        broker.request("q1", "w1", 60)
        broker.record_usage("q1", "w1", 50)
        broker.request("q2", "w2", 40)
        broker.record_usage("q2", "w2", 40)
        # q3 waits: nothing free.
        self.assertEqual(broker.request("q3", "w3", 20), Decision.WAIT)

        actions = broker.worker_failed("w1")
        kinds = [a.kind for a in actions]
        self.assertIn("reclaim_unused", kinds)
        self.assertIn("retain_leaked", kinds)
        # Only the unused 10 of q1's grant came back; the 50 used by
        # (possibly still tearing-down) operators stays charged.
        self.assertEqual(broker.free, 10)
        # q3 (needs 20) must still wait: naive "release everything"
        # would have freed 60 and over-admitted here.
        self.assertEqual([w.query_id for w in broker.wait_order()], ["q3"])
        self.assert_budget_safe(broker)

        # Cancelling the crashed query releases the leaked remainder,
        # which finally admits q3.
        broker.cancel_query("q1")
        self.assertEqual(broker.wait_order(), [])
        self.assertEqual(broker.free, 40)
        self.assert_budget_safe(broker)

    def test_crash_drops_waiters_targeting_dead_worker(self):
        broker = self.make_broker()
        broker.request("q1", "w1", 100)
        broker.request("q2", "w1", 10)  # waits, targets w1
        actions = broker.worker_failed("w1")
        self.assertIn("drop_waiter", [a.kind for a in actions])
        self.assertEqual(broker.wait_order(), [])

    def test_safe_grants_exclude_crashed_worker(self):
        broker = self.make_broker()
        broker.request("q1", "w1", 30)
        broker.request("q2", "w2", 30)
        broker.worker_failed("w1")
        self.assertEqual([g.query_id for g in broker.safe_grants()], ["q2"])


class TestDuplicateReclaim(BrokerTestBase):
    def test_duplicate_release_is_idempotent_noop(self):
        broker = self.make_broker()
        broker.request("q1", "w1", 40)
        self.assertTrue(broker.release("q1", "w1"))
        self.assertEqual(broker.free, 100)
        # Second and third releases must not inflate the free pool.
        self.assertFalse(broker.release("q1", "w1"))
        self.assertFalse(broker.release("q1", "w1"))
        self.assertEqual(broker.free, 100)
        self.assert_budget_safe(broker)

    def test_release_of_unknown_grant_is_safe(self):
        broker = self.make_broker()
        self.assertFalse(broker.release("ghost", "w9"))
        self.assertEqual(broker.free, 100)

    def test_duplicate_request_while_waiting_is_idempotent(self):
        broker = self.make_broker()
        broker.request("q1", "w1", 100)
        self.assertEqual(broker.request("q2", "w2", 10), Decision.WAIT)
        self.assertEqual(broker.request("q2", "w2", 10), Decision.WAIT)
        self.assertEqual(len(broker.wait_order()), 1)


class TestWaitQueueStarvation(BrokerTestBase):
    def test_aging_prevents_starvation(self):
        # Room for exactly one 50-unit grant at a time.
        broker = self.make_broker(total=60, aging_interval=3)
        broker.request("q_block", "w1", 50)
        # Low-priority waiter arrives first.
        self.assertEqual(broker.request("q_low", "w2", 50, priority=0),
                         Decision.WAIT)
        # Repeatedly: a high-priority request arrives, gets the next
        # slot, and releases. Without aging q_low would wait forever.
        admitted_low = False
        for round_no in range(10):
            broker.request("q_hi_%d" % round_no, "w3", 50, priority=2)
            broker.release("q_block", "w1")
            if ("q_low", "w2") in broker._grants:
                admitted_low = True
                # Free the low-priority grant so the next round's high
                # priority request is what fills the block slot again.
                broker.release("q_low", "w2")
                broker.request("q_block", "w1", 50)
                break
            broker.release("q_hi_%d" % round_no, "w3")
            broker.request("q_block", "w1", 50)
        self.assertTrue(admitted_low,
                        "aged low-priority waiter was never admitted")
        self.assert_budget_safe(broker)

    def test_wait_order_reflects_aging(self):
        broker = self.make_broker(total=100, aging_interval=2)
        broker.request("q_block", "w1", 100)
        broker.request("q_old", "w2", 10, priority=0)
        for _ in range(6):
            broker._tick()  # let q_old age
        broker.request("q_new", "w3", 10, priority=2)
        self.assertEqual(broker.wait_order()[0].query_id, "q_old")


class TestQueryCancel(BrokerTestBase):
    def test_cancel_releases_grants_and_waiters(self):
        broker = self.make_broker()
        broker.request("q1", "w1", 60)
        broker.request("q1", "w2", 30)
        broker.request("q2", "w3", 50)  # waits
        broker.request("q1", "w3", 50)  # waits too
        actions = broker.cancel_query("q1")
        kinds = sorted(a.kind for a in actions)
        self.assertEqual(kinds, ["drop_waiter",
                                 "reclaim_cancel", "reclaim_cancel"])
        # q2's waiter was admitted by the freed memory.
        self.assertEqual(broker.wait_order(), [])
        self.assertEqual(broker.free, 50)
        self.assert_budget_safe(broker)


class TestRecovery(BrokerTestBase):
    def test_recover_from_log(self):
        with tempfile.TemporaryDirectory() as tmp:
            log_path = os.path.join(tmp, "grant_log.jsonl")
            broker = self.make_broker(log_path=log_path)
            broker.request("q1", "w1", 60)
            broker.record_usage("q1", "w1", 50)
            broker.request("q2", "w2", 40)
            broker.request("q3", "w3", 20)  # waits
            broker.release("q2", "w2")
            broker.release("q2", "w2")  # duplicate release in the log
            broker.worker_failed("w1")
            broker.close()

            recovered, actions = GrantBroker.recover(100, log_path)
            # Same accounting as the live broker: q1's leaked 50 stays
            # charged, q3 (20) was admitted after q2's release, and the
            # crash reclaimed q1's unused 10 -> 100 - 50 - 20 = 30.
            self.assertEqual(recovered.free, 30)
            self.assertEqual(recovered.used_total, 50)
            kinds = [a.kind for a in actions]
            self.assertIn("ignore_duplicate_release", kinds)
            self.assertIn("reclaim_unused", kinds)
            self.assertIn("retain_leaked", kinds)
            self.assertGreaterEqual(recovered.held_total,
                                    recovered.used_total)
            # Crashed worker's grant is revoked, not safe.
            self.assertEqual([g.query_id for g in recovered.safe_grants()],
                             ["q3"])

    def test_recover_handles_cancel_and_replay_consistency(self):
        with tempfile.TemporaryDirectory() as tmp:
            log_path = os.path.join(tmp, "grant_log.jsonl")
            broker = self.make_broker(log_path=log_path)
            broker.request("q1", "w1", 70)
            broker.request("q2", "w2", 50)  # waits
            broker.cancel_query("q1")       # admits q2
            broker.close()

            recovered, actions = GrantBroker.recover(100, log_path)
            self.assertEqual(recovered.free, 50)
            self.assertEqual(recovered.wait_order(), [])
            self.assertEqual([g.query_id for g in recovered.safe_grants()],
                             ["q2"])

    def test_recover_admits_waiter_left_queued_by_crash(self):
        # Simulate a coordinator crash between "release" and the
        # "grant" that would have admitted the queued waiter.
        with tempfile.TemporaryDirectory() as tmp:
            log_path = os.path.join(tmp, "grant_log.jsonl")
            events = [
                {"event": "worker_registered", "worker_id": "w1"},
                {"event": "worker_registered", "worker_id": "w2"},
                {"event": "request", "query_id": "q1", "worker_id": "w1",
                 "amount": 80, "priority": 0},
                {"event": "grant", "query_id": "q1", "worker_id": "w1",
                 "amount": 80, "priority": 0},
                {"event": "request", "query_id": "q2", "worker_id": "w2",
                 "amount": 50, "priority": 0},
                {"event": "release", "query_id": "q1", "worker_id": "w1",
                 "amount": 80},
            ]
            with open(log_path, "w", encoding="utf-8") as fh:
                for event in events:
                    fh.write(json.dumps(event) + "\n")
            recovered, actions = GrantBroker.recover(100, log_path)
            self.assertIn("approve_waiter", [a.kind for a in actions])
            self.assertEqual([g.query_id for g in recovered.safe_grants()],
                             ["q2"])
            self.assertEqual(recovered.free, 50)

    def test_log_is_valid_jsonl(self):
        with tempfile.TemporaryDirectory() as tmp:
            log_path = os.path.join(tmp, "grant_log.jsonl")
            broker = self.make_broker(log_path=log_path)
            broker.request("q1", "w1", 10)
            broker.release("q1", "w1")
            broker.close()
            with open(log_path, "r", encoding="utf-8") as fh:
                events = [json.loads(line) for line in fh if line.strip()]
            self.assertEqual([e["event"] for e in events],
                             ["worker_registered", "worker_registered",
                              "worker_registered", "request", "grant",
                              "release"])


if __name__ == "__main__":
    unittest.main()
