from crash_demo import run_crash_window
import os
import tempfile
import unittest

from twopc_coordinator import CoordinatorCrashSimulated, CoordinatorServer
from twopc_participant import ParticipantServer, ParticipantState
from wal_and_rpc import send_rpc


class TwoPhaseCommitTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="twopc_test_")
        self.addCleanup(self.tmp.cleanup)
        self.dir = self.tmp.name
        self.parts = {
            pid: ParticipantServer(pid, self.dir, log_fn=lambda _: None)
            for pid in ("P1", "P2", "P3")
        }
        for p in self.parts.values():
            p.start()
        self.coord = CoordinatorServer(
            {pid: p.address for pid, p in self.parts.items()},
            self.dir,
            log_fn=lambda _: None,
            rpc_timeout=0.25,
        )
        self.coord.start()
        self.addCleanup(self._cleanup_servers)

    def _cleanup_servers(self):
        self.coord.crash()
        for p in self.parts.values():
            p.crash()

    def test_normal_commit_and_durable_state(self):
        res = self.coord.execute_transaction(1, {"k": "v1"})
        self.assertEqual(res["decision"], "GLOBAL_COMMIT")
        self.assertEqual(res["acks"], ["P1", "P2", "P3"])
        for p in self.parts.values():
            self.assertEqual(p.data["k"], "v1")
            self.assertTrue(os.path.exists(p.wal.path))
            recs = [r["record"] for r in p.wal.records_for(1)]
            self.assertEqual(recs, ["VOTE_COMMIT", "GLOBAL_COMMIT"])

    def test_wal_written_before_network_send(self):
        observed = []

        def hook(pid, msg):
            if pid == "P1":
                recs = [r["record"] for r in self.coord.wal.records_for(msg["tx_id"])]
                observed.append((msg["type"], list(recs)))

        self.parts["P1"].on_receive_hook = hook
        self.coord.execute_transaction(2, {"x": 42})
        # Khi P1 nhận VOTE_REQUEST thì START_2PC đã fsync trên coordinator.wal.
        self.assertIn("START_2PC", dict(observed)["VOTE_REQUEST"])
        # Khi P1 nhận GLOBAL_COMMIT thì GLOBAL_COMMIT đã fsync trên coordinator.wal.
        self.assertIn("GLOBAL_COMMIT", dict(observed)["GLOBAL_COMMIT"])

    def test_participant_vote_abort_rolls_back(self):
        self.parts["P3"].inject_abort(3, reason="Lock Conflict!")
        res = self.coord.execute_transaction(3, {"bad": 999})
        self.assertEqual(res["decision"], "GLOBAL_ABORT")
        self.assertEqual(res["votes"]["P3"], "VOTE_ABORT")
        for p in self.parts.values():
            self.assertNotIn("bad", p.data)
            self.assertEqual(p.tx_states[3], ParticipantState.ABORT)

    def test_participant_timeout_in_phase1_aborts(self):
        self.parts["P2"].crash()
        res = self.coord.execute_transaction(4, {"t": 1})
        self.assertEqual(res["decision"], "GLOBAL_ABORT")
        self.assertEqual(res["votes"]["P2"], "TIMEOUT")
        self.assertNotIn("t", self.parts["P1"].data)

    def test_participant_ready_crash_recovers_from_coordinator(self):
        self.coord.execute_transaction(5, {"ord": "ok"}, skip_phase2_nodes=("P2",))
        self.parts["P2"].crash()
        self.assertNotIn("ord", self.parts["P2"].data)
        outcomes = self.parts["P2"].reboot_and_recover(
            self.coord.address, {pid: p.address for pid, p in self.parts.items()}
        )
        self.assertEqual(outcomes[5], "COMMIT")
        self.assertEqual(self.parts["P2"].data["ord"], "ok")

    def test_coordinator_crash_in_wait_defaults_to_abort(self):
        with self.assertRaises(CoordinatorCrashSimulated):
            self.coord.execute_transaction(6, {"w": "no"}, crash_in_wait=True)
        rec = self.coord.reboot_and_recover()
        self.assertEqual(rec[6], "GLOBAL_ABORT")
        for p in self.parts.values():
            self.assertNotIn("w", p.data)
            self.assertEqual(p.tx_states[6], ParticipantState.ABORT)

    def test_coordinator_crash_in_commit_retransmits(self):
        with self.assertRaises(CoordinatorCrashSimulated):
            self.coord.execute_transaction(7, {"c": "yes"}, crash_after_decision_log=True)
        rec = self.coord.reboot_and_recover()
        self.assertEqual(rec[7], "GLOBAL_COMMIT")
        for p in self.parts.values():
            self.assertEqual(p.data["c"], "yes")

    def test_classic_2pc_blocking_hazard(self):
        for p in self.parts.values():
            send_rpc(p.address, {"type": "VOTE_REQUEST", "tx_id": 8, "ops": {"blk": 1}})
        self.coord.wal.append(8, "START_2PC", "WAIT", {"ops": {"blk": 1}})
        self.coord.crash()
        self.parts["P3"].crash()
        self.parts["P1"].crash()
        outcomes = self.parts["P1"].reboot_and_recover(None, {"P2": self.parts["P2"].address})
        self.assertEqual(outcomes[8], "BLOCKED")

    def test_replayed_messages_preserve_final_decision(self):
        for tx_id, decision in [(21, "GLOBAL_COMMIT"), (22, "GLOBAL_ABORT")]:
            if decision == "GLOBAL_ABORT":
                self.parts["P1"].inject_abort(tx_id)
            self.coord.execute_transaction(tx_id, {"k": tx_id})
            with self.assertRaises(ValueError):
                self.coord.execute_transaction(tx_id, {"k": 999})
            p = self.parts["P2"]
            opposite = "GLOBAL_ABORT" if decision == "GLOBAL_COMMIT" else "GLOBAL_COMMIT"
            before = p.wal.records_for(tx_id)
            for message, expected in [(decision, "ACK"), (opposite, "ERROR"),
                                      ("VOTE_REQUEST", "VOTE_COMMIT" if tx_id == 21 else "VOTE_ABORT")]:
                reply = send_rpc(p.address, {"type": message, "tx_id": tx_id, "ops": {"k": tx_id}})
                self.assertEqual(reply["type"], expected)
            self.assertEqual(p.wal.records_for(tx_id), before)
        self.assertEqual(p.data["k"], 21)

    def test_recovery_follows_commit_order(self):
        p = self.parts["P1"]
        for tx in (31, 32):
            send_rpc(p.address, {"type": "VOTE_REQUEST", "tx_id": tx, "ops": {"key": tx}})
        for tx in (32, 31):
            send_rpc(p.address, {"type": "GLOBAL_COMMIT", "tx_id": tx})
        p.crash()
        p.reboot_and_recover(self.coord.address)
        self.assertEqual(p.data["key"], 31)

    def test_exit_after_commit_wal_before_snapshot(self):
        run_crash_window(os.path.join(self.dir, "window"), lambda _: None)
