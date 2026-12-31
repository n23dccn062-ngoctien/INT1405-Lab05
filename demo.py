"""Chạy 5 kịch bản Two-Phase Commit (2PC) qua TCP socket và lưu file WAL thực tế vào results/wal_logs/."""
from crash_demo import run_crash_window
import os
import shutil

from twopc_coordinator import CoordinatorCrashSimulated, CoordinatorServer
from twopc_participant import ParticipantServer
from wal_and_rpc import QueueLogger, send_rpc


def build_cluster(storage_dir, logger):
    parts = {
        pid: ParticipantServer(pid, storage_dir, log_fn=logger.log)
        for pid in ("P1", "P2", "P3")
    }
    for p in parts.values():
        p.start()
    part_addrs = {pid: p.address for pid, p in parts.items()}
    coord = CoordinatorServer(part_addrs, storage_dir, log_fn=logger.log)
    coord.start()
    return coord, parts


def demo():
    wal_dir = os.path.join("results", "wal_logs")
    if os.path.exists(wal_dir):
        shutil.rmtree(wal_dir)
    os.makedirs(wal_dir, exist_ok=True)

    logger = QueueLogger()
    coord, parts = build_cluster(wal_dir, logger)
    try:
        logger.log("1. Normal 2PC Commit (Tx 100)")
        res1 = coord.execute_transaction(100, {"account_A": 500})
        assert res1["decision"] == "GLOBAL_COMMIT"

        logger.log("\n2. Participant VOTE_ABORT Fault Injection (Tx 101)")
        parts["P3"].inject_abort(101, reason="Lock Conflict!")
        res2 = coord.execute_transaction(101, {"account_A": 200})
        assert res2["decision"] == "GLOBAL_ABORT"

        logger.log("\n3. Participant Crash in READY & Reboot WAL Recovery (Tx 102)")
        res3 = coord.execute_transaction(102, {"order_102": "PAID"}, skip_phase2_nodes=("P2",))
        assert res3["decision"] == "GLOBAL_COMMIT"
        parts["P2"].crash()
        logger.log("[SYSTEM] P2 crashed while in READY before receiving GLOBAL_COMMIT.")
        rec_p2 = parts["P2"].reboot_and_recover(
            coord.address, {pid: p.address for pid, p in parts.items()}
        )
        coord.participant_addresses["P2"] = parts["P2"].address
        assert rec_p2[102] == "COMMIT" and parts["P2"].data.get("order_102") == "PAID"

        logger.log("\n4. Coordinator Crash in WAIT (Tx 103) & in COMMIT (Tx 104) + Reboot Recovery")
        try:
            coord.execute_transaction(103, {"tmp": "drop"}, crash_in_wait=True)
        except CoordinatorCrashSimulated:
            pass
        rec_c1 = coord.reboot_and_recover()
        assert rec_c1[103] == "GLOBAL_ABORT"

        try:
            coord.execute_transaction(104, {"ledger_104": "OK"}, crash_after_decision_log=True)
        except CoordinatorCrashSimulated:
            pass
        rec_c2 = coord.reboot_and_recover()
        assert rec_c2[104] == "GLOBAL_COMMIT"
        assert all(p.data.get("ledger_104") == "OK" for p in parts.values())

        logger.log("\n5. 2PC Blocking Flaw Demonstration (Tx 105: Coordinator + P3 Crash Simultaneously)")
        # Tất cả P1, P2, P3 cùng vào trạng thái READY trước khi COORD sập.
        coord.wal.append(105, "START_2PC", "WAIT", {"ops": {"blocked": True}})
        for pid, p in parts.items():
            send_rpc(p.address, {"type": "VOTE_REQUEST", "tx_id": 105, "ops": {"blocked": True}})
        coord.crash()
        parts["P3"].crash()
        logger.log("[SYSTEM] Both COORD and P3 crashed while P1, P2 are in READY!")
        parts["P1"].crash()
        rec_p1 = parts["P1"].reboot_and_recover(None, {"P2": parts["P2"].address})
        assert rec_p1[105] == "BLOCKED"
        logger.log(f"[SYSTEM] P1 recovery result for Tx 105: {rec_p1[105]} (classic 2PC blocking limit!)")

        logger.log("\n6. Release blocked transaction and replay its decision")
        parts["P3"].reboot_and_recover(None, {"P2": parts["P2"].address})
        coord.participant_addresses.update({pid: p.address for pid, p in parts.items()})
        result = coord.reboot_and_recover()
        assert result[105] == "GLOBAL_ABORT"
        for pid, p in parts.items():
            before = len(p.wal.records_for(105))
            ack = send_rpc(p.address, {"type": "GLOBAL_ABORT", "tx_id": 105})
            late_vote = send_rpc(p.address, {"type": "VOTE_REQUEST", "tx_id": 105, "ops": {"blocked": True}})
            assert ack["type"] == "ACK" and late_vote["type"] == "VOTE_ABORT"
            assert len(p.wal.records_for(105)) == before and "blocked" not in p.data
            logger.log(f"{pid}: retry={ack['type']}, late vote={late_vote['type']}, WAL records={before}")

        logger.log("\n7. Participant process exits after durable COMMIT and before snapshot")
        run_crash_window(os.path.join(wal_dir, "crash_window"), logger.log)
        logger.log("\n--- Saved WAL Files Summary ---")
        for fname in sorted(os.listdir(wal_dir)):
            if fname.endswith(".wal"):
                with open(os.path.join(wal_dir, fname), "r", encoding="utf-8") as f:
                    lines = sum(1 for _ in f)
                logger.log(f"WAL {fname:<16} -> {lines} fsynced records")
    finally:
        coord.crash()
        for p in parts.values():
            p.crash()
        logger.flush_and_close()


if __name__ == "__main__":
    demo()
