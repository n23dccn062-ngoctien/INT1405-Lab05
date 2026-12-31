"""Máy chủ socket Coordinator cho giao thức Two-Phase Commit (2PC) kèm WAL đồng bộ và recovery."""
from enum import Enum
import os
import threading

from wal_and_rpc import ThreadingRPCServer, WriteAheadLog, _RPCHandler, send_rpc


class CoordState(str, Enum):
    INIT = "INIT"
    WAIT = "WAIT"
    COMMIT = "COMMIT"
    ABORT = "ABORT"


class CoordinatorCrashSimulated(Exception):
    """Ngoại lệ mô phỏng Coordinator sập đột ngột tại điểm tiêm lỗi."""


class CoordinatorServer:
    def __init__(self, participant_addresses, storage_dir, log_fn=print, rpc_timeout=0.35):
        self.participant_addresses = participant_addresses  # dict[str, tuple[str, int]]
        self.storage_dir = storage_dir
        os.makedirs(storage_dir, exist_ok=True)
        self.wal = WriteAheadLog(os.path.join(storage_dir, "coordinator.wal"))
        self.log = log_fn
        self.rpc_timeout = rpc_timeout

        self._lock = threading.RLock()
        self.tx_states = {}
        self.tx_decisions = {}  # tx_id -> "GLOBAL_COMMIT" | "GLOBAL_ABORT"
        self.tx_ops = {}
        self._alive = False
        self._server = None
        self._thread = None
        self.address = None

    def start(self):
        with self._lock:
            self._server = ThreadingRPCServer(("127.0.0.1", 0), _RPCHandler)
            self._server.handler_fn = self.handle_message
            self.address = self._server.server_address[:2]
            self._alive = True
            self._thread = threading.Thread(
                target=self._server.serve_forever, args=(0.02,), daemon=True, name="2PC-COORD"
            )
            self._thread.start()

    def crash(self):
        with self._lock:
            if not self._alive:
                return
            self._alive = False
            srv, t = self._server, self._thread
        if srv is not None:
            srv.shutdown()
            if t is not None:
                t.join(timeout=1.5)
            srv.server_close()

    def handle_message(self, msg):
        with self._lock:
            if not self._alive:
                return {"type": "ERROR", "reason": "coordinator crashed"}
            if msg.get("type") == "DECISION_QUERY":
                tx_id = msg.get("tx_id")
                return {
                    "type": "DECISION_REPLY",
                    "tx_id": tx_id,
                    "decision": self.tx_decisions.get(tx_id),
                }
            return {"type": "ERROR", "reason": "unknown message"}

    def execute_transaction(
        self,
        tx_id,
        ops,
        crash_in_wait=False,
        crash_after_decision_log=False,
        skip_phase2_nodes=(),
    ):
        """Thực thi một giao dịch 2PC hoàn chỉnh hoặc tiêm lỗi để kiểm tra recovery."""
        # Phase 1: Ghi START_2PC xuống WAL TRƯỚC khi phát VOTE_REQUEST.
        with self._lock:
            if not self._alive:
                raise RuntimeError("Coordinator is offline")
            if tx_id in self.tx_states:
                raise ValueError(f"Transaction ID {tx_id} already exists")
            self.tx_ops[tx_id] = ops
            self.tx_states[tx_id] = CoordState.WAIT
            self.wal.append(tx_id, "START_2PC", CoordState.WAIT.value, {"ops": ops})
        self.log(f"[COORD] Tx {tx_id} Started -> Log START_2PC")
        self.log("[COORD] Multicast VOTE_REQUEST")

        votes = {}
        for pid, addr in self.participant_addresses.items():
            try:
                reply = send_rpc(
                    addr,
                    {"type": "VOTE_REQUEST", "tx_id": tx_id, "ops": ops},
                    timeout=self.rpc_timeout,
                )
                votes[pid] = reply.get("type", "VOTE_ABORT")
            except OSError:
                votes[pid] = "TIMEOUT"
                self.log(f"[COORD] Timeout waiting VOTE from {pid} -> Treating as VOTE_ABORT")

        if crash_in_wait:
            self.log(f"[COORD] CRASH injected in WAIT state (Tx {tx_id}, no decision logged)!")
            self.crash()
            raise CoordinatorCrashSimulated(f"crashed in WAIT for Tx {tx_id}")

        # Phase 2: Quyết định nguyên tử dựa trên phiếu bầu.
        all_commit = all(v == "VOTE_COMMIT" for v in votes.values())
        decision = "GLOBAL_COMMIT" if all_commit else "GLOBAL_ABORT"
        final_state = CoordState.COMMIT if all_commit else CoordState.ABORT

        if not all_commit:
            bad = [p for p, v in votes.items() if v != "VOTE_COMMIT"]
            self.log(f"[COORD] Recv VOTE_ABORT/TIMEOUT from {', '.join(bad)} -> Log GLOBAL_ABORT")
        else:
            self.log("[COORD] Recv all VOTE_COMMIT -> Log GLOBAL_COMMIT")

        # Quy tắc WAL: ghi quyết định cuối xuống đĩa và fsync TRƯỚC khi phát đi.
        with self._lock:
            self.wal.append(tx_id, decision, final_state.value, {"votes": votes, "ops": ops})
            self.tx_decisions[tx_id] = decision
            self.tx_states[tx_id] = final_state

        if crash_after_decision_log:
            self.log(f"[COORD] CRASH injected after logging {decision} (Tx {tx_id}, before multicast)!")
            self.crash()
            raise CoordinatorCrashSimulated(f"crashed after {decision} for Tx {tx_id}")

        self.log(f"[COORD] Multicast {decision}")
        acks = self._multicast_decision(tx_id, decision, ops, skip_nodes=skip_phase2_nodes)
        if len(acks) == len(self.participant_addresses):
            with self._lock:
                self.wal.append(tx_id, "TX_COMPLETE", final_state.value, {"acks": sorted(acks)})
        outcome = "Committed" if all_commit else "Aborted"
        self.log(f"[SYSTEM] Tx {tx_id} {outcome}. ACKs: {sorted(acks)}; "
                 f"pending: {sorted(set(self.participant_addresses) - set(acks))}")
        return {"tx_id": tx_id, "decision": decision, "votes": votes, "acks": sorted(acks)}

    def _multicast_decision(self, tx_id, decision, ops, skip_nodes=()):
        acks = []
        for pid, addr in self.participant_addresses.items():
            if pid in skip_nodes:
                self.log(f"[COORD] Skipping {pid} in Phase 2 (simulating participant crash)")
                continue
            try:
                reply = send_rpc(
                    addr,
                    {"type": decision, "tx_id": tx_id, "ops": ops},
                    timeout=self.rpc_timeout,
                )
                if reply.get("type") == "ACK":
                    acks.append(pid)
            except OSError:
                self.log(f"[COORD] Delivery to {pid} failed (will recover via WAL on reboot)")
        return acks

    def reboot_and_recover(self):
        """Khôi phục Coordinator từ coordinator.wal theo cây quyết định 2PC (Slide 32)."""
        tx_map = self.wal.summary_by_tx()
        self.tx_states = {}
        self.tx_decisions = {}
        self.tx_ops = {}
        self.start()
        recovered = {}

        for tx_id, entries in tx_map.items():
            records = [e["record"] for e in entries]
            ops = {}
            for e in entries:
                if "ops" in e.get("payload", {}):
                    ops = e["payload"]["ops"]
            self.tx_ops[tx_id] = ops

            if "TX_COMPLETE" in records:
                dec = "GLOBAL_COMMIT" if "GLOBAL_COMMIT" in records else "GLOBAL_ABORT"
                self.tx_decisions[tx_id] = dec
                self.tx_states[tx_id] = CoordState.COMMIT if dec == "GLOBAL_COMMIT" else CoordState.ABORT
                continue

            if "GLOBAL_COMMIT" in records:
                self.log(f"[COORD] RECOVERY Tx {tx_id}: Found GLOBAL_COMMIT in WAL -> Re-transmitting GLOBAL_COMMIT")
                self.tx_decisions[tx_id] = "GLOBAL_COMMIT"
                self.tx_states[tx_id] = CoordState.COMMIT
                acks = self._multicast_decision(tx_id, "GLOBAL_COMMIT", ops)
                if len(acks) == len(self.participant_addresses):
                    self.wal.append(tx_id, "TX_COMPLETE", CoordState.COMMIT.value, {"acks": sorted(acks)})
                recovered[tx_id] = "GLOBAL_COMMIT"
            elif "GLOBAL_ABORT" in records:
                self.log(f"[COORD] RECOVERY Tx {tx_id}: Found GLOBAL_ABORT in WAL -> Re-transmitting GLOBAL_ABORT")
                self.tx_decisions[tx_id] = "GLOBAL_ABORT"
                self.tx_states[tx_id] = CoordState.ABORT
                acks = self._multicast_decision(tx_id, "GLOBAL_ABORT", ops)
                if len(acks) == len(self.participant_addresses):
                    self.wal.append(tx_id, "TX_COMPLETE", CoordState.ABORT.value, {"acks": sorted(acks)})
                recovered[tx_id] = "GLOBAL_ABORT"
            elif "START_2PC" in records:
                self.log(f"[COORD] RECOVERY Tx {tx_id}: Found START_2PC without decision -> Defaulting to GLOBAL_ABORT")
                self.wal.append(tx_id, "GLOBAL_ABORT", CoordState.ABORT.value, {"reason": "coordinator_wait_crash"})
                self.tx_decisions[tx_id] = "GLOBAL_ABORT"
                self.tx_states[tx_id] = CoordState.ABORT
                acks = self._multicast_decision(tx_id, "GLOBAL_ABORT", ops)
                if len(acks) == len(self.participant_addresses):
                    self.wal.append(tx_id, "TX_COMPLETE", CoordState.ABORT.value, {"acks": sorted(acks)})
                recovered[tx_id] = "GLOBAL_ABORT"

        return recovered
