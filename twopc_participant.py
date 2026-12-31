"""Máy chủ socket Participant (P1, P2, P3) cho 2PC kèm WAL đồng bộ và khôi phục khi reboot."""
from enum import Enum
import json
import os
import threading

from wal_and_rpc import ThreadingRPCServer, WriteAheadLog, _RPCHandler, send_rpc


class ParticipantState(str, Enum):
    INIT = "INIT"
    READY = "READY"
    COMMIT = "COMMIT"
    ABORT = "ABORT"


class ParticipantServer:
    def __init__(self, node_id, storage_dir, log_fn=print, on_receive_hook=None):
        self.node_id = node_id
        self.storage_dir = storage_dir
        os.makedirs(storage_dir, exist_ok=True)
        self.wal = WriteAheadLog(os.path.join(storage_dir, f"{node_id}.wal"))
        self.data_path = os.path.join(storage_dir, f"{node_id}_data.json")
        self.log = log_fn
        self.on_receive_hook = on_receive_hook

        self._lock = threading.RLock()
        self.tx_states = {}      # tx_id -> ParticipantState
        self.prepared_data = {}  # tx_id -> dict[key, value]
        self.abort_inject = {}   # tx_id -> reason
        self.data = self._load_data()
        self._alive = False
        self._server = None
        self._thread = None
        self.address = None

    def _load_data(self):
        if not os.path.exists(self.data_path):
            return {}
        with open(self.data_path, "r", encoding="utf-8") as f:
            return json.load(f)

    def _save_data(self):
        tmp = self.data_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.data, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.data_path)

    def start(self):
        with self._lock:
            self._server = ThreadingRPCServer(("127.0.0.1", 0), _RPCHandler)
            self._server.handler_fn = self.handle_message
            self.address = self._server.server_address[:2]
            self._alive = True
            self._thread = threading.Thread(
                target=self._server.serve_forever, args=(0.02,), daemon=True, name=f"2PC-{self.node_id}"
            )
            self._thread.start()

    def crash(self):
        """Ngắt socket để mô phỏng sự cố máy chủ (giữ nguyên file .wal và _data.json trên đĩa)."""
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

    def inject_abort(self, tx_id, reason="Lock Conflict!"):
        with self._lock:
            self.abort_inject[tx_id] = reason

    def handle_message(self, msg):
        if self.on_receive_hook is not None:
            self.on_receive_hook(self.node_id, msg)

        with self._lock:
            if not self._alive:
                return {"type": "ERROR", "reason": "node crashed"}
            mtype = msg.get("type")
            tx_id = msg.get("tx_id")

            state = self.tx_states.get(tx_id, ParticipantState.INIT)
            if mtype == "VOTE_REQUEST":
                ops = msg.get("ops", {})
                if state != ParticipantState.INIT:
                    if state == ParticipantState.READY and ops != self.prepared_data[tx_id]:
                        return {"type": "ERROR", "reason": "different operations for prepared transaction"}
                    vote = "VOTE_ABORT" if state == ParticipantState.ABORT else "VOTE_COMMIT"
                    return {"type": vote, "from": self.node_id, "tx_id": tx_id}
                if tx_id in self.abort_inject:
                    reason = self.abort_inject.pop(tx_id)
                    self.wal.append(tx_id, "VOTE_ABORT", ParticipantState.ABORT.value, {"reason": reason})
                    self.tx_states[tx_id] = ParticipantState.ABORT
                    self.log(f"[{self.node_id}] {reason} -> Log VOTE_ABORT -> Reply VOTE_ABORT")
                    return {"type": "VOTE_ABORT", "from": self.node_id, "tx_id": tx_id, "reason": reason}

                # Quy tắc WAL: ghi VOTE_COMMIT xuống đĩa và fsync TRƯỚC khi gửi phản hồi qua mạng.
                self.prepared_data[tx_id] = ops
                self.wal.append(tx_id, "VOTE_COMMIT", ParticipantState.READY.value, {"ops": ops})
                self.tx_states[tx_id] = ParticipantState.READY
                self.log(f"[{self.node_id}] Log VOTE_COMMIT -> Reply VOTE_COMMIT")
                return {"type": "VOTE_COMMIT", "from": self.node_id, "tx_id": tx_id}

            if mtype == "GLOBAL_COMMIT":
                if state not in (ParticipantState.READY, ParticipantState.COMMIT):
                    return {"type": "ERROR", "reason": "commit without a durable YES vote"}
                if state == ParticipantState.READY and msg.get("ops", self.prepared_data[tx_id]) != self.prepared_data[tx_id]:
                    return {"type": "ERROR", "reason": "commit differs from prepared operations"}
                self._apply_commit(tx_id)
                self.log(f"[{self.node_id}] Recv GLOBAL_COMMIT -> Apply & Log -> Reply ACK")
                return {"type": "ACK", "from": self.node_id, "tx_id": tx_id, "state": "COMMIT"}

            if mtype == "GLOBAL_ABORT":
                if state == ParticipantState.COMMIT:
                    return {"type": "ERROR", "reason": "transaction already committed"}
                self._apply_abort(tx_id)
                self.log(f"[{self.node_id}] Recv GLOBAL_ABORT -> Rollback -> Reply ACK")
                return {"type": "ACK", "from": self.node_id, "tx_id": tx_id, "state": "ABORT"}

            if mtype == "PEER_STATE_QUERY":
                st = self.tx_states.get(tx_id, ParticipantState.INIT)
                return {"type": "PEER_STATE", "from": self.node_id, "tx_id": tx_id, "state": st.value}

            return {"type": "ERROR", "reason": f"unknown message {mtype}"}

    def _apply_commit(self, tx_id):
        if self.tx_states.get(tx_id) == ParticipantState.COMMIT:
            return
        ops = self.prepared_data[tx_id]
        self.wal.append(tx_id, "GLOBAL_COMMIT", ParticipantState.COMMIT.value, {"ops": ops})
        self.data.update(ops)
        self._save_data()
        self.prepared_data.pop(tx_id, None)
        self.tx_states[tx_id] = ParticipantState.COMMIT

    def _apply_abort(self, tx_id):
        if self.tx_states.get(tx_id) == ParticipantState.ABORT:
            return
        self.wal.append(tx_id, "GLOBAL_ABORT", ParticipantState.ABORT.value)
        self.prepared_data.pop(tx_id, None)
        self.tx_states[tx_id] = ParticipantState.ABORT

    def reboot_and_recover(self, coord_address, peer_addresses=None, timeout=0.35):
        """Khởi động lại server, đọc WAL và khôi phục theo cây quyết định 2PC (Slide 32)."""
        self.data = self._load_data()
        self.tx_states = {}
        self.prepared_data = {}
        outcomes = {}
        # Hai giao dịch có thể chuẩn bị và cam kết theo hai thứ tự khác nhau.
        # Phát lại theo LSN của từng bản ghi để giữ đúng thứ tự cập nhật dữ liệu.
        for entry in self.wal.read_all():
            tx_id, record = entry["tx_id"], entry["record"]
            if record == "VOTE_COMMIT":
                self.prepared_data[tx_id] = entry["payload"]["ops"]
                self.tx_states[tx_id] = ParticipantState.READY
            elif record == "GLOBAL_COMMIT":
                self.data.update(entry["payload"]["ops"])
                self.prepared_data.pop(tx_id, None)
                self.tx_states[tx_id] = ParticipantState.COMMIT
                outcomes[tx_id] = "COMMIT"
            elif record in ("VOTE_ABORT", "GLOBAL_ABORT"):
                self.prepared_data.pop(tx_id, None)
                self.tx_states[tx_id] = ParticipantState.ABORT
                outcomes[tx_id] = "ABORT"
        if "COMMIT" in outcomes.values():
            self._save_data()

        # Bật lại socket sau khi dựng trạng thái đã chắc chắn.
        self.start()

        # Xử lý các giao dịch đang kẹt ở trạng thái READY (uncertain).
        for tx_id, state in list(self.tx_states.items()):
            if state != ParticipantState.READY:
                continue
            self.log(f"[{self.node_id}] RECOVERY Tx {tx_id}: Found VOTE_COMMIT (READY) in WAL -> Querying Coordinator...")
            decision = self._ask_decision(tx_id, coord_address, peer_addresses or {}, timeout=timeout)
            if decision == "GLOBAL_COMMIT":
                with self._lock:
                    self._apply_commit(tx_id)
                self.log(f"[{self.node_id}] RECOVERY Tx {tx_id}: Coordinator/Peer decided GLOBAL_COMMIT -> Committed!")
                outcomes[tx_id] = "COMMIT"
            elif decision == "GLOBAL_ABORT":
                with self._lock:
                    self._apply_abort(tx_id)
                self.log(f"[{self.node_id}] RECOVERY Tx {tx_id}: Coordinator/Peer decided GLOBAL_ABORT -> Aborted!")
                outcomes[tx_id] = "ABORT"
            else:
                self.log(
                    f"[{self.node_id}] RECOVERY Tx {tx_id}: BLOCKED! Coordinator unreachable & peers still READY."
                )
                outcomes[tx_id] = "BLOCKED"

        return outcomes

    def _ask_decision(self, tx_id, coord_address, peer_addresses, timeout=0.35):
        if coord_address is not None:
            try:
                reply = send_rpc(coord_address, {"type": "DECISION_QUERY", "tx_id": tx_id, "from": self.node_id}, timeout=timeout)
                if reply.get("decision") in ("GLOBAL_COMMIT", "GLOBAL_ABORT"):
                    return reply["decision"]
            except OSError:
                pass
        for peer_id, addr in peer_addresses.items():
            if peer_id == self.node_id:
                continue
            try:
                reply = send_rpc(addr, {"type": "PEER_STATE_QUERY", "tx_id": tx_id, "from": self.node_id}, timeout=timeout)
                st = reply.get("state")
                if st == "COMMIT":
                    return "GLOBAL_COMMIT"
                if st == "ABORT":
                    return "GLOBAL_ABORT"
            except OSError:
                continue
        return None
