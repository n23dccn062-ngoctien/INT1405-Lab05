"""Tầng Write-Ahead Log đồng bộ (fsync), khung truyền TCP socket và QueueLogger."""
import json
import os
import queue
import socket
import socketserver
import threading
import time

MAX_FRAME = 65536


class WriteAheadLog:
    """Nhật ký WAL lưu dạng JSON Lines trên đĩa, luôn flush + fsync trước khi trả về."""

    def __init__(self, path):
        self.path = path
        parent = os.path.dirname(os.path.abspath(path))
        os.makedirs(parent, exist_ok=True)
        self._lock = threading.Lock()
        self._lsn = self._load_last_lsn()

    def _load_last_lsn(self):
        records = self.read_all()
        return records[-1]["lsn"] if records else 0

    def append(self, tx_id, record_type, state, payload=None):
        with self._lock:
            self._lsn += 1
            entry = {
                "lsn": self._lsn,
                "ts": round(time.time(), 4),
                "tx_id": tx_id,
                "record": record_type,
                "state": state,
                "payload": payload if payload is not None else {},
            }
            line = json.dumps(entry, ensure_ascii=False) + "\n"
            with open(self.path, "a", encoding="utf-8") as f:
                f.write(line)
                f.flush()
                os.fsync(f.fileno())
            return entry

    def read_all(self):
        if not os.path.exists(self.path):
            return []
        entries = []
        with open(self.path, "r", encoding="utf-8") as f:
            for raw in f:
                raw = raw.strip()
                if raw:
                    entries.append(json.loads(raw))
        return entries

    def records_for(self, tx_id):
        return [e for e in self.read_all() if e["tx_id"] == tx_id]

    def summary_by_tx(self):
        summary = {}
        for e in self.read_all():
            summary.setdefault(e["tx_id"], []).append(e)
        return summary


def encode_frame(obj):
    raw = json.dumps(obj, ensure_ascii=False, allow_nan=False).encode("utf-8")
    if len(raw) > MAX_FRAME:
        raise ValueError("frame too large")
    return len(raw).to_bytes(4, "big") + raw


def read_exact(sock, count):
    data = bytearray()
    while len(data) < count:
        part = sock.recv(count - len(data))
        if not part:
            raise ConnectionError("socket closed mid-frame")
        data.extend(part)
    return bytes(data)


def recv_frame(sock):
    size = int.from_bytes(read_exact(sock, 4), "big")
    if not 0 < size <= MAX_FRAME:
        raise ValueError("bad frame length")
    return json.loads(read_exact(sock, size).decode("utf-8"))


def send_rpc(address, payload, timeout=0.5):
    frame = encode_frame(payload)
    with socket.create_connection(address, timeout=timeout) as sock:
        sock.settimeout(timeout)
        sock.sendall(frame)
        return recv_frame(sock)


class _RPCHandler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(1.0)
        try:
            msg = recv_frame(self.request)
            reply = self.server.handler_fn(msg)
            self.request.sendall(encode_frame(reply))
        except (OSError, ValueError, TypeError):
            return


class ThreadingRPCServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    daemon_threads = True
    allow_reuse_address = True


class QueueLogger:
    def __init__(self, sink=print):
        self._sink = sink
        self._queue = queue.Queue()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        while not self._stop.is_set() or not self._queue.empty():
            try:
                line = self._queue.get(timeout=0.02)
            except queue.Empty:
                continue
            self._sink(line)
            self._queue.task_done()

    def log(self, line):
        self._queue.put(line)

    def flush_and_close(self):
        self._stop.set()
        self._thread.join(timeout=2.0)
