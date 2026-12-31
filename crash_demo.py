"""Tiêm lỗi sau fsync quyết định nhưng trước khi thay tệp dữ liệu của P2."""
import multiprocessing
import os
from contextlib import ExitStack
from pathlib import Path
from threading import Event

from twopc_coordinator import CoordinatorServer
from twopc_participant import ParticipantServer
from wal_and_rpc import send_rpc


class CrashBeforeSnapshot(ParticipantServer):
    def _save_data(self):
        os._exit(75)


def run_until_crash(storage, pipe):
    node = CrashBeforeSnapshot("P2", storage, log_fn=lambda _: None)
    node.start()
    pipe.send(node.address)
    pipe.close()
    Event().wait()


def run_crash_window(storage, log=print):
    ctx = multiprocessing.get_context("spawn")
    with ExitStack() as stack:
        parent, child = ctx.Pipe(duplex=False)
        stack.callback(parent.close)
        worker = ctx.Process(target=run_until_crash, args=(storage, child))
        worker.start()
        child.close()
        try:
            if not parent.poll(8):
                raise TimeoutError("P2 failed to start")
            addresses = {"P2": parent.recv()}
            for name in ("P1", "P3"):
                node = ParticipantServer(name, storage, log_fn=log)
                node.start()
                stack.callback(node.crash)
                addresses[name] = node.address
            coord = CoordinatorServer(addresses, storage, log_fn=log)
            coord.start()
            stack.callback(coord.crash)
            result = coord.execute_transaction(106, {"balance": 750})
            worker.join(5)
            assert worker.exitcode == 75 and result["acks"] == ["P1", "P3"]
            fresh = ParticipantServer("P2", storage, log_fn=log)
            records = [e["record"] for e in fresh.wal.records_for(106)]
            assert records == ["VOTE_COMMIT", "GLOBAL_COMMIT"]
            assert not Path(fresh.data_path).exists()
            log(f"P2 PID={worker.pid} exited {worker.exitcode}; WAL={records}; snapshot absent")
            outcomes = fresh.reboot_and_recover(coord.address)
            stack.callback(fresh.crash)
            assert outcomes[106] == "COMMIT" and fresh.data == {"balance": 750}
            ack = send_rpc(fresh.address, {"type": "GLOBAL_COMMIT", "tx_id": 106})
            assert ack["type"] == "ACK" and len(fresh.wal.records_for(106)) == 2
            log(f"P2 reboot: balance={fresh.data['balance']}, repeated COMMIT -> ACK, 2 WAL records")
        finally:
            if worker.is_alive():
                worker.terminate()
            worker.join()
            worker.close()
