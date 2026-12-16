"""A missing reply or counter must invalidate the observation."""

from pathlib import Path
import runpy
import socket
import sys
import unittest

recorder = runpy.run_path(str(Path(__file__).with_name("record.py")))


class Evidence(unittest.TestCase):
    def test_an_unavailable_counter_cannot_look_like_zero_work(self):
        with self.assertRaises(ValueError):
            recorder["counters"]("19;msec;task-clock;1000;100.00\n", ("task-clock", "instructions:k"))

    def test_backlog_invalidates_an_apparent_throughput_pass(self):
        full = dict(requests=40000, scheduled=40000, offered=10000, achieved=10000,
                    lag_p99_ns_by_half=[12000, 900000])
        with self.assertRaisesRegex(ValueError, "fell behind"):
            recorder["check_load"](full, 10000)


def reject_bad_echoes(probe):
    """Drive the real client against a peer that reads every request but loses the final reply."""
    for end, cause in [(b"", "replies outstanding"), (b"Z", "in a reply"), (bytes(1024), "differs")]:
        with socket.create_server(("127.0.0.1", 0)) as listener:
            listener.settimeout(8)
            port = listener.getsockname()[1]
            with recorder["process"](probe, "client", "--target", f"127.0.0.1:{port}",
                                     "--workers", "1", "--connections", "1", "--rate", "30",
                                     "--warmup", "0", "--window", "1", "--seed", "1",
                                     stdout=-1, stderr=-1) as client:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(8)
                    with peer.makefile("rb") as stream:
                        requests = stream.read(1024 * 128)
                    if len(requests) < 2048 or len(requests) % 1024:
                        raise ValueError("the client did not send complete requests")
                    peer.sendall(requests[:-1024] + end)
                stdout, stderr = client.communicate(timeout=5)
                if not client.returncode or stdout or cause not in stderr.decode():
                    raise ValueError(f"invalid echo verdict {stdout!r} {stderr!r}")
                print("rejected", cause)


if __name__ == "__main__":
    if len(sys.argv) == 2:
        reject_bad_echoes(sys.argv[1])
    else:
        unittest.main()
