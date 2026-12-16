"""A missing reply or counter must invalidate the observation."""

from pathlib import Path
import runpy
import socket
import sys
import unittest

recorder = runpy.run_path(str(Path(__file__).with_name("record.py")))
build = runpy.run_path(str(Path(__file__).with_name("build.py")))


class Evidence(unittest.TestCase):
    def test_an_unavailable_counter_cannot_look_like_zero_work(self):
        with self.assertRaises(ValueError):
            recorder["counters"]("19;msec;task-clock;1000;100.00\n", ("task-clock", "instructions:k"))

    def test_backlog_invalidates_an_apparent_throughput_pass(self):
        full = dict(requests=40000, scheduled=40000, offered=10000, achieved=10000,
                    lag_p99_ns_by_half=[12000, 900000])
        with self.assertRaisesRegex(ValueError, "fell behind"):
            recorder["check_load"](full, 10000)

    def test_an_exit_needs_its_own_result_and_no_poll_of_another_child(self):
        validate = build["validate"]
        data = dict(warm=dict(charged_bytes=500, resident_bytes=200, supervisor=dict(cpu_ns=1)),
                    loaded=dict(charged_bytes=560, resident_bytes=300, supervisor=dict(cpu_ns=70)),
                    drained=dict(charged_bytes=500, supervisor=dict(cpu_ns=101)),
                    result=dict(spawn_ns=[31, 32], exit_upper_ns=[40], resume_ns=[140, 242], other_polls=[0, 0]))
        with self.assertRaisesRegex(ValueError, "incomplete exit"):
            validate(data, "children", 2)
        data["result"].update(exit_upper_ns=[40, 42], other_polls=[1, 0])
        with self.assertRaisesRegex(ValueError, "another child"):
            validate(data, "children", 2)
        data["result"]["other_polls"] = [0, 0]
        data["drained"]["charged_bytes"] = 501
        with self.assertRaisesRegex(ValueError, "charge remained"):
            validate(data, "children", 2)

    def test_cpu_attribution_keeps_unassigned_time_and_rejects_a_replaced_worker(self):
        def snapshot(cpu, root, worker):
            return dict(supervisor=dict(cpu_ns=cpu, tasks={"2": dict(cpu_ns=root), "3": dict(cpu_ns=worker)}))

        data = dict(warm=snapshot(100, 20, 10), loaded=snapshot(190, 40, 79), drained=snapshot(221, 72, 79))
        build["supervisor_cpu"](data, 2)
        self.assertEqual(data["launch"], dict(cpu_ns=90, cpu_ns_per_child=45,
                                              thread_cpu_ns={"2": 20, "3": 69}, residual_ns=1))
        self.assertEqual(data["collection"]["residual_ns"], -1)
        self.assertEqual(data["supervisor_cpu_ns_per_child"], 60.5)
        threads = data["loaded"]["supervisor"]["tasks"]
        threads["4"] = threads.pop("3")
        with self.assertRaisesRegex(ValueError, "thread change"):
            build["supervisor_cpu"](data, 2)

    def test_command_cpu_must_fit_the_worker_time_and_the_whole_submission(self):
        data = dict(result=dict(command_cpu_ns=[30, 50], cpu_ns=dict(submit=12, spawn=75)),
                    warm=dict(supervisor=dict(tasks={"1": dict(name="probe"), "2": dict(name="rsasync-blockin"),
                                                     "3": dict(name="rsasync-blockin")})),
                    launch=dict(thread_cpu_ns={"1": 200, "2": 32, "3": 54}), trace={})
        build["command_cpu"](data, "service", 2)
        self.assertEqual(data["trace"]["spawn_outside_command_ns"], 7)
        data["launch"]["thread_cpu_ns"]["2"] = 25
        with self.assertRaisesRegex(ValueError, "workers"):
            build["command_cpu"](data, "service", 2)
        with self.assertRaisesRegex(ValueError, "incomplete"):
            build["command_cpu"](data, "service", 3)
        data["result"]["cpu_ns"] = dict(spawn=79)
        with self.assertRaisesRegex(ValueError, "exceeds"):
            build["command_cpu"](data, "floor", 2)

    def test_exit_latency_requires_one_kernel_event_for_the_right_child_inside_its_window(self):
        samples = """42/43 1.000000001: raw_syscalls:sys_enter: NR 53 (0, 0)
                     42/43 1.000000002: sched:sched_process_fork: comm=probe pid=43 child_comm=probe child_pid=85
                     42/44 1.000000003: sched:sched_process_fork: comm=probe pid=44 child_comm=probe child_pid=86
                     42/44 1.000000081: sched:sched_switch: prev_pid=44
                     85/85 1.000000111: sched:sched_process_exit: comm=probe pid=85 prio=120
                     86/86 1.000000243: sched:sched_process_exit: comm=probe pid=86 prio=120"""
        data = dict(supervisor_pid=42, warm=dict(monotonic_ns=10**9, supervisor=dict(tasks={"43": {}, "44": {}})),
                    loaded=dict(monotonic_ns=10**9 + 80, pids=[85, 86]), drained=dict(monotonic_ns=10**9 + 300),
                    result=dict(resume_ns=[10**9 + 140, 10**9 + 267], exit_upper_ns=[40, 42]))

        def read(text, clock="mono"):
            data["trace"] = dict(clock=clock, mode="profile", samples=text)
            build["kernel_exits"](data)

        read(samples)
        self.assertEqual(data["trace"]["exit_to_resume_ns"], [29, 24])
        self.assertEqual(data["trace"]["by_thread"]["launch"], {"43": {"syscall_53": 1}})
        with self.assertRaisesRegex(ValueError, "clock"):
            read(samples, "mono_raw")
        for bad in (samples.rsplit("\n", 1)[0], samples + "\n" + samples.splitlines()[-1],
                    samples.replace("42/43", "99/43"), samples.replace("pid=86 prio", "pid=87 prio"),
                    samples.replace("000000111", "000000099"), samples.replace("000000243", "000000269")):
            with self.subTest(trace=bad), self.assertRaises(ValueError):
                read(bad)
            self.assertNotIn("exit_to_resume_ns", data["trace"])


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
