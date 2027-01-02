"""A missing reply or counter must invalidate the observation."""

import ctypes as c
from itertools import accumulate, islice
import json
import os
from pathlib import Path
import runpy
import socket
import sys
import time
import unittest

recorder = runpy.run_path(str(Path(__file__).with_name("record.py")))
build = runpy.run_path(str(Path(__file__).with_name("build.py")))
comparison = runpy.run_path(str(Path(__file__).with_name("compare-build.py")))


def build_records():
    for count in (1, 64, 1024):
        pids = list(range(10, count + 10))
        children = [dict(pid=pid, start_ticks=pid, child_elapsed_ticks=0, footprint_bytes=2) for pid in pids]
        exits = [3000 + i * 100 for i in range(count)]
        totals = list(accumulate(end - pid for end, pid in zip(exits, pids)))
        for traced in (False, True):
            for i in range(24):
                candidate = i % 4 in (0, 3)
                mode = "children" if candidate else "floor"
                # Six direct spawns cost half as much and six cost twice as much.
                spawn = 100 if candidate else (50 if i < 12 else 200)
                memory = 3800 if i < 12 else 4200
                result = dict(spawn_ns=[1 if traced else spawn] * count,
                              reaps=[[pid, end] for pid, end in zip(pids, totals)] if traced else [])
                if candidate:
                    result.update(resume_ns=[t + 50 for t in exits], exit_upper_ns=[80] * count,
                                  other_polls=[0] * count)
                else:
                    result.update(backend="Kqueue", event_ns=[25 if traced else 500] * count)
                parent = dict(pid=2, timebase=[1, 1], child_elapsed_ticks=0, threads=6 if count == 1024 else 5,
                              footprint_bytes=1)
                loaded = 1 + count * (memory + 1)
                data = dict(plan="R812", reference="174cf0e", status=0, errors=[], workload=mode,
                            command=["probe", "build", mode, "kqueue", str(count)], backend="kqueue",
                            revision="test", executable="probe", os="Darwin", kernel="test", arch="arm64",
                            boot_id="test", cpus=4, features="test", rustc="test", supervisor_pid=2,
                            started=f"2026-01-01T00:00:{i:02d}.{count:04d}{int(traced)}+00:00", result=result,
                            stdout=json.dumps(result),
                            warm=dict(phase="warm", children=[], pids=[], tree_bytes=1,
                                      supervisor=dict(parent, cpu_ns=1), charged_bytes=1, resident_bytes=1,
                                      monotonic_ns=1),
                            loaded=dict(phase="loaded", supervisor=dict(parent, cpu_ns=50, footprint_bytes=loaded),
                                        charged_bytes=count + 1, tree_bytes=loaded + 2 * count,
                                        resident_bytes=loaded, monotonic_ns=2000,
                                        pids=pids, children=children),
                            drained=dict(phase="drained", children=[], pids=[], resident_bytes=1, tree_bytes=1,
                                         supervisor=dict(parent, child_elapsed_ticks=totals[-1],
                                                         cpu_ns=501 if traced and candidate else 101),
                                         charged_bytes=1, monotonic_ns=exits[-1] + 200))
                if traced:
                    data["trace"] = dict(mode="exits")
                yield data


class Evidence(unittest.TestCase):
    def test_a_fast_test_command_must_have_run_each_case_and_cleaned_each_tree(self):
        probe = runpy.run_path(str(Path(__file__).with_name("sr.py")))
        expected = {"one", "two"}
        build = dict(type="build", compiled=0)
        one = dict(type="case", name="one", outcome="passed", status="exit 0", reused=None)
        two = dict(one, name="two")
        totals = dict(type="tests", passed=2, executed=2, reused=0)
        probe["check"]([build, one, two, totals], expected, False)
        for bad in (dict(name="one"), dict(outcome="failed"), dict(status="exit 1"), dict(reused="prior")):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                probe["check"]([build, one, two | bad, totals], expected, False)
        for rows in ([build, one, totals], [dict(build, compiled=1), one, two, totals],
                     [build, one, two, dict(totals, executed=1)]):
            with self.assertRaises(ValueError):
                probe["check"](rows, expected, False)
        process = dict(cat="process", name="many0-test", dur=5, args=dict(cleaned=True, status="Exited(0)"))
        probe["cleanup"]([process] * 3, "many0", 2)
        with self.assertRaises(ValueError):
            probe["cleanup"]([process] * 2, "many0", 2)
        with self.assertRaises(ValueError):
            probe["cleanup"]([process, process, dict(process, args=dict(cleaned=False))], "many0", 2)

    def test_a_throttled_host_or_lost_reply_cannot_set_the_saturation_rate(self):
        check = runpy.run_path(str(Path(__file__).with_name("window.py")))["check"]
        row = dict(work="0", scheduled=100, requests=100, achieved=100, lag_ns=dict(p99=1200),
                   held_back=0, client_held_back=0, processes=1, client_processes=1, bursts=[])
        check(row, 1, 0)
        for change in (dict(held_back=1), dict(client_held_back=2), dict(requests=99), dict(achieved=0),
                       dict(scheduled=0, requests=0), dict(client_processes=9), dict(processes=9)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                check(dict(row, **change), 1, 0)
        late = dict(row, lag_ns=dict(p99=1_000_000))
        check(late, 1, 15)
        with self.assertRaisesRegex(ValueError, "late"):
            check(late, 1, 0)

    def test_a_mixed_window_must_complete_all_its_bursts_on_time(self):
        window = runpy.run_path(str(Path(__file__).with_name("window.py")))
        check = window["check"]
        row = dict(work="none", scheduled=100, requests=100, achieved=10, lag_ns=dict(p99=1200),
                   held_back=0, client_held_back=0, processes=0, client_processes=0, bursts=[],
                   start_ns=100_000_000, end_ns=10_100_000_000)
        check(row, 10, 0)
        for work, size in (("cpu", 0), ("io", 838_860_800), ("both", 419_430_400)):
            lines = ["listening on 0.0.0.0:7000"]
            for i in range(51):
                due = i * 200_000_000
                sent, read = (due + 80_000_000, due + 90_000_000) if size else (0, 0)
                lines.append(f"burst {i} {due} {due + 100} {sent} {read} {due + 100_000_000} {size}")
            bursts = window["bursts"](lines)
            # The first completion counts. The one exactly at the end belongs to the next window.
            check(dict(row, work=work, bursts=bursts), 10, 0)
            with self.assertRaisesRegex(ValueError, "burst"):
                check(dict(row, bursts=bursts), 10, 0)
            for bad in (dict(end_ns=99_999_999), dict(end_ns=200_000_000), dict(id=1),
                        dict(read_ns=110_000_000), dict(bytes=size - 131_072)):
                with self.subTest(work=work, bad=bad), self.assertRaisesRegex(ValueError, "burst"):
                    check(dict(row, work=work, bursts=[bursts[0] | bad, *bursts[1:]]), 10, 0)
            for wrong in ([], bursts[1:], [*bursts, bursts[0]]):
                with self.assertRaisesRegex(ValueError, "burst"):
                    check(dict(row, work=work, bursts=wrong), 10, 0)

    @unittest.skipUnless(os.name == "posix", "perf uses a Unix pipe")
    def test_mixed_counters_need_a_complete_reply_to_each_command(self):
        acknowledge = runpy.run_path(str(Path(__file__).with_name("mixed.py")))["acknowledge"]
        reader, writer = os.pipe()
        with os.fdopen(reader, "rb", buffering=0) as pipe:
            with os.fdopen(writer, "wb") as output:
                output.write(b"ack\n\0ack\n\0ack\n")
            acknowledge(pipe, "enable")
            acknowledge(pipe, "disable")
            with self.assertRaisesRegex(ValueError, "disable"):
                acknowledge(pipe, "disable")

    def test_mixed_cost_needs_the_full_cpu_set_and_the_connections_must_drain(self):
        check = runpy.run_path(str(Path(__file__).with_name("mixed.py")))["check"]
        warm = dict(at_ns=10, end_ns=20, connected=0, socket_count=0, socket_queue_bytes=0,
                    pss_bytes=2000, charged_bytes=1100, threads=9)
        loaded = dict(warm, at_ns=5_000_000_000, end_ns=5_000_100_000, connected=1000, socket_count=1000)
        drained = dict(warm, at_ns=11_000_000_000, end_ns=11_000_100_000)
        row = dict(work="none", server="mixed", requests=600000, scheduled=600000, verified=660000,
                   offered=60000, achieved=60000, connections=1000, workers=15, bytes=1024,
                   start_ns=100, end_ns=10_000_000_100,
                   processes=1, client_processes=1, held_back=0, client_held_back=0, log="", bursts=[],
                   lag_p99_ns_by_half=[12000, 11000],
                   lag_ns=dict(p99=12000), slices=dict(count=500, ms=20),
                   latency_ns=dict(p999=410000), after_offer_ns=dict(p999=402000))
        memory = dict(row, warm=warm, loaded=loaded, drained=drained)
        perf = dict(row, enable_ns=200, disable_ns=10_000_000_200,
                    counter_command=["perf", "stat", "-A", "-C", "0-7"],
                    counters="".join(f"CPU{i};{n};;instructions:{mode};10000000000;100\n"
                                     for i in range(8) for mode, n in [("u", 1700), ("k", 2900)]))
        self.assertEqual(sum(check(perf, 60000).values()), 36800)
        check(memory, 60000, None)
        for bad in (dict(loaded=loaded), dict(enable_ns=99), dict(counter_command=["perf", "stat", "-p", "42"]),
                    dict(counter_command=["perf", "stat", "-C", "0-6"]),
                    dict(counters="\n".join(perf["counters"].splitlines()[:-1])),
                    dict(counters=perf["counters"].replace("10000000000", "5000000000", 1))):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                check(perf | bad, 60000)
        for bad in (dict(enable_ns=200), dict(loaded=dict(loaded, connected=999)),
                    dict(verified=599999), dict(lag_p99_ns_by_half=[12000, 120000]),
                    dict(drained=dict(drained, socket_count=1)), dict(warm=dict(warm, charged_bytes=0)),
                    dict(drained=dict(drained, at_ns=80))):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                check(memory | bad, 60000, None)

    def test_udp_verdict_needs_coalesced_delivery_and_every_verified_segment(self):
        check = runpy.run_path(str(Path(__file__).with_name("udp.py")))["check"]
        row = dict(burst="gro", rate=10, window=30, warmup=5, mode="multi", active=dict(drops=0),
                   ready=dict(backend="IoUring", shot="Multi", charged_bytes=40),
                   senders=[dict(sent=11200, lag_p99_ns_by_half=[5000, 7000])],
                   result=dict(verified=11200, measured=9600, charged_bytes=40, drain_ns=0,
                               completions=[0] * 31 + [350], p99=100, p999=120))
        check(row, 1, True)
        for bad, reason in [(dict(completions=[11200] + [0] * 31), "GRO"),
                            (dict(completions=[0] * 31 + [349]), "segments"),
                            (dict(measured=11200), "measured count")]:
            with self.assertRaisesRegex(ValueError, reason):
                check(dict(row, result=dict(row["result"], **bad)), 1, True)

    def test_udp_cpu_savings_cannot_override_a_tail_loss_or_an_incomplete_series(self):
        compare = runpy.run_path(str(Path(__file__).with_name("udp.py")))["compare"]
        base = dict(cpu_ns=10, bytes_per_core_s=120000000000, p999=100, socket=0)
        faster = dict(base, cpu_ns=8, bytes_per_core_s=150000000000)
        self.assertTrue(compare([(faster, base)] * 12)["qualifies"])
        loss = compare([(dict(faster, p999=120), base)] * 12)
        self.assertFalse(loss["qualifies"])
        self.assertEqual(loss["metrics"]["p999"]["outcome"], "loss")
        with self.assertRaisesRegex(ValueError, "twelve"):
            compare([(faster, base)] * 11)

    def test_a_missing_or_reordered_pair_cannot_give_a_comparison(self):
        rows = [dict(started=i, mode="children" if i % 4 in (0, 3) else "floor") for i in range(24)]
        with self.assertRaisesRegex(ValueError, "twelve"):
            comparison["paired"](rows[:-2])
        rows[2]["started"], rows[3]["started"] = 3, 2
        with self.assertRaisesRegex(ValueError, "alternating"):
            comparison["paired"](rows)

    def test_the_event_floor_must_use_the_same_host_and_driver(self):
        rows = build_records()
        first, second = next(rows), next(rows)
        with self.assertRaisesRegex(ValueError, "hosts"):
            comparison["compare"]([first, dict(second, boot_id="another")])
        with self.assertRaisesRegex(ValueError, "duplicate"):
            comparison["compare"]([first, first])
        second["result"]["backend"] = "Epoll"
        with self.assertRaisesRegex(ValueError, "driver"):
            comparison["compare"]([first, second])

    def test_a_cached_total_cannot_hide_growth_or_a_missing_child(self):
        data = next(build_records())
        loaded = data["loaded"]
        for change in (dict(resident_bytes=1), dict(tree_bytes=1), dict(children=[])):
            with self.assertRaisesRegex(ValueError, "loaded"):
                comparison["observation"](dict(data, loaded=dict(loaded, **change)), 1)
        with self.assertRaisesRegex(ValueError, "output"):
            comparison["observation"](dict(data, stdout="{}"), 1)

    def test_a_reservation_before_warmup_cannot_hide_growth_at_first_use(self):
        def reserved():
            for row in build_records():
                if row["workload"] == "children":
                    for phase in ("warm", "loaded", "drained"):
                        row[phase]["charged_bytes"] += 8 << 20
                    row["loaded_gap_bytes_per_child"] = 0
                yield row

        cell = comparison["compare"](reserved())["cells"][1024]
        self.assertFalse(cell["memory_pass"])
        self.assertGreater(cell["uncharged_upper_bytes_per_child"], 4096)
        self.assertAlmostEqual(cell["loaded_gap_upper_bytes_per_child"], cell["uncharged_upper_bytes_per_child"] - 8192)

    def test_only_kernel_exits_use_traced_records_and_each_pair_has_one_vote(self):
        report = comparison["compare"](build_records())
        self.assertFalse(report["equal_threads"])
        for count, cell in report["cells"].items():
            self.assertEqual(cell["cpu"]["outcome"], "pass")
            self.assertAlmostEqual(cell["exit_to_resume"]["r"], 0.5)
            self.assertEqual(cell["exit_to_resume"]["outcome"], "loss")
            self.assertEqual(cell["spawn"]["outcome"], "inconclusive")
            self.assertAlmostEqual(cell["spawn"]["r"], 1)
            self.assertAlmostEqual(cell["spawn"]["high"], 1.5840594373)
            self.assertEqual(cell["memory_pass"], count == 1)

    def test_windows_cpu_uses_cycles_even_when_the_time_counter_advances(self):
        rows = []
        records = list(islice(build_records(), 24))
        for data in records:
            data.update(os="Windows", backend="iocp")
            data["command"][3] = "iocp"
            direct = data["workload"] == "floor"
            if direct:
                data["result"]["backend"] = "Iocp"
                data["stdout"] = json.dumps(data["result"])
            # The direct command takes half as many cycles. Only its clock advances.
            for phase, cycles in zip(("warm", "loaded", "drained"), (10, 40, 90), strict=True):
                for sample in [data[phase]["supervisor"], *data[phase]["children"]]:
                    sample["private_working_set_bytes"] = sample["footprint_bytes"]
                data[phase]["supervisor"].update(cpu_cycles=cycles if direct else 2 * cycles,
                                                cpu_ns=15_625_000 if direct and phase == "drained" else 0)
            rows.append(comparison["observation"](data, 1))
        report = comparison["ratio"](comparison["paired"](rows), "cpu_cycles")
        self.assertAlmostEqual(report["r"], 0.5)
        self.assertEqual(report["candidate_cycles"], 160)
        self.assertEqual(report["floor_cycles"], 80)
        self.assertNotIn("candidate_ns", report)
        data = records[1]
        data["drained"]["supervisor"]["cpu_cycles"] = data["loaded"]["supervisor"]["cpu_cycles"]
        with self.assertRaisesRegex(ValueError, "collection"):
            comparison["observation"](data, 1)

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

    def test_later_drains_cannot_hide_retained_memory_by_resetting_the_baseline(self):
        def batch(warm, drained):
            supervisor = dict(threads=2, tasks=["10", "11"])
            return dict(warm=dict(supervisor=supervisor, tree_bytes=warm, charged_bytes=400),
                        loaded=dict(supervisor=supervisor, tree_bytes=2000, charged_bytes=600),
                        drained=dict(supervisor=supervisor, tree_bytes=drained, charged_bytes=400))

        check = build["check_drain"]
        first, second = batch(1000, 1500), batch(1500, 1480)
        check(first, second)
        self.assertEqual(second["idle_delta_bytes"], 480)
        second["warm"]["charged_bytes"] = second["drained"]["charged_bytes"] = 410
        with self.assertRaisesRegex(ValueError, "charge changed"):
            check(first, second)
        replaced = batch(1500, 1480)
        replaced["warm"]["supervisor"]["tasks"] = ["10", "12"]
        with self.assertRaisesRegex(ValueError, "replaced"):
            check(first, replaced)
        for record, worker in ((first, "11"), (replaced, "12")):
            supervisor = record["warm"]["supervisor"]
            del supervisor["tasks"]
            supervisor["thread_names"] = {"10": "", worker: "rsasync-blocking"}
        with self.assertRaisesRegex(ValueError, "replaced"):
            check(first, replaced)

    def test_supervisor_cpu_rejects_a_replaced_worker(self):
        def snapshot(cpu, *tasks):
            return dict(supervisor=dict(cpu_ns=cpu, tasks=tasks))

        data = dict(warm=snapshot(100, "2", "3"), loaded=snapshot(190, "2", "3"), drained=snapshot(221, "2", "3"))
        build["supervisor_cpu"](data, 2)
        self.assertEqual(data["launch"], dict(cpu_ns=90, cpu_ns_per_child=45))
        self.assertEqual(data["supervisor_cpu_ns_per_child"], 60.5)
        data["loaded"] = snapshot(190, "2", "4")
        with self.assertRaisesRegex(ValueError, "thread change"):
            build["supervisor_cpu"](data, 2)

    def test_windows_exit_requires_the_loaded_process_and_its_own_release_window(self):
        # The Unix epoch plus one second in 100 ns units.
        base = 116_444_736_010_000_000
        child = dict(pid=85, start_ticks=base)
        data = dict(warm=dict(utc_ns=999_999_000), loaded=dict(utc_ns=1_000_001_000, pids=[85], children=[child]),
                    drained=dict(utc_ns=1_000_010_000), result=dict(resume_ns=[1_000_008_000], exit_upper_ns=[4000]))

        def read(pid, start, end):
            data["trace"] = dict(mode="exits", source="GetProcessTimes", clock="FILETIME", times=[[pid, start, end]])
            build["windows_exits"](data)

        read(85, base, base + 61)
        self.assertEqual(data["trace"]["exit_to_resume_ns"], [1900])
        for bad in [(86, base, base + 61), (85, base + 1, base + 61), (85, base, base + 39), (85, base, base + 81)]:
            with self.subTest(times=bad), self.assertRaises(ValueError):
                read(*bad)
            self.assertNotIn("exit_to_resume_ns", data["trace"])

    @unittest.skipUnless(sys.platform == "darwin", "requires macOS resource accounting")
    def test_mac_exit_matches_the_kernel_timestamp_saved_before_reap(self):
        def sample(*pids):
            return dict(build["snapshot"](os.getpid(), pids), pids=pids,
                        monotonic_ns=time.clock_gettime_ns(time.CLOCK_UPTIME_RAW))

        warm = sample()
        with recorder["process"]("/bin/cat", stdin=-1) as child:
            loaded = sample(child.pid)
            child.stdin.close()
            os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT)
            # Read the exit tick directly from the child's rusage_info_v0 while its status is available.
            usage = (c.c_uint64 * 12)()
            self.assertEqual(c.CDLL(None).proc_pid_rusage(child.pid, 0, usage), 0)
            self.assertEqual(child.wait(timeout=5), 0)
        drained = sample()
        reaped = drained["supervisor"]["child_elapsed_ticks"]
        data = dict(warm=warm, loaded=loaded, drained=drained, result=dict(reaps=[[child.pid, reaped]]))
        build["mac_exits"](data)
        numer, denom = loaded["supervisor"]["timebase"]
        self.assertEqual(data["trace"]["exit_ns"], [usage[11] * numer // denom])

    def test_mac_exit_uses_only_the_reaped_child_and_converts_the_absolute_tick_once(self):
        def observation(samples):
            parent = dict(timebase=[125, 3], child_elapsed_ticks=50)
            children = [dict(pid=85, start_ticks=26, child_elapsed_ticks=0),
                        dict(pid=86, start_ticks=29, child_elapsed_ticks=0)]
            return dict(warm=dict(monotonic_ns=1000, supervisor=parent),
                        loaded=dict(monotonic_ns=1300, supervisor=parent, children=children, pids=[85, 86]),
                        drained=dict(monotonic_ns=2400, supervisor=dict(parent, child_elapsed_ticks=85)),
                        result=dict(reaps=samples, resume_ns=[1700, 2300], exit_upper_ns=[100, 250]))

        # The kernel exit ticks are 39 and 51. The parent already collected 50 ticks before the batch.
        data = observation([[85, 63], [86, 85]])
        build["mac_exits"](data)
        self.assertEqual(data["trace"]["exit_ns"], [1625, 2125])
        self.assertEqual(data["trace"]["exit_to_resume_ns"], [75, 175])
        for samples in ([[85, 63]], [[86, 63], [85, 85]], [[85, 50], [86, 85]],
                        [[85, 63], [86, 87]], [[85, 62], [86, 85]]):
            data = observation(samples)
            with self.subTest(samples=samples), self.assertRaises(ValueError):
                build["mac_exits"](data)
            self.assertNotIn("exit_to_resume_ns", data.get("trace", {}))

    def test_exit_latency_requires_one_kernel_event_for_the_right_child_inside_its_window(self):
        samples = """42/43 1.000000002: sched:sched_process_fork: comm=probe pid=43 child_comm=probe child_pid=85
                     42/44 1.000000003: sched:sched_process_fork: comm=probe pid=44 child_comm=probe child_pid=86
                     85/85 1.000000111: sched:sched_process_exit: comm=probe pid=85 prio=120
                     86/86 1.000000243: sched:sched_process_exit: comm=probe pid=86 prio=120"""
        filters = ["common_pid == 43 || common_pid == 44", 'comm == "probe"']
        data = dict(supervisor_pid=42, warm=dict(monotonic_ns=10**9, supervisor=dict(tasks=["43", "44"])),
                    loaded=dict(monotonic_ns=10**9 + 80, pids=[85, 86]), drained=dict(monotonic_ns=10**9 + 300),
                    result=dict(resume_ns=[10**9 + 140, 10**9 + 267], exit_upper_ns=[40, 42]))

        def read(text, clock="mono", rules=filters):
            data["trace"] = dict(clock=clock, mode="exits", samples=text, filters=rules)
            build["kernel_exits"](data)

        read(samples)
        self.assertEqual(data["trace"]["exit_to_resume_ns"], [29, 24])
        for rules in (None, ["common_pid == 43", filters[1]]):
            with self.subTest(filters=rules), self.assertRaises(ValueError):
                read(samples, rules=rules)
        with self.assertRaisesRegex(ValueError, "clock"):
            read(samples, "mono_raw")
        for bad in (samples.rsplit("\n", 1)[0], samples + "\n" + samples.splitlines()[-1],
                    samples + "\n42/44 1.000000081: sched:sched_switch: prev_pid=44",
                    samples.replace("42/43", "99/43"), samples.replace("pid=86 prio", "pid=87 prio"),
                    samples.replace("pid=44 child", "pid=43 child"),
                    samples.replace("comm=probe pid=86", "comm=other pid=86"),
                    samples.replace("000000111", "000000099"), samples.replace("000000243", "000000269")):
            with self.subTest(trace=bad), self.assertRaises(ValueError):
                read(bad)
            self.assertNotIn("exit_to_resume_ns", data["trace"])


def reject_bad_echoes(probe):
    """Reject a lost, partial, corrupt or replayed reply in the real client."""
    for size, end, cause in [(1024, b"", "replies outstanding"), (1024, b"Z", "in a reply"),
                             (1024, bytes(1024), "differs"), (17, None, "differs"), (4095, None, "differs")]:
        rate = "saturate" if size == 4095 else "30"
        with socket.create_server(("127.0.0.1", 0)) as listener:
            listener.settimeout(8)
            port = listener.getsockname()[1]
            with recorder["process"](probe, "client", "--target", f"127.0.0.1:{port}",
                                     "--workers", "1", "--connections", "1", "--rate", rate,
                                     "--warmup", "0", "--window", "1", "--seed", "1",
                                     *([] if size == 1024 else ["--bytes", str(size)]),
                                     stdout=-1, stderr=-1) as client:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(8)
                    with peer.makefile("rb") as stream:
                        if rate == "saturate":
                            first = stream.read(size)
                            peer.sendall(first)
                            requests = first + stream.read(size)
                        else:
                            requests = stream.read(size * 128)
                    if len(requests) < 2 * size or len(requests) % size:
                        raise ValueError("the client did not send complete requests")
                    # Replay the previous complete frame. A fixed payload would hide this defect.
                    prefix = b"" if rate == "saturate" else requests[:-size]
                    peer.sendall(prefix + (requests[-2 * size:-size] if end is None else end))
                stdout, stderr = client.communicate(timeout=5)
                if not client.returncode or stdout or cause not in stderr.decode():
                    raise ValueError(f"invalid echo verdict {stdout!r} {stderr!r}")
                print("rejected", cause)


if __name__ == "__main__":
    if len(sys.argv) == 2 and Path(sys.argv[1]).is_file():
        reject_bad_echoes(sys.argv[1])
    else:
        unittest.main()
