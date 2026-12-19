"""A missing reply or counter must invalidate the observation."""

import ctypes as c
from array import array
from io import BytesIO
from itertools import accumulate, islice
import os
from pathlib import Path
import runpy
import socket
import struct
import sys
import time
import unittest

recorder = runpy.run_path(str(Path(__file__).with_name("record.py")))
build = runpy.run_path(str(Path(__file__).with_name("build.py")))
comparison = runpy.run_path(str(Path(__file__).with_name("compare-build.py")))


def build_records():
    for count in (1, 64, 1024):
        pids = list(range(10, count + 10))
        children = [dict(pid=pid, start_ticks=pid, child_elapsed_ticks=0) for pid in pids]
        exits = [3000 + i * 100 for i in range(count)]
        totals = list(accumulate(end - pid for end, pid in zip(exits, pids)))
        for traced in (False, True):
            for i in range(24):
                candidate = i % 4 in (0, 3)
                mode = "children" if candidate else "floor"
                # Six direct spawns cost half as much and six cost twice as much.
                spawn = 100 if candidate else (50 if i < 12 else 200)
                memory = 3800 if i < 12 else 4200
                result = dict(cpu_ns={}, spawn_ns=[1 if traced else spawn] * count,
                              reaps=list(zip(pids, totals)) if traced else [])
                if candidate:
                    result.update(resume_ns=[t + 50 for t in exits], exit_upper_ns=[80] * count,
                                  other_polls=[0] * count)
                else:
                    result.update(backend="Kqueue", event_ns=[25 if traced else 500] * count)
                parent = dict(timebase=[1, 1], child_elapsed_ticks=0, threads=6 if count == 1024 else 5)
                data = dict(plan="R812", reference="174cf0e", status=0, errors=[], workload=mode,
                            command=["probe", "build", mode, "kqueue", str(count)], backend="kqueue",
                            revision="test", executable="probe", os="Darwin", kernel="test", arch="arm64",
                            boot_id="test", cpus=4, features="test", rustc="test", supervisor_pid=2,
                            started=f"2026-01-01T00:00:{i:02d}.{count:04d}{int(traced)}+00:00", result=result,
                            warm=dict(supervisor=dict(parent, cpu_ns=1), charged_bytes=1, resident_bytes=1,
                                      monotonic_ns=1),
                            loaded=dict(supervisor=dict(parent, cpu_ns=50), charged_bytes=count + 1,
                                        resident_bytes=1 + count * (memory + 1), monotonic_ns=2000,
                                        pids=pids, children=children),
                            drained=dict(supervisor=dict(parent, child_elapsed_ticks=totals[-1],
                                                         cpu_ns=501 if traced and candidate else 101),
                                         charged_bytes=1, monotonic_ns=exits[-1] + 200))
                if traced:
                    data["trace"] = dict(mode="exits")
                yield data


class Evidence(unittest.TestCase):
    def test_udp_recorder_distinguishes_a_replayed_block_from_a_missing_or_reordered_seek(self):
        check = runpy.run_path(str(Path(__file__).with_name("udp-recorder.py")))["check_seeks"]
        row = dict(source=3, perf_stats="SAMPLE events: 5")
        records = struct.pack("<10Q", 10, 1, 20, 2, 10, 1, 20, 2, 30, 3)
        decoded = array("Q", [10, 10, 20, 20, 30])
        check(row, records, decoded)
        self.assertEqual(row["first_replay"], dict(offset=1, ns=10))
        self.assertEqual(row["replayed"], 2)
        for bad in (records[:-16], records[16:], records[:32] + struct.pack("<Q", 15) + records[40:]):
            with self.assertRaisesRegex(ValueError, "seek"):
                check(row.copy(), bad, decoded)
        with self.assertRaisesRegex(ValueError, "decoding"):
            check(row, records, decoded[1:])

    def test_udp_recording_keeps_replays_in_file_order_without_kernel_addresses(self):
        udp = runpy.run_path(str(Path(__file__).with_name("udp.py")))
        # PERF_SAMPLE_IDENTIFIER, IP, TID, TIME, CPU and RAW. The two headers contain no samples.
        header = bytearray(184)
        struct.pack_into("<8s5Q", header, 0, b"PERFILE2", 104, 80, 104, 80, 184)
        struct.pack_into("<II16xQ", header, 104, 2, 64, 0x10487)
        def completion(ns, token):
            return struct.pack("<IHH5QIH6xQQQiI4x", 9, 0, 96, 11, 22, 33, ns, 3, 44, 71,
                               0xffff0011, 0xffff0022, token, 38400, 0x10001)
        first = completion(310, 29)
        second = completion(320, 41)
        records = first + second + struct.pack("<IHH", 68, 0, 8) + first + second
        struct.pack_into("<Q", header, 48, len(records))
        out = BytesIO()
        counts = udp["binary_events"](header + records, {71: udp["COMPLETE"]}, out)
        self.assertEqual(counts, {"io_uring:io_uring_complete": 4})
        self.assertEqual(list(struct.iter_unpack("<QQiI", out.getvalue())),
                         [(310, 29, 38400, 65537), (320, 41, 38400, 65537)] * 2)
        for bad in (records[:-1], bytes(8) + records[8:], struct.pack("<IHH", 2, 0, 8) + records[8:]):
            with self.assertRaises(ValueError):
                udp["binary_events"](header + bad, {71: udp["COMPLETE"]}, BytesIO())

    def test_udp_counts_locate_a_capture_or_reader_error_even_when_both_perf_commands_agree(self):
        udp = runpy.run_path(str(Path(__file__).with_name("udp.py")))
        complete = udp["COMPLETE"]
        counts = dict(zip(udp["RECEIVER_EVENTS"], (10, 4, 4, 5), strict=True))
        stats = "".join(f"{name} stats:\n    SAMPLE events:    {n}\n" for name, n in counts.items())
        row = dict(binary_counts=counts, perf_stats=stats, decoded_counts=counts,
                   counts={complete: 5}, result=dict(completions=[0] * 31 + [5]))
        check = udp["check_events"]
        check(row)
        with self.assertRaisesRegex(ValueError, "tracepoint"):
            check(dict(row, counts={complete: 4}))
        for key in ("binary_counts", "decoded_counts"):
            with self.assertRaisesRegex(ValueError, "binary"):
                check(dict(row, **{key: {**counts, "sched:sched_switch": 9}}))
        with self.assertRaisesRegex(ValueError, "binary"):
            check(dict(row, perf_stats=stats.replace("    10", "    9")))

    def test_udp_keepalive_comparison_rejects_reconnects_and_missing_updates(self):
        read = runpy.run_path(str(Path(__file__).with_name("udp.py")))["idle_updates"]
        log = ("fresh 17 0 101.200000 101.210000\n"
               "persistent 19 0 131.640000 131.650000\n"
               "persistent 19 1 161.724301 161.734301\n"
               "close 19 2 191.800000 191.810000\n"
               "fresh 23 0 222.200000 222.210000\n")
        offset = 100_000_000_035
        self.assertEqual(read(log, offset)[2]["start_ns"], 61_724_300_965)
        with self.assertRaisesRegex(ValueError, "session changed"):
            read(log.replace("19 1 ", "21 0 "), offset)
        with self.assertRaisesRegex(ValueError, "missed idle update"):
            read(log.replace("persistent 19 1 161.724301 161.734301\n", ""), offset)
        with self.assertRaisesRegex(ValueError, "new SSH session"):
            read(log.replace("fresh 23", "fresh 19"), offset)

    def test_udp_tail_uses_the_same_bursts_and_stops_at_verification_even_during_send(self):
        udp = runpy.run_path(str(Path(__file__).with_name("udp.py")))
        row = dict(rate=1000, warmup=1, window=1, bound=dict(start_ns=7),
                   senders=[dict(lag_max_ns=150)], result=dict(p999=90), trace="timestamps")
        sends, receives = bytearray(), bytearray()
        # The slowest send returns after verification of a fast burst.
        offsets = {42: (80, 90, 100), 500: (25, 125, 90), 900: (1, 150, 5)}
        for index in range(1000):
            due = 1_000_000_007 + index * 1_000_000
            begin, returned, verified = offsets.get(index, (1, 3, 5))
            sends.extend(struct.pack("<QQ", due + begin, due + returned))
            receives.extend(struct.pack("<Q", due + verified))
        parts = udp["latency_parts"](row, sends, receives)
        self.assertEqual(parts["tail_mean_ns"], dict(before_send=52.5, inside_send=37.5, after_send=5))
        self.assertEqual(parts["tail_verified_before_return"], 1)
        with self.assertRaisesRegex(ValueError, "incomplete"):
            udp["latency_parts"](row, sends, receives[8:])
        with self.assertRaisesRegex(ValueError, "inconsistent"):
            udp["latency_parts"](row, sends, bytes(8) + receives[8:])
        with self.assertRaisesRegex(ValueError, "p99.9"):
            udp["latency_parts"](dict(row, result=dict(p999=100)), sends, receives)
        with self.assertRaisesRegex(ValueError, "cannot qualify"):
            udp["metrics"](row)

    def test_udp_gaps_count_only_the_worker_time_on_each_side_of_the_matching_completion(self):
        parts = runpy.run_path(str(Path(__file__).with_name("udp.py")))["latency_parts"]
        row = dict(rate=2, warmup=1, window=1, worker_tid=17, worker_cpu=3, bound=dict(start_ns=1_000_000_000),
                   senders=[dict(lag_max_ns=50)], result=dict(p999=160))
        sends = struct.pack("<4Q", 2_000_000_010, 2_000_000_050, 2_500_000_010, 2_500_000_040)
        receives = struct.pack("<2Q", 2_000_000_060, 2_500_000_160)

        def switch(time, prev, next_tid):
            names = {0: "swapper/3", 17: "rsasync-local-0", 41: "other task", 49: "kworker/3:1"}
            return (f"{prev} [003] {time}: sched:sched_switch: prev_comm={names[prev]} prev_pid={prev} "
                    f"prev_prio=120 prev_state=R+ ==> next_comm={names[next_tid]} next_pid={next_tid} next_prio=120")

        # Two warmup bursts. The first measured completion precedes send return.
        samples = [switch("0.900000000", 0, 17),
                   "17 [003] 1.100000000: io_uring:io_uring_complete:",
                   "17 [003] 1.600000000: io_uring:io_uring_complete:",
                   "17 [003] 2.000000030: io_uring:io_uring_complete:",
                   switch("2.000000070", 17, 0),
                   "28 [002] 2.500000020: sched:sched_waking:",
                   "0 [003] 2.500000050: sched:sched_wakeup:",
                   switch("2.500000055", 0, 41),
                   switch("2.500000070", 41, 49),
                   "-1 [003] 2.500000080: sched:sched_switch: kworker/3:1:49 [120] X ==> rsasync-local-0:17 [120]",
                   "17 [003] 2.500000100: io_uring:io_uring_complete:",
                   switch("2.500000110", 17, 41),
                   switch("2.500000140", 41, 17)]
        result = parts(row, sends, receives, samples)
        gap, = result["gaps"]
        self.assertEqual(gap["before_ns"], dict(scheduled=30, before_waking=499_999_950, waking=30,
                                                 runnable=30, off_without_wake=0))
        self.assertEqual(gap["after_ns"], dict(scheduled=30, before_waking=0, waking=0,
                                                runnable=0, off_without_wake=30))
        # Send returns while the wake is in progress. Only its last 10 ns count in the tail.
        self.assertEqual(result["tail_after_send_ns"]["before_completion"],
                         dict(scheduled=20, before_waking=0, waking=10, runnable=30, off_without_wake=0))
        self.assertEqual(result["tail_after_send_ns"]["after_completion"], gap["after_ns"])
        self.assertEqual(gap["runnable_by_thread_ns"], {"0:swapper/3": 5, "41:other task": 15, "49:kworker/3:1": 10})
        # A later return excludes the idle thread and part of the next thread's interval.
        late = sends[:-8] + struct.pack("<Q", 2_500_000_064)
        clipped = parts(dict(row, senders=[dict(lag_max_ns=64)]), late, receives, samples)
        self.assertEqual(clipped["tail_runnable_by_thread_ns"], {"41:other task": 6, "49:kworker/3:1": 10})
        # The request can start before the worker leaves the CPU.
        race = samples[:4] + ["28 [002] 2.000000065: sched:sched_waking:", samples[4]] + samples[6:]
        before = parts(row, sends, receives, race)["gaps"][0]["before_ns"]
        self.assertEqual(before, dict(scheduled=30, before_waking=0, waking=499_999_980,
                                      runnable=30, off_without_wake=0))
        for index, replacement, reason in [(1, [], "completion count"), (4, [], "CPU switch"),
                                           (5, ["PERF_RECORD_LOST 1"], "lost"),
                                           (8, [], "CPU switch"),
                                           (8, [samples[8]] * 2, "CPU switch at 2500000070 ns, running 49, saw 41 to 49"),
                                           (8, [samples[8].replace("[003]", "[002]")], "outside UDP worker CPU"),
                                           (8, [samples[8].replace("prev_pid=41", "prev_pid=0")], "invalid UDP switch"),
                                           (10, ["17 [003] 2.500000170: io_uring:io_uring_complete:"], "timestamp"),
                                           (10, ["41 [003] 2.500000100: io_uring:io_uring_complete:"], "outside UDP worker")]:
            with self.assertRaisesRegex(ValueError, reason):
                parts(row, sends, receives, samples[:index] + replacement + samples[index + 1:])
        with self.assertRaisesRegex(ValueError, "outside send and verification"):
            parts(row, sends, struct.pack("<2Q", 2_000_000_060, 2_500_000_090), samples)
        with self.assertRaisesRegex(ValueError, "off CPU"):
            parts(row, sends, struct.pack("<2Q", 2_000_000_060, 2_500_000_130), samples)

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

    def test_pool_comparison_requires_the_measured_ring_and_matched_trials(self):
        report = runpy.run_path(str(Path(__file__).with_name("compare-streams.py")))["report"]
        runs = []
        def add(stage, slots, rate, pair=0):
            reply = dict(offered=rate, achieved=rate, verified=rate, scheduled=rate, requests=rate,
                         bytes=64, connections=1024, workers=2, latency_ns=dict(p99=10, p999=20),
                         lag_p99_ns_by_half=[10, 10])
            runs.append(dict(stage=stage, mode="regions", size=64, retain=True, audit=stage == "diagnostics",
                             pair=pair, seed=628 + pair, rate=rate, exit=0, result=reply, end_slots=dict(peak=49),
                             server=["--stream-slots", str(slots)], warm=dict(pss_bytes=1, charged_bytes=1),
                             counts={"task-clock": 35000, "instructions:u": 70, "instructions:k": 30},
                             active=dict(pss_bytes=100, charged_bytes=slots * 65536), drained=dict(pss_bytes=50)))
        add("ownership", 1536, None)
        for slots in (1536, 65):
            add("diagnostics", slots, 100)
        for slots in (65, 1536):
            add("headroom", slots, 125)
        for i in range(24):
            add("trial", (65, 1536, 1536, 65)[i % 4], 100, i // 2)
        data = dict(plan="R627", errors=[], slots=1536, slot_bytes=65536, small=65, fixed=100, runs=runs)
        self.assertAlmostEqual(report(data)[100]["regions"]["charged"]["r"], 1536 / 65)
        with self.assertRaisesRegex(ValueError, "expected trial"):
            report(dict(data, runs=runs[:-1]))
        with self.assertRaisesRegex(ValueError, "invalid ring"):
            report(dict(data, runs=[runs[0], dict(runs[1], end_slots=dict(peak=2)), *runs[2:]]))
        with self.assertRaisesRegex(ValueError, "wrong workload"):
            wrong = dict(runs[-1]["result"], connections=1)
            report(dict(data, runs=[*runs[:-1], dict(runs[-1], result=wrong)]))
        runs[-1]["server"][-1] = "1536"
        with self.assertRaisesRegex(ValueError, "pool size"):
            report(data)

    def test_stream_throughput_and_tail_ratios_run_in_opposite_directions(self):
        compare = runpy.run_path(str(Path(__file__).with_name("compare-streams.py")))["compare"]
        sample = dict(throughput=100, cpu_us=5, instructions=100, pss=64, uncharged=10, p99=100)
        faster = dict(sample, throughput=120, cpu_us=4, instructions=99, pss=32, p99=110)
        pairs = [(faster, sample)] * 12
        cells = compare(pairs, "saturate")
        self.assertTrue(cells["throughput"]["win"])
        self.assertTrue(cells["cpu_us"]["win"])
        self.assertEqual(cells["pss"]["r"], 2)
        self.assertEqual(cells["p99"]["outcome"], "loss")
        self.assertNotIn("win", compare(pairs, 100)["throughput"])
        with self.assertRaisesRegex(ValueError, "twelve"):
            compare(pairs[:-1], 100)

    def test_a_fall_in_resident_bytes_neither_wins_nor_erases_a_cpu_loss(self):
        compare = runpy.run_path(str(Path(__file__).with_name("compare-streams.py")))["compare"]
        ref = dict(pss=2048, cpu_us=5, uncharged=0)
        slow = dict(ref, pss=1024, cpu_us=10)
        pairs = [(slow, ref)] * 11 + [(dict(slow, pss=-1024), ref)]
        cells = compare(pairs, 100)
        self.assertEqual(cells["pss"]["outcome"], "inconclusive")
        self.assertIsNone(cells["pss"]["r"])
        self.assertAlmostEqual(cells["pss"]["candidate"], 10240 / 12)
        self.assertEqual(cells["cpu_us"]["outcome"], "loss")

    def test_each_stream_reference_uses_its_own_lower_capacity(self):
        groups = runpy.run_path(str(Path(__file__).with_name("streams.py")))["groups"]
        capacity = dict(single=90000, regions=100000, multi=120000)
        self.assertEqual(groups(capacity), {63000: ["regions", "single"], 70000: ["regions", "multi"]})
        capacity["regions"] = 80000
        self.assertEqual(groups(capacity), {56000: ["regions", "single", "multi"]})

    def test_no_pool_waits_requires_a_running_counter(self):
        count = recorder["counters"]
        event = "io_uring:io_uring_complete"
        for raw in ("", f"0;;{event};200;0", f"<not supported>;;{event};200;100"):
            with self.assertRaises(ValueError):
                count(raw, [event], allow_zero=[event])
        self.assertEqual(count(f"0;;{event};200;100", [event], allow_zero=[event]), {event: 0})
        with self.assertRaises(ValueError):
            count("0;;instructions:u;200;100", ["instructions:u"])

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

    def test_only_kernel_exits_use_traced_records_and_each_pair_has_one_vote(self):
        report = comparison["compare"](build_records())
        self.assertFalse(report["equal_threads"])
        for cell in report["cells"].values():
            self.assertEqual(cell["cpu"]["outcome"], "pass")
            self.assertAlmostEqual(cell["exit_to_resume"]["r"], 0.5)
            self.assertEqual(cell["exit_to_resume"]["outcome"], "loss")
            self.assertEqual(cell["spawn"]["outcome"], "inconclusive")
            self.assertAlmostEqual(cell["spawn"]["r"], 1)
            self.assertAlmostEqual(cell["spawn"]["high"], 1.5840594373)
            self.assertFalse(cell["memory_pass"])

    def test_windows_cpu_uses_cycles_even_when_the_time_counter_advances(self):
        rows = []
        records = list(islice(build_records(), 24))
        for data in records:
            data.update(os="Windows", backend="iocp")
            data["command"][3] = "iocp"
            direct = data["workload"] == "floor"
            if direct:
                data["result"]["backend"] = "Iocp"
            # The direct command takes half as many cycles. Only its clock advances.
            for phase, cycles in zip(("warm", "loaded", "drained"), (10, 40, 90), strict=True):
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
            supervisor = dict(threads=2, tasks={"10": {}, "11": {}})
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
        replaced["warm"]["supervisor"]["tasks"] = {"10": {}, "12": {}}
        with self.assertRaisesRegex(ValueError, "replaced"):
            check(first, replaced)
        for record, worker in ((first, "11"), (replaced, "12")):
            supervisor = record["warm"]["supervisor"]
            del supervisor["tasks"]
            supervisor["thread_names"] = {"10": "", worker: "rsasync-blocking"}
        with self.assertRaisesRegex(ValueError, "replaced"):
            check(first, replaced)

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
        data = dict(result=dict(command_cpu_ns=[30, 50], cpu_ns=dict(submit=12, spawn=75), launch_workers=[0, 1, 0, 1]),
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

    def test_service_counts_only_measured_launches_and_rejects_a_cold_worker(self):
        data = dict(result=dict(command_cpu_ns=[11, 24, 35], cpu_ns=dict(submit=8, spawn=85),
                                launch_workers=[0, 1, 0, 0, 1]),
                    warm=dict(supervisor=dict(tasks={"2": dict(name="rsasync-blockin"),
                                                     "3": dict(name="rsasync-blockin")})),
                    launch=dict(thread_cpu_ns={"2": 42, "3": 45}), trace={})
        check = build["command_cpu"]
        check(data, "service", 3, 2)
        self.assertEqual(data["trace"], dict(launches_per_worker=[2, 1], worker_changes=1,
                                             worker_outside_command_ns=17, spawn_outside_command_ns=23))
        data["result"]["launch_workers"] = [0, 0, 1, 0, 1]
        with self.assertRaisesRegex(ValueError, "warmup"):
            check(data, "service", 3, 2)
        with self.assertRaisesRegex(ValueError, "number of blocking workers"):
            check(data, "service", 3, 1)
        del data["warm"]["supervisor"]["tasks"]["3"]
        data["launch"]["thread_cpu_ns"] = {"2": 87}
        with self.assertRaisesRegex(ValueError, "sequence"):
            check(data, "service", 3, 1)
        data["result"]["launch_workers"] = [0] * 5
        check(data, "service", 3, 1)
        self.assertEqual(data["trace"]["launches_per_worker"], [3])
        self.assertEqual(data["trace"]["worker_changes"], 0)

    def test_only_overlap_can_add_a_worker_and_neither_batch_can_replace_one(self):
        check = build["check_transition"]
        worker = dict(name="rsasync-blockin", cpu_ns=10)
        tasks = {"1": dict(name="probe", cpu_ns=2), "2": dict(name="probe", cpu_ns=20), "3": worker}
        before = dict(drained=dict(monotonic_ns=40, supervisor=dict(tasks=tasks)))
        after = dict(monotonic_ns=70, supervisor=dict(tasks=tasks.copy()))
        check(before, after, "serial")
        with self.assertRaisesRegex(ValueError, "worker start"):
            check(before, after, "overlap")
        threads = after["supervisor"]["tasks"]
        threads["4"] = worker
        check(before, after, "overlap")
        with self.assertRaisesRegex(ValueError, "worker start"):
            check(before, after, "serial")
        threads["5"] = threads.pop("3")
        with self.assertRaisesRegex(ValueError, "thread changed"):
            check(before, after, "overlap")

    def test_worker_counts_alone_cannot_prove_alternation_or_cpu_placement(self):
        check = build["check_assignment"]
        result = dict(launch_workers=[0, 1, 1, 0, 1, 0], command_cpus=[[2, 2], [2, 3], [3, 3], [2, 2]])
        batch = dict(result=result, trace={})
        check(batch, [2, 3], "reuse", 2, 4)
        self.assertEqual(batch["trace"], dict(assignment="alternate", cpu_changes=1))
        result["launch_workers"] = [0, 1, 1, 1, 0, 0]
        with self.assertRaisesRegex(ValueError, "assignment"):
            check(batch, [2, 3], "reuse", 2, 4)
        result["launch_workers"] = [0, 1, 1, 1, 1, 1]
        check(batch, [2, 3], "alternate", 2, 4)
        with self.assertRaisesRegex(ValueError, "placement"):
            check(batch, [2], "alternate", 2, 4)
        result["command_cpus"].pop()
        with self.assertRaisesRegex(ValueError, "placement"):
            check(batch, [2, 3], "alternate", 2, 4)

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
        events = "\n".join(line for line in samples.splitlines() if "sched_process_" in line)
        filters = ["common_pid == 43 || common_pid == 44", 'comm == "probe"']
        data["trace"] = dict(clock="mono", mode="exits", samples=events, filters=filters)
        build["kernel_exits"](data)
        self.assertEqual(data["trace"]["exit_to_resume_ns"], [29, 24])
        for text, rules in ((events, None), (events, ["common_pid == 43", filters[1]]), (samples, filters),
                            (events.replace("pid=44 child", "pid=43 child"), filters),
                            (events.replace("comm=probe pid=86", "comm=other pid=86"), filters)):
            data["trace"] = dict(clock="mono", mode="exits", samples=text, filters=rules)
            with self.subTest(events=text, filters=rules), self.assertRaises(ValueError):
                build["kernel_exits"](data)
            self.assertNotIn("exit_to_resume_ns", data["trace"])
        with self.assertRaisesRegex(ValueError, "clock"):
            read(samples, "mono_raw")
        for bad in (samples.rsplit("\n", 1)[0], samples + "\n" + samples.splitlines()[-1],
                    samples.replace("42/43", "99/43"), samples.replace("pid=86 prio", "pid=87 prio"),
                    samples.replace("000000111", "000000099"), samples.replace("000000243", "000000269")):
            with self.subTest(trace=bad), self.assertRaises(ValueError):
                read(bad)
            self.assertNotIn("exit_to_resume_ns", data["trace"])


def reject_bad_echoes(probe):
    """Reject a lost, partial, corrupt or replayed reply in the real client."""
    for size, end, cause in [(1024, b"", "replies outstanding"), (1024, b"Z", "in a reply"),
                             (1024, bytes(1024), "differs"), (64, None, "differs"), (4096, None, "differs")]:
        rate = "saturate" if size == 4096 else "30"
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
