"""Compare one complete R627 record. Each process contributes one observation per metric."""

import json
from pathlib import Path
import runpy
from statistics import fmean
import sys

probe = runpy.run_path(str(Path(__file__).with_name("streams.py")))
require, rec = probe["require"], probe["rec"]


def metrics(row):
    result, counts = row["result"], row["counts"]
    active, warm = row["active"], row["warm"]
    total = result["verified"]
    values = dict(throughput=result["achieved"], cpu_us=counts["task-clock"] * 1000 / total,
                  instructions=(counts["instructions:u"] + counts["instructions:k"]) / total,
                  charged=active["charged_bytes"], pss=active["pss_bytes"] - warm["pss_bytes"],
                  drained=row["drained"]["pss_bytes"] - warm["pss_bytes"])
    if row["rate"] != "saturate":
        values.update((k, result["latency_ns"][k]) for k in ("p99", "p999"))
    values["uncharged"] = (values["pss"] - values["charged"] + warm["charged_bytes"]) / probe["CONNECTIONS"]
    return values


def compare(pairs, rate):
    """Throughput favors more work. All other metrics favor less work."""
    cells = {}
    for key in sorted(pairs[0][0].keys() - {"uncharged"}):
        candidate, reference = zip(*[(a[key], b[key]) for a, b in pairs])
        if key in ("pss", "drained") and min(candidate + reference) <= 0:
            # A process can shed pages under load. Preserve every signed change without taking its log.
            cells[key] = dict(candidate=fmean(candidate), reference=fmean(reference), outcome="inconclusive",
                              reason="nonpositive PSS change", win=False, r=None, low=None, high=None)
            continue
        require(min(candidate + reference) > 0, f"nonpositive {key}")
        ratios = [a / b if key == "throughput" else b / a for a, b in zip(candidate, reference)]
        tail = key in ("p99", "p999")
        tally = rec["interval"](ratios, 0.95 if tail else 0.97)
        tally.update(candidate=fmean(candidate), reference=fmean(reference))
        if key != "instructions" and (key != "throughput" or rate == "saturate"):
            tally["win"] = tally["low"] >= (1.1 if key in ("throughput", "cpu_us") else 1.25)
        cells[key] = tally
    for side, name in enumerate(("candidate", "reference")):
        memory = [pair[side]["uncharged"] for pair in pairs]
        cells[name + "_upper_bytes"] = fmean(memory) + rec["margin"](memory)
    return cells


def report(data):
    require(data["plan"] == "R627" and data["errors"] == [], "expected a complete R627 run")
    rows = iter(data["runs"])
    sizing = "fixed" in data
    modes = ("regions",) if sizing else probe["MODES"]
    settings = {(row["size"], row["retain"]) for row in data["runs"] if row["stage"] != "ownership"}
    require(len(settings) == 1 and data["slots"] == probe["SLOTS"] and data["slot_bytes"] == probe["SLOT"],
            "mixed workloads or wrong budget")
    def take(stage, mode, rate=None):
        row = next(rows, None)
        actual, slots = ("regions", data["small"]) if mode == "small" else (mode, data["slots"])
        require(row and (row["stage"], row["mode"]) == (stage, actual), f"expected {stage} {mode}")
        args = row["server"]
        require(int(args[args.index("--stream-slots") + 1]) == slots, "wrong pool size")
        if rate is not None:
            require(row["rate"] == rate and row["exit"] == 0, "wrong offer or failed client")
            require(row["audit"] == (stage == "diagnostics"), "wrong instrumentation")
            reply = row["result"]
            require(reply["verified"] >= reply["scheduled"] == reply["requests"] > 0, "missing replies")
            if rate == "saturate":
                require(reply["offered"] is None and row["counts"]["task-clock"] >= 33250, "invalid capacity")
            else:
                rec["check_load"](reply, rate)
        return row

    for mode in modes:
        take("ownership", mode)
    if sizing:
        rate = data["fixed"]
        full = take("diagnostics", "regions", rate)
        require(data["small"] < data["slots"] and data["small"] - 1 >= full["end_slots"]["peak"], "invalid ring")
        take("diagnostics", "small", rate)
        candidate = "small"
        offers = {rate: ("small", "regions")}
        trials = offers.items()
    else:
        capacity = {}
        for mode in modes:
            take("diagnostics", mode, 20000)
            capacity[mode] = take("capacity", mode, "saturate")["result"]["achieved"]
        candidate = "regions"
        offers = probe["groups"](capacity)
        trials = [("saturate", modes), *offers.items()]
    for rate, order in offers.items():
        for mode in order:
            take("headroom", mode, (rate * 5 + 3) // 4)
    cells = {}
    for rate, order in trials:
        rounds = []
        for i in range(12):
            batch = {}
            for mode in order if i % 2 == 0 else reversed(order):
                row = take("trial", mode, rate)
                require((row["pair"], row["seed"]) == (i, 628 + i), "wrong pair or seed")
                batch[mode] = metrics(row)
            rounds.append(batch)
        cells[rate] = {mode: compare([(r[candidate], r[mode]) for r in rounds], rate)
                       for mode in order if mode != candidate}
    require(next(rows, None) is None, "extra observation")
    return cells


if __name__ == "__main__":
    print(json.dumps(report(json.load(sys.stdin)), indent=2, allow_nan=False))
