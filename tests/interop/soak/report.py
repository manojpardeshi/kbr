#!/usr/bin/env python3
"""Verify a completed soak's evidence and write one CSV row per fork/delete/GC cycle."""

import argparse
import csv
from datetime import datetime
import json
from pathlib import Path
import sys


def check(ok, message):
    if not ok:
        raise ValueError(message)


def timestamp(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def cycle_row(events, number):
    milestones = {(e["event"], e.get("phase")): e for e in events}
    check(len(milestones) == len(events), f"cycle {number}: duplicate lifecycle event")
    completed = milestones["cycle_completed", "verified"]
    start = milestones["cycle_phase", "forking"]["utc"]
    collecting = milestones["cycle_phase", "collecting"]["utc"]
    gc = milestones["kbr", "gc"]
    cut = completed["cut"]
    check([e["phase"] for e in events if e["event"] == "kbr"] == ["fork", "delete", "gc"],
          f"cycle {number}: wrong CLI sequence")
    check(all(e["returncode"] == 0 for e in events if e["event"] == "kbr"),
          f"cycle {number}: failed CLI command")
    before, after = completed["parent_bounds_before"], completed["parent_bounds_after"]
    after_gc = completed["parent_bounds_after_gc"]
    check(before[0] == after[0] == after_gc[0] == 0 and 0 < before[1] <= cut <= after[1]
          and cut < after_gc[1], f"cycle {number}: parent lost history or inconsistent cut")
    check(completed["child_bounds_before"] == [0, cut] and completed["child_bounds_after"] == [0, cut + 1],
          f"cycle {number}: incorrect inherited or divergent offsets")
    check(completed["gc_deleted"] == 1 and completed["child_object_tombstoned"]
          and completed["root_tombstones"] == 0, f"cycle {number}: incorrect collection")
    check(timestamp(start) <= timestamp(collecting) <= timestamp(gc["utc"]) <= timestamp(completed["utc"]),
          f"cycle {number}: misordered phase timestamps")
    return [number, timestamp(start).strftime("%Y-%m-%dT%H:%M:%S.%fZ"), cut, after_gc[1],
            completed["gc_deleted"], completed["root_tombstones"],
            f'{(timestamp(gc["utc"]) - timestamp(collecting)).total_seconds():.3f}',
            f'{(timestamp(completed["utc"]) - timestamp(start)).total_seconds():.3f}']


def verified_rows(directory):
    status = json.loads((directory / "status.json").read_text())
    run = dict(line.split("=", 1) for line in (directory / "run.status").read_text().splitlines())
    check(run["state"] == "completed" and run["exit_code"] == "0"
          and run["storage_sample_errors"] == "0", "unsuccessful supervisor or missing storage samples")
    check(status["state"] == "passed" and status["errors"] == status["mismatches"] == 0
          and status["elapsed_seconds"] >= status["duration_seconds"], "unsuccessful or short workload")
    by_cycle = {}
    final_bounds = []
    with (directory / "evidence.jsonl").open() as stream:
        for line in stream:
            event = json.loads(line)
            check(event["event"] not in ("error", "fork_schedule_overrun"), "workload error or missed interval")
            if "cycle" in event:
                by_cycle.setdefault(event["cycle"], []).append(event)
            if event["event"] == "parent_final_bounds":
                final_bounds.append(event)
    count = status["cycles_completed"]
    check(count > 0 and sorted(by_cycle) == list(range(1, count + 1)), "cycle identifier gap")
    check(all(status[k] == count for k in ("branches_created", "branches_deleted", "gc_sweeps",
                                           "gc_deleted_objects", "child_acked")), "inconsistent cycle totals")
    acked = status["parent_acked"]
    check(len(final_bounds) == 1 and 0 < acked == status["parent_consumed"]
          and final_bounds[0]["bounds"] == [0, acked]
          and final_bounds[0]["acked"] == final_bounds[0]["consumed"] == acked,
          "final parent offsets or record counts differ")
    return [cycle_row(by_cycle[n], n) for n in range(1, count + 1)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path, help="directory containing run.status, status.json and evidence.jsonl")
    args = parser.parse_args()
    rows = verified_rows(args.run)
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["cycle", "started_utc", "fork_offset", "parent_high_watermark_after_gc",
                     "gc_objects_collected", "root_tombstones", "gc_command_seconds", "cycle_seconds"])
    writer.writerows(rows)


if __name__ == "__main__":
    main()
