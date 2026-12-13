#!/usr/bin/env python3
"""Compare backend construction with one dependency environment and no Redis I/O."""
import argparse
import hashlib
import json
import pathlib
import statistics
import subprocess

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("baseline", type=pathlib.Path)
parser.add_argument("candidate", type=pathlib.Path)
parser.add_argument("autoload", type=pathlib.Path)
parser.add_argument("--php", default="php")
parser.add_argument("--rounds", type=int, default=7)
parser.add_argument("--iterations", type=int, default=5000)
args = parser.parse_args()
if not 3 <= args.rounds <= 15 or not 100 <= args.iterations <= 20000:
    parser.error("Use 3..15 rounds and 100..20000 constructions per batch.")

sources = {"baseline": args.baseline.resolve(), "candidate": args.candidate.resolve()}
worker = pathlib.Path(__file__).with_name("constructor-sample.php")


def identities():
    return {name: {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
                   for folder in ("src", "resources") for p in sorted((root / folder).rglob("*")) if p.is_file()}
            for name, root in sources.items()}


def run(name, mode, count, first=0):
    result = subprocess.run([args.php, str(worker), str(sources[name]), str(args.autoload.resolve()),
                             mode, str(count), str(first)], capture_output=True, text=True, timeout=30)
    if result.returncode:
        raise RuntimeError(result.stderr or result.stdout)
    row = json.loads(result.stdout)
    if row["source"] != str(sources[name]) or row["mode"] != mode:
        raise RuntimeError("Wrong source or profile measured.")
    return row


before = identities()
if before["baseline"].keys() != before["candidate"].keys():
    raise RuntimeError("Both revisions must contain the same complete source/resource file set.")
if before["baseline"]["resources/lua/transition.lua"] != before["candidate"]["resources/lua/transition.lua"]:
    raise RuntimeError("Constructor comparison requires identical packaged Lua bytes.")
controls = {name: run(name, "smoke", 0) for name in sources}
if controls["baseline"]["result"] != controls["candidate"]["result"]:
    raise RuntimeError("Public keyspace/options/script requests differ between variants.")
for control in controls.values():
    if any(row["source_sha256"] != before["baseline"]["resources/lua/transition.lua"]
           or row["reserves_transport_errors"] is not True for row in control["result"]["requests"]):
        raise RuntimeError("The external boundary did not receive the packaged script and its reservation flag.")

pairs = []
for index in range(args.rounds):
    order = ("baseline", "candidate") if index % 2 == 0 else ("candidate", "baseline")
    pairs.append({name: run(name, "timing", args.iterations, index) for name in order})
memory = {str(count): {name: run(name, "memory", count) for name in sources} for count in (1, 64, 256, 512)}
if identities() != before:
    raise RuntimeError("Measured source files changed during the comparison.")
runtime = controls["baseline"]["runtime"]
all_rows = [*controls.values(), *(row for pair in pairs for row in pair.values()),
            *(row for sample in memory.values() for row in sample.values())]
if any(row["runtime"] != runtime for row in all_rows):
    raise RuntimeError("Runtime configuration differs between samples.")

summary = {"first_construction_median_ns": {name: statistics.median(pair[name]["result"]["first_construction_ns"] for pair in pairs) for name in sources}, "warm": {}}
for profile, classes in pairs[0]["baseline"]["result"]["warm"].items():
    summary["warm"][profile] = {}
    for cls in classes:
        values = {name: [pair[name]["result"]["warm"][profile][cls]["ns_per_instance"] for pair in pairs] for name in sources}
        summary["warm"][profile][cls] = {
            "median_batch_mean_ns": {name: statistics.median(samples) for name, samples in values.items()},
            "paired_candidate_over_baseline": [b / a for a, b in zip(values["baseline"], values["candidate"])],
        }
print(json.dumps({
    "scope": "CLI constructor and retained PHP allocations only; not Redis, consume latency, RSS or a production speed guarantee",
    "cold_definition": "First construction after class definitions and input contexts are loaded; OS file cache is not flushed",
    "input_profiles": "Prepared input objects are outside timing; default keyspace/options construction is inside timing",
    "memory_definition": "Memory increments after one discarded warmup; add warmup_retained_bytes to include the persistent script cost",
    "rounds": args.rounds, "iterations_per_batch": args.iterations, "runtime": runtime,
    "source_sha256": before, "summary": summary, "controls": controls, "timing_pairs": pairs, "memory": memory,
}, indent=2))
