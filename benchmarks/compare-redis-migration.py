#!/usr/bin/env python3
"""Compare exact pre-migration and migrated Rate Limiter sources on one Redis."""
import json
import math
import pathlib
import statistics
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
ROUNDS = 5
SAMPLES = 500


def run(variant, size):
    source = ROOT / (".integration-rate-limiter-baseline/src" if variant == "baseline" else "src")
    row = json.loads(subprocess.run(
        ["php", str(ROOT / "benchmarks/redis-migration-roundtrip.php"),
         variant, str(source), str(size), str(SAMPLES)],
        check=True, capture_output=True, text=True, timeout=120, cwd=ROOT,
    ).stdout)
    if row["variant"] != variant or row["profile"] != size:
        raise RuntimeError("Unexpected benchmark identity")
    values = row["latencies_ns"]
    if len(values) != SAMPLES or any(x <= 0 for x in values):
        raise RuntimeError("Incomplete benchmark sample set")
    return values


def percentile(values, p):
    return sorted(values)[math.ceil(len(values) * p) - 1] / 1000


def summary(rows):
    return {f"p{int(p*100)}_us": round(statistics.median(
        percentile(row, p) for row in rows), 3) for p in (0.50, 0.95, 0.99)}


report = {"rounds": ROUNDS, "operations_per_round": SAMPLES, "profiles": []}
for size in (1, 16):
    runs = {"baseline": [], "shared": []}
    ratios = []
    for index in range(ROUNDS):
        order = ("baseline", "shared") if index % 2 == 0 else ("shared", "baseline")
        pair = {}
        for variant in order:
            pair[variant] = run(variant, size)
            runs[variant].append(pair[variant])
        ratios.append(statistics.mean(pair["shared"]) / statistics.mean(pair["baseline"]))
    report["profiles"].append({
        "batch_size": size,
        "measured_operations_per_variant": ROUNDS * SAMPLES,
        "baseline": summary(runs["baseline"]),
        "shared": summary(runs["shared"]),
        "median_paired_mean_latency_ratio": round(statistics.median(ratios), 4),
        "paired_mean_latency_ratios": [round(x, 4) for x in ratios],
    })
print(json.dumps(report, indent=2))
if len(sys.argv) > 1:
    pathlib.Path(sys.argv[1]).write_text(json.dumps(report, indent=2) + "\n")
