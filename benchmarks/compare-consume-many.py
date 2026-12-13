#!/usr/bin/env python3
"""Compare warm public consumeMany calls with a bounded external denial fixture."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import shutil
import statistics
import struct
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
ADAPTER_PREFIX = "Componenta\\RateLimiter\\Redis\\"
PAIRS = 9
SAMPLES = 3
WARMUP = 100
CHILD_TIMEOUT_SECONDS = 60
PROFILES = {"batch1": (1, 5000), "batch16": (16, 1000), "batch128": (128, 250)}
SOURCE_FILES = [
    "resources/lua/transition.lua",
    "src/Internal/CounterClockPhase.php",
    "src/Internal/Engine.php",
    "src/Internal/ScriptSource.php",
    "src/RedisAtomicBackend.php",
    "src/RedisBackend.php",
    "src/RedisBackendOptions.php",
]
PHP_OPTIONS = [
    "-d", "opcache.enable_cli=0",
    "-d", "opcache.jit=off",
    "-d", "opcache.jit_buffer_size=0",
    "-d", "pcov.enabled=0",
    "-d", "xdebug.mode=off",
]


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def json_checksum(value):
    return hashlib.sha256(json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def source_hashes(root):
    hashes = {}
    for directory in ("src", "resources"):
        base = root / directory
        if not base.is_dir():
            raise RuntimeError(f"Incomplete adapter source tree: {root}")
        for path in base.rglob("*"):
            if path.is_file():
                physical = path.resolve(strict=True)
                if not physical.is_relative_to(root):
                    raise RuntimeError("Adapter source file escapes its selected root")
                hashes[physical.relative_to(root).as_posix()] = sha256(physical)
    if sorted(hashes) != SOURCE_FILES:
        raise RuntimeError("Select exactly the six adapter classes and their packaged Lua resource")
    return dict(sorted(hashes.items()))


def expected_fixture(size, script_hash):
    keys, arguments, snapshots = [], ["consume", "1024", "65536", "1048576", "86400000", "4096"], []
    reply = ["ok", "0", "1000"]
    namespace = b"distinct-batch-benchmark"
    fingerprint = hashlib.sha256(b"v1|fixed-window|100|1000").hexdigest()
    for index in range(size):
        subject = f"bucket-{index:03d}".encode()
        identity = b"componenta/rl-key/v1\0" + struct.pack(">I", len(namespace)) + namespace
        identity += struct.pack(">I", len(subject)) + subject
        keys.append("benchmark:rate:v1:{bench}:" + hashlib.sha256(identity).hexdigest())
        remaining = index % 3
        arguments.extend(["fixed", fingerprint, "100", "1000", "0", str(remaining + 1)])
        snapshots.append({"limit": 100, "remaining": remaining, "reset_after_ms": 1000})
        reply.extend([str(remaining), "1000"])
    values = {"accepted": False, "retry_after_ms": 1000, "snapshots": snapshots}
    request = {
        "keys": keys, "arguments": arguments, "effect": "MayMutate",
        "script_sha256": script_hash, "reserves_transport_errors": True,
    }
    return {
        "keys": keys, "arguments": arguments, "reply": reply,
        "expected_public_values": values,
        "expected_public_values_checksum": json_checksum(values),
        "expected_request_checksum": json_checksum(request),
        "script_sha256": script_hash, "reserves_transport_errors": True, "effect": "MayMutate",
    }


def save_report(output, report):
    temporary = output.with_name(output.name + ".tmp")
    temporary.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    temporary.replace(output)


def validate(row, profile, source, hashes, autoload, autoload_hash, worker, worker_hash):
    size, iterations = PROFILES[profile]
    parameters = {
        "batch_size": size, "iterations_per_sample": iterations, "samples": SAMPLES, "warmup": WARMUP,
        "policy": {"algorithm": "fixed", "capacity": 100, "window_ms": 1000},
        "remaining_pattern": "index modulo 3", "cost_pattern": "remaining plus 1",
    }
    if row["schema_version"] != 1 or row["profile"] != profile or row["parameters"] != parameters:
        raise RuntimeError("Unexpected worker protocol or profile parameters")
    if row["source"] != {"root": str(source), "hashes_before": hashes, "hashes_after": hashes}:
        raise RuntimeError("Incorrect or changing selected adapter source tree")
    for field, path, digest in (
        ("autoload", autoload, autoload_hash),
        ("harness", worker, worker_hash),
    ):
        if row[field] != {"file": str(path), "sha256_before": digest, "sha256_after": digest}:
            raise RuntimeError(f"Incorrect or changing {field} identity")
    adapter_files = set()
    for name, definition in row["loaded_definitions"].items():
        if row["file_hashes_before"].get(definition["file"]) != definition["sha256"]:
            raise RuntimeError("Loaded-definition hashes disagree")
        if name.startswith(ADAPTER_PREFIX):
            relative = "src/" + name[len(ADAPTER_PREFIX):].replace("\\", "/") + ".php"
            if definition != {"file": str(source / relative), "sha256": hashes[relative]}:
                raise RuntimeError("Selected adapter physical-file proof failed")
            adapter_files.add(relative)
    if adapter_files != {name for name in SOURCE_FILES if name.endswith(".php")}:
        raise RuntimeError("Missing selected adapter definition")
    if row["file_hashes_before"] != row["file_hashes_after"]:
        raise RuntimeError("A source or fixture runtime file changed during the worker")
    for relative, digest in hashes.items():
        if row["file_hashes_before"].get(str(source / relative)) != digest:
            raise RuntimeError("Incomplete adapter source/resource fingerprint")
    fixture = expected_fixture(size, hashes["resources/lua/transition.lua"])
    if row["fixture"] != fixture:
        raise RuntimeError("Independent request, reply or public-value fixture does not match")
    checksums = {
        "public": fixture["expected_public_values_checksum"],
        "request": fixture["expected_request_checksum"],
    }
    if row["validation"] != {
        "initial_checksums": checksums, "after_warmup_checksums": checksums,
        "final_checksums": checksums, "public_values_verified": True, "request_verified": True,
    }:
        raise RuntimeError("Independent public result/request oracle failed")
    if len(row["samples"]) != SAMPLES:
        raise RuntimeError("Incomplete batch samples")
    for index, sample in enumerate(row["samples"], 1):
        elapsed, value = sample["elapsed_ns"], sample["ns_per_call"]
        if (
            sample["sample"] != index or sample["iterations"] != iterations
            or type(elapsed) is not int or elapsed <= 0
            or not math.isfinite(value) or value <= 0
            or not math.isclose(value, elapsed / iterations, rel_tol=1e-12)
            or sample["before_checksums"] != checksums or sample["after_checksums"] != checksums
            or sample["public_values_verified"] is not True or sample["request_verified"] is not True
        ):
            raise RuntimeError("Invalid raw elapsed time or public/request checksum")
    runtime = row["runtime"]
    if not runtime["php"].startswith("8.5.") or runtime["sapi"] != "cli" or runtime["integer_bytes"] != 8:
        raise RuntimeError("Expected the selected 64-bit PHP 8.5 CLI protocol")


def run_worker(execution, command, environment):
    execution.update({"command": command, "started_utc": utc_now(), "status": "running"})
    started = time.monotonic()
    try:
        completed = subprocess.run(
            command, check=False, capture_output=True, text=True, encoding="utf-8",
            timeout=CHILD_TIMEOUT_SECONDS, env=environment,
        )
    except subprocess.TimeoutExpired as error:
        execution.update({
            "status": "timeout", "wall_seconds": time.monotonic() - started,
            "stdout": error.stdout.decode("utf-8", errors="replace") if isinstance(error.stdout, bytes) else error.stdout,
            "stderr": error.stderr.decode("utf-8", errors="replace") if isinstance(error.stderr, bytes) else error.stderr,
        })
        raise RuntimeError("PHP worker exceeded the 60-second bound; no retry performed") from error
    execution.update({
        "wall_seconds": time.monotonic() - started,
        "exit_code": completed.returncode, "stdout": completed.stdout, "stderr": completed.stderr,
    })
    if completed.returncode != 0 or completed.stderr.strip():
        execution["status"] = "failed"
        raise RuntimeError("PHP worker failed or emitted diagnostics; preserved raw output, no retry performed")
    try:
        row = json.loads(completed.stdout)
    except (ValueError, TypeError):
        execution["status"] = "invalid_json"
        raise
    execution["result"] = row
    execution["status"] = "awaiting_validation"
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--php", default="php", help="PHP 8.5 executable or local wrapper")
    parser.add_argument("--autoload", type=Path, default=Path.cwd() / "vendor/autoload.php")
    parser.add_argument("--baseline", type=Path, default=HERE.parent / "baseline")
    parser.add_argument("--candidate", type=Path, default=HERE.parent / "candidate")
    parser.add_argument("--output", type=Path, default=HERE.parent / "consume-many-results.json")
    options = parser.parse_args()
    found_php = shutil.which(options.php)
    if found_php is None:
        parser.error("PHP executable was not found")
    php = Path(found_php).resolve(strict=True)
    autoload = options.autoload.resolve(strict=True)
    worker = (HERE / "consume-many-sample.php").resolve(strict=True)
    driver = Path(__file__).resolve(strict=True)
    sources = {"baseline": options.baseline.resolve(strict=True), "candidate": options.candidate.resolve(strict=True)}
    files = {"php_command": php, "autoload": autoload, "worker": worker, "driver": driver}
    if not all(path.is_file() for path in files.values()):
        parser.error("All selected runtime and harness paths must be regular files")
    output = options.output.resolve()
    if (
        output.exists() or output in files.values()
        or output.with_name(output.name + ".tmp").exists()
        or any(output.is_relative_to(root) for root in sources.values())
    ):
        parser.error("Choose a new report path outside the selected source roots; no inputs or existing reports are overwritten")
    hashes_before = {name: sha256(path) for name, path in files.items()}
    source_hashes_before = {name: source_hashes(path) for name, path in sources.items()}
    changed = [
        path for path in SOURCE_FILES
        if source_hashes_before["baseline"][path] != source_hashes_before["candidate"][path]
    ]
    if changed != ["src/Internal/Engine.php"]:
        parser.error("This protocol compares only an Engine change with identical remaining src/resources")
    output.parent.mkdir(parents=True, exist_ok=True)
    environment = dict(os.environ)
    environment["XDEBUG_MODE"] = "off"
    protocol = {
        "profiles": {name: {"batch_size": size, "iterations_per_sample": iterations} for name, (size, iterations) in PROFILES.items()},
        "pairs_per_profile": PAIRS, "samples_per_process": SAMPLES,
        "warmup_per_process": WARMUP, "child_timeout_seconds": CHILD_TIMEOUT_SECONDS,
        "fresh_process_per_variant_profile_pair": True,
        "expected_processes": 54, "expected_timed_batches": 162,
        "profile_order": "forward on odd rounds, reversed on even rounds",
        "variant_order": "baseline/candidate on odd rounds, candidate/baseline on even rounds",
        "timing_scope": "hrtime elapsed time for public consumeMany, loop/assignment, result replacement and bounded external executor capture/return; setup, warmup, public result/request checks and final result destruction are outside timers",
        "summary_method": "median of three batch means per process; candidate/baseline process-median ratio per pair; median and full range of nine paired ratios",
        "limits": "three bounded fixed-window denial fixtures only; no Redis I/O, real server state, process-CPU, memory, cold-start, network or production speed claim; no performance threshold or retry",
    }
    report = {
        "schema_version": 1, "status": "running", "started_utc": utc_now(),
        "protocol": protocol, "protocol_sha256": json_checksum(protocol),
        "files": {name: str(path) for name, path in files.items()},
        "file_hashes_before": hashes_before,
        "source_roots": {name: str(path) for name, path in sources.items()},
        "source_hashes_before": source_hashes_before, "changed_source_paths": changed,
        "php_options": PHP_OPTIONS, "environment_overrides": {"XDEBUG_MODE": "off"},
        "host": {
            "platform": platform.platform(), "python": sys.version, "logical_cpu_count": os.cpu_count(),
            "cpu_affinity": sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
        },
        "rounds": [], "profiles": {name: {"pairs": []} for name in PROFILES},
    }
    common_runtime, common_definitions = None, None
    save_report(output, report)
    try:
        for round_index in range(PAIRS):
            profile_order, variant_order = list(PROFILES), ["baseline", "candidate"]
            if round_index % 2:
                profile_order.reverse()
                variant_order.reverse()
            report["rounds"].append({"round": round_index + 1, "profiles": profile_order, "variants": variant_order})
            for profile in profile_order:
                pair = {"round": round_index + 1, "order": variant_order.copy(), "runs": {}}
                report["profiles"][profile]["pairs"].append(pair)
                for variant in variant_order:
                    execution = {}
                    pair["runs"][variant] = execution
                    command = [
                        str(php), *PHP_OPTIONS, str(worker),
                        f"--source-root={sources[variant]}", f"--autoload={autoload}", f"--profile={profile}",
                    ]
                    print(json.dumps({"event": "start", "round": round_index + 1, "profile": profile, "variant": variant}), flush=True)
                    row = run_worker(execution, command, environment)
                    try:
                        validate(
                            row, profile, sources[variant], source_hashes_before[variant],
                            autoload, hashes_before["autoload"], worker, hashes_before["worker"],
                        )
                        definitions = {
                            name: entry for name, entry in row["loaded_definitions"].items()
                            if not name.startswith(ADAPTER_PREFIX)
                        }
                        if common_runtime is None:
                            common_runtime, common_definitions = row["runtime"], definitions
                        elif row["runtime"] != common_runtime or definitions != common_definitions:
                            raise RuntimeError("Runtime or real shared core/Redis definitions differ across worker processes")
                    except (Exception, KeyboardInterrupt):
                        execution["status"] = "rejected"
                        raise
                    execution["status"] = "accepted"
                    save_report(output, report)
                process_medians = {
                    variant: statistics.median(sample["ns_per_call"] for sample in pair["runs"][variant]["result"]["samples"])
                    for variant in ("baseline", "candidate")
                }
                pair["process_median_ns_per_call"] = process_medians
                pair["candidate_over_baseline"] = process_medians["candidate"] / process_medians["baseline"]
                save_report(output, report)
                print(json.dumps({"event": "pair", "round": round_index + 1, "profile": profile, "candidate_over_baseline": pair["candidate_over_baseline"]}), flush=True)
        for profile in report["profiles"].values():
            pairs = profile["pairs"]
            if len(pairs) != PAIRS:
                raise RuntimeError("Incomplete independent process pairs")
            ratios = [pair["candidate_over_baseline"] for pair in pairs]
            profile["summary"] = {
                "median_paired_candidate_over_baseline": statistics.median(ratios),
                "paired_ratio_range": [min(ratios), max(ratios)],
                "candidate_faster_pairs": sum(ratio < 1 for ratio in ratios),
                "baseline_median_of_process_medians_ns_per_call": statistics.median(pair["process_median_ns_per_call"]["baseline"] for pair in pairs),
                "candidate_median_of_process_medians_ns_per_call": statistics.median(pair["process_median_ns_per_call"]["candidate"] for pair in pairs),
            }
        report["file_hashes_after"] = {name: sha256(path) for name, path in files.items()}
        report["source_hashes_after"] = {name: source_hashes(path) for name, path in sources.items()}
        if report["file_hashes_after"] != hashes_before or report["source_hashes_after"] != source_hashes_before:
            raise RuntimeError("Selected runtime, source or harness file changed across the comparison")
        report.update({"status": "complete", "completed_utc": utc_now(), "actual_runtime": common_runtime})
        save_report(output, report)
    except (Exception, KeyboardInterrupt) as error:
        report.update({
            "status": "failed", "finished_utc": utc_now(),
            "failure": {"type": type(error).__name__, "message": str(error)},
            "file_hashes_after": {name: sha256(path) for name, path in files.items() if path.is_file()},
        })
        save_report(output, report)
        raise
    for name, profile in report["profiles"].items():
        print(json.dumps({"profile": name, **profile["summary"]}), flush=True)
    print(json.dumps({"status": "complete", "report": str(output), "report_sha256": sha256(output)}), flush=True)


if __name__ == "__main__":
    main()
