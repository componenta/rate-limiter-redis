# Distinct-batch PHP adapter benchmark

This benchmark compares the public
RedisAtomicBackend::consumeMany() path before and after removing the repeated
PHP array_unique check from Engine::run(). It uses real owned Rate Limiter
and shared Redis value objects. Only the external RedisScriptExecutorInterface
is replaced with a bounded, fixed denial fixture. No Redis server is contacted.

## Selected inputs

The worker requires complete adapter roots containing the same six src/
classes and resources/lua/transition.lua. The driver rejects a different
file inventory or any changed source path other than src/Internal/Engine.php.
It does not establish semantic equivalence of arbitrary Engine changes.
The reviewed candidate patch and source provenance are separate inputs.

The prepared baseline is fec0a4e08394a239a1753eea01380e894902c0c0.
Its Engine SHA256 is
ebc8b813786deee0dd35282c681a8ce145e773f5a9300a32956d68c5e25bd4e3.
The candidate removes only the duplicate-key guard and adds its rationale.
Its Engine SHA256 is
92f96b004708450752200a64ac33513883c7ad28c25f36a014f15d6f09b37cb2.

The core's public RateLimitBatch, RateLimitCharge, BucketKey and
AtomicMultiBucketBackendInterface definitions were read and found identical
in the local stable v1.0.0 Git object, CI core pin
1b0b0d43d8ce6b425286fc86b0d0beac0da2505d, and the restored runtime.
The 1.0.0 metadata of the path-installed runtime is fixture metadata.
Batch construction and native restoration validate distinct digests. Both
public scalar backends construct one charge; the only public multi-input
method accepts RateLimitBatch. No public operation accepts a raw charge list.
The shared immutable keyspace concatenates one fixed prefix and each digest.

## Reproduce the comparison

From the adapter repository root, prepare the previous source and run the
comparison with the same PHP binary and installed shared dependencies:

~~~bash
RATE_BENCH_BASELINE=$(mktemp -d)
git archive fec0a4e08394a239a1753eea01380e894902c0c0 src resources | tar -x -C "$RATE_BENCH_BASELINE"
python3 benchmarks/compare-consume-many.py \
  --php php \
  --autoload vendor/autoload.php \
  --baseline "$RATE_BENCH_BASELINE" \
  --candidate . \
  --output /tmp/rate-consume-many-comparison.json
~~~

Use a new output filename for each comparison. The output must be outside
both selected source roots. The driver installs nothing, does not overwrite
existing reports and performs no automatic retries.

## Fixed protocol and fixture

| Profile | Distinct buckets | Calls per timed batch |
| --- | ---: | ---: |
| batch1 | 1 | 5,000 |
| batch16 | 16 | 1,000 |
| batch128 | 128 | 250 |

Each process preconstructs one real backend, keyspace, fixed-window policy,
ordered charge list and validated batch. Every bucket has capacity 100 and
window 1,000 ms. Remaining quota cycles through 0, 1 and 2; requested cost is
remaining plus one. Thus every bucket denies, all reset and retry delays are
1,000 ms, and the varying remaining values help check public snapshot order.
The executor returns this same valid reply and retains only its last request.
It models the boundary response, not a Redis store or elapsed server time.

Expected keys are independently calculated from the documented canonical
digest encoding and literal keyspace prefix. The policy fingerprint, ordered
ARGV, Lua bytes, reservation flag, operation effect and complete public result
are checked outside each timer. The Python driver independently reconstructs
the fixture and its checksums. No owned-module mocks, private Engine calls,
reflection of private state, invocation-count assertions or mutation replays
are used. Reflection verifies source-file provenance only.

There are nine alternating baseline/candidate process pairs for each of the
three profiles: **54 fresh PHP processes and 162 timed batches**. Profile order
also reverses every second round. Each process performs one initial call,
100 warmup calls, then three timed batches. Runtime is 64-bit PHP 8.5 CLI,
with OPcache CLI, JIT, PCOV and Xdebug disabled and actual settings recorded.

The elapsed hrtime interval includes the public consumeMany call, loop and
assignment, destruction of replaced result objects, and the identical bounded
executor capture/return work. Setup, input construction, first call, warmup,
strict public result/request verification and final result destruction are
outside the timer. Existing last-request replacement remains inside the
executor's timed work. No filesystem-cache flush is attempted.

Each process contributes the median of its three batch means. Each pair's
ratio divides the candidate process median by its adjacent baseline process
median. The result is the median and full range of those nine ratios, plus the
number of pairs below one. Separate timing medians are reported with distinct
names; their ratio is not the median paired ratio.

## Provenance, failures and limits

The worker refuses preloaded adapter symbols before and after the Composer
bootstrap, prepends a loader for the complete selected adapter, forbids a
missing-declaration autoload fallback, and checks physical source paths.
All selected src/resource hashes and the loaded real shared definitions are
recorded before/after. The driver checks the unchanged shared source/runtime
identity across all workers, identical Lua bytes across variants, exact
runtime flags, protocol hash, worker/driver hashes and complete raw reports.

A child has a 60-second execution bound. Any nonzero exit, diagnostics,
malformed output, oracle mismatch or changing identity stops the comparison.
Accepted partial pairs and a failing child's raw output are preserved in the
JSON report. Bad command-line/preflight inputs fail before measurements.
There is no speed threshold and no retry after a failed or unfavorable run.

This measures warm elapsed time on one PHP adapter path without Redis I/O.
It is **not** separately measured process CPU time, per-message network
latency, Redis throughput, memory use, allocation count, cold construction,
or a production speed guarantee. Scheduling, CPU scaling and temperature
remain uncontrolled. Three batches in one process are not three independent
process samples. The fixed denial fixture does not prove atomicity,
linearizability, state persistence, recovery timing or transport behavior.
Other policies, accepted debits and scalar consume() are outside the profile.
Existing behavioral suites and source review remain separate evidence.

## Observed comparison — 2026-12-13

One complete fixed-protocol series was executed on PHP 8.5.13 CLI with the
source and executable harness bytes identified above. All 54 processes were
accepted; all 162 timed batches passed the surrounding public-result/request
checks. No failed run, retry, timing threshold or alternative tuned series
was used. The production candidate and the published executable harness are
byte-identical to their measured scratch copies.

| Distinct buckets | Median paired candidate/baseline | Full paired range | Candidate faster |
| --- | --- | --- | --- |
| 1 | 0.971031 | 0.796964–1.122248 | 5/9 |
| 16 | 0.972160 | 0.914451–1.227886 | 6/9 |
| 128 | 0.897595 | 0.760848–1.043773 | 7/9 |

The 128-bucket profile has an observed favorable paired median, about 10.2%
lower elapsed time, with two contrary individual pairs. The small profiles
do not establish a stable speed improvement. For one bucket, the separate
process medians are 1,842.2958 ns and 1,888.1124 ns even though the median
paired ratio is below one; they are different statistics and are not
substituted for each other. These observations are limited to the specified
fixture and the uncontrolled local host. The optimization removes a redundant
traversal at a boundary whose uniqueness invariant is already established;
no universal latency or production throughput improvement is asserted.

The [complete timing projection](../docs/evidence/consume-many-comparison-2026-12-13.json)
retains all processes, samples, checksums, pairs, order and summaries, with
shared provenance factored out. The full raw report SHA256 is
2eb2a33421c0e4d265d9ebbfcf6ba603517a23a600a3f6fec857aee56aae0401.
The worker SHA256 is
9ec83c0df4a73b1c4edf647a2a642bc7f372be219c9aa283a77f5199f14549ed;
the driver SHA256 is
4603fb9d84e00200e5b6cdc9d29d035b9a5b133676667a690c8cdca5b49fc863.
