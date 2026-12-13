# Rate Limiter core integration

The branch checks the Redis adapter against the same candidate core used by HTTP Throttle: `1b0b0d43d8ce6b425286fc86b0d0beac0da2505d` from `componenta/rate-limiter`. The pinned core adds the local filesystem backend, shares its time conversion with the in-memory backend, and separates the fixed-window-only conformance subset from the full five-policy suite. The initial core integration changed no Redis production code or public contract; subsequent sections record the shared Redis migration and consumer follow-ups.

## Verification matrix

Pushes and pull requests from `refactor/unify-throttle-rate-limiter` and
`refactor/shared-contracts-20261212` run the adapter suite and PHPStan against
both the published and pinned cores. Other branches use the published core.
The matrix covers PHP 8.4 and 8.5 with Redis 7.0, 7.4 and 8.4. The atomic
batch integration tests require Redis 8.4. CI and the paired migration
benchmark use `componenta/redis` at `4f0c9395fda6cee4350c021c65e17c5da55488e4`.

The candidate is installed as a root-only Composer path repository with explicit fixture metadata 1.0.0, in the disposable CI checkout only. Verify the checkout SHA, installed lock entry, stable resolution, complete installed source tree, both imported core test fixtures and platform requirements. The production manifest continues to require `componenta/rate-limiter:^1.0`. Fixture metadata does not assert that the candidate is published.

The existing real Redis conformance tests invoke `BackendConformance::run()` and `runAtomic()` where supported, and compare weighted operations, inspection, reset and batch results with the actual PHP in-memory backend. This is cross-package behavioral evidence, not merely an autoload or version check. The core's fixed-window-only subset is not substituted for the full suite.

## Initial core acceptance

Previous published graph: [CI](https://github.com/componenta/rate-limiter-redis/actions/runs/48206879759) on `3272e49c1d29a6971960ae249c7c213172ac32e2` passed. The new exact-source matrix requires its own successful CI result before acceptance. No test exclusions, lowered quality thresholds, source changes, main merge or release are authorized by this change.

## Shared Redis migration — 2026-12-12

The existing unification branch, not main, now requires componenta/redis ^1.0. All jobs pin the shared Redis source at 5b6419b56e24c0f20a1b9b9a358cb052ba431882 via an exact-source CI-only Composer path repository. The original stable and unified Rate Limiter core matrix remains intact. No production path repository or stability flag is added.

The eight duplicated files (RedisKeyspace, RedisScriptExecutorInterface, RedisSocketExecutor, ClusterSlot, DnsName, RedisError, RespConnection and TlsCertificateIdentity) are removed from the consumer. Its six remaining PHP source files retain the policy protocol and quota invariants. Shared RedisKeyspace composes the original physical key using BucketKey::digest; the original Rate Limiter prefix/tag grammar is enforced at backend construction. The packaged transition.lua blob remains 30a4926bf66c28fa02af4645b658fb440162f0b9; its Redis calls use pcall, with domain failures returned as arrays, so the trusted script explicitly reserves transport-only error codes. Neutral failures map to domain failures with the original previous cause. A local configuration rejection is unsupported, proven OOM is capacity, proven CROSSSLOT is unsupported, other proven nonexecution is backend failure; ambiguous writes remain indeterminate. A reply is validated at a mixed boundary, including scalar and non-list rejection. No persisted record or quota semantics change.

| Gate | Observed evidence |
| --- | --- |
| RED | [ebe8ee1](https://github.com/componenta/rate-limiter-redis/actions/runs/48968887362): 12 new tests failed at the old interface, existing suite passed. |
| First GREEN behavior | [7f84059](https://github.com/componenta/rate-limiter-redis/actions/runs/48969348396): the migrated integration tests passed; PHPStan identified a redundant check relative to the dependency PHPDoc. |
| Complete GREEN | [3217f99 / CI](https://github.com/componenta/rate-limiter-redis/actions/runs/48969536708): 20/20 jobs, all 12 integration combinations, PHPStan MAX; 404 passed / 19 environment skips on the PHP 8.4 / Redis 8.4 unified core job (37,890 assertions); 372 passed / 51 environment skips on PHP 8.5 / Redis 7.0 unified core. |
| Topology | Real three-primary cluster with resharding, six-node cluster failover, replication and both persistence jobs passed. The TLS job passed 414 cases (9 environment skips, 38,030 assertions). |
| Coverage and mutation | Remaining adapter PHP: 99.0% line coverage; Pest mutation 99.72% (723 tested, 2 uncovered out of 725; local pre-dispatch invalid-argument branch is exercised by separate cluster scenarios). Original thresholds 95%/90% unchanged. The scope excludes shared Redis source. |
| Stress and performance | Existing quality benchmarks completed, including paired Lua comparisons. Stress: 480,000 operations / 8 workers / 30 rounds, 16,860 ops/s, quota invariants preserved. No controlled before/after migration benchmark. |

The tests and benchmarks were adapted to the common API; existing direct transport diagnostics remain pinned-dependency regressions and use shared internal classes only as test fixtures where the former low-level admin fixture was used. The production API has no legacy aliases. No release or merge to main. Core Redis coverage and mutation remain separate acceptance gates.

## Paired shared Redis migration benchmark — 2026-12-12

[CI 48976483110](https://github.com/componenta/rate-limiter-redis/actions/runs/48976483110), revision 09587f4, compared exact pre-migration adapter fe0329e99b2e12501adacdb9ca7ce6d0c849618b against the migrated source using one common pinned Rate Limiter core and Redis dependency environment. PHP 8.4.28, Redis 8.4.10, standalone loopback. CI verifies the same Lua bytes with cmp. The comparison uses the fixed-window policy, one-key and sixteen-key weighted batch acceptance paths; each trial uses fresh keys, 50 warmup operations and 500 measured operations, five alternating-order pairs per profile. Every result is checked against an independent expected remaining quota for every key; final inspection and reset are verified. There were 10,000 measured operations, plus setup and cleanup.

| Batch size | Baseline p50/p95/p99 (us) | Migrated p50/p95/p99 (us) | Median paired mean latency ratio |
| ---: | --- | --- | ---: |
| 1 | 129.133 / 150.357 / 169.350 | 123.235 / 159.171 / 173.047 | 0.8909 |
| 16 | 343.052 / 390.405 / 405.555 | 327.214 / 368.083 / 388.213 | 1.0013 |

Percentiles are medians of trial percentiles. The single-key paired mean ratio is 0.8909, but individual ratios ranged 0.8268–1.1740 and its upper tail percentiles increased; no robust acceleration claim follows from this sample. The 16-key paired mean ratio is approximately unchanged (0.13% higher), with lower median trial percentiles. Full paired observations are in the workflow JSON artifact. The scope is successful fixed-window debits, not all policies, contention, cluster routing or production performance. No threshold or source behavior was changed. All changes remain in the existing unification branch.

## Shared keyspace optimization integration — 2026-12-12

CI and the paired migration benchmark originally pinned `componenta/redis` at `5b6419b56e24c0f20a1b9b9a358cb052ba431882` on its unification branch. The shared immutable keyspace computes its prefix once. Rate Limiter key bytes, Lua, routing, failure classification and Composer constraints are unchanged.

Local candidate acceptance at consumer `7b5e96b`: PHP 8.5.13 and disposable Redis 7.4.2, 372 passed / 28,455 assertions, PHPStan and platform requirements passed. All installed Redis source files matched the candidate by SHA-256, including RedisKeyspace `3583f87d162d9fcda627659bd6f2802a9e0b486bd117c31abc89cba5568f7c07`. The 51 explicit environment skips need Redis 8.4 or cluster, replication, persistence and TLS fixtures; they are not counted as passed. Existing full CI still owns those gates. The isolated method benchmark does not establish a limiter throughput improvement. No main merge or release.

## Predis and socket consumer interoperability — 2026-12-12

The existing public script contract permits a standalone Predis binding, but
the consumer's real-server integration previously exercised only the native
socket binding. The new explicit profile composes the real RedisBackend or
RedisAtomicBackend with RedisScriptExecutor/PredisExecutor and RedisSocketExecutor
on independent connections to one disposable primary and random keyspace.
It uses the same reviewed shared Redis source and unchanged Rate Limiter PHP
and Lua. No new transport implementation, public signature or persisted format
is introduced.

Two ordinary scenarios reverse which transport consumes first. They verify
weighted consumption, the other client's public inspection, quota denial
without another debit, and reset observed through the other client. Two
Redis 8.4 scenarios exercise weighted atomic batches in both directions:
acceptance is visible across connections, a denial preserves both buckets,
and resetting the limiting bucket permits a later complete batch. Expected
remaining quotas are worked literals observed through public snapshots and
inspection; no private fields, stored records or client internals are read.

The fixture restricts its endpoint to an explicit loopback primary, creates a
fresh namespace per scenario and registers buckets before their first operation.
Cleanup calls public reset for every registered bucket and closes both owned
connections, preserving the original test failure if cleanup also fails.
The one-minute fixed-window records provide a bounded TTL fallback on the
disposable server; there is no global flush or cleanup of another namespace.

The separate integration file is outside the default `tests/` suite. Predis
`^3.8` is a development-only dependency. The existing twelve PHP/Redis/core
matrix jobs execute the ordinary profile; only the four Redis 8.4 jobs execute
the atomic profile. Group selection is explicit and an empty selection fails.
No additional environment skips or altered coverage/mutation thresholds are
introduced by these profiles.

Run against an already prepared disposable local instance:

```sh
REDIS_ENDPOINT=127.0.0.1:16379 composer test:redis-predis
# Use this command only when that disposable primary is Redis 8.4 or later:
REDIS_ENDPOINT=127.0.0.1:16379 REDIS_ATOMIC=1 composer test:redis-predis-atomic
```

### Pre-dispatch refusal evidence

The existing neutral-error dataset now includes consume and inspect failures
where the external script executor throws InvalidArgumentException before
dispatch. Both must produce the exact UnsupportedPolicyException and preserve
the original Throwable as the direct previous cause. The production mapping
already satisfied this shared guarantee; these are test-only additions at the
existing approved external execution seam, not a production correction.

| Local evidence | Observed result |
| --- | --- |
| Pre-edit migration and existing integration baseline | 18 passed / 75 assertions; one explicit Redis 8.4 atomic skip |
| Migration file after two refusal datasets | 18 passed / 46 assertions |
| Predis/socket ordinary profile | 2 passed / 18 assertions; no skips |
| Atomic profile discovery | Exactly two selected scenarios; runtime remains an existing Redis 8.4 CI gate |
| Complete default suite on Redis 7.4.2 | 374 passed / 28,461 assertions; 51 existing topology/version skips |
| PHPStan MAX, PHP syntax and strict Composer validation | Passed |

Runtime: PHP 8.5.13, Pest 4.7.8, PHPUnit 12.5.33, PHPStan 2.4.0, Redis 7.4.2
and Predis 3.8.0. The installed shared Redis source matched all 20 reviewed
files. The installed unified core matched all 36 source files and its two
imported conformance fixtures at `1b0b0d43d8ce6b425286fc86b0d0beac0da2505d`.
Installing Predis added Predis 3.8.0 and PSR HTTP Message 2.0; all 63 previously
installed dependency versions remained unchanged. This test-only work has
passing baseline evidence and makes no historical RED/GREEN claim. The
published revision's complete CI remains a separate acceptance gate.

### Transport limits retained

The common EVAL bridge dispatches once and does not use reservesTransportErrors
for replay or more precise server-error classification. Predis therefore
retains its documented conservative mutation/read failure classification;
the socket executor's verified NOSCRIPT recovery, bounded redirects and
known-rejection profile are not promised by the Predis profile. Predis close
permanently ends that executor's lifetime, while socket close permits a later
independent reconnection. These differences are preserved.

PhpRedisExecutor is outside this consumer profile because it supports only
integer-valued EVAL replies, while the limiter requires list replies. The new
checks do not add cluster routing, failover guarantees, timing measurements,
algorithm variants or performance claims. All changes remain on the existing
unification branch; no release or main merge.

Independent ordinary source/test review found no blocker in public quota
oracles, both transport directions, cleanup ownership, explicit discovery or
the Redis-version CI conditions. Atomic runtime acceptance remains the
separate Redis 8.4 CI gate; review is not counted as executing that profile.

## Reuse of the packaged script — 2026-12-13

The preceding interoperability revision
`4c4d5057e8900f8a5e76f7ce6ba276622e432969` passed
[CI 49026956349](https://github.com/componenta/rate-limiter-redis/actions/runs/49026956349):
all 20 jobs, including the twelve PHP/Redis/core combinations and real topology
profiles. Its quality run passed 406 cases / 37,903 assertions with 19
environment skips and 99.3% PHP line coverage. The complete PHP mutation result
was 725/725 detected, with no uncovered, untested or timeout entries. These are
the parent revision's results; the changed source requires its own CI run.

### Change and lifetime

Each Engine previously loaded the same 25,229-byte packaged Lua file and
created its own RedisScript. A single function-local static value now retains
the first successfully constructed script. The shared value is a final readonly
RedisScript containing only a source string and a boolean. Executor, keyspace,
options and quota state stay outside that value. Both regular and atomic
backends use it; the entry count is constant and does not grow with tenants.

Keyspace validation still runs before cache access. The null-coalescing
assignment stores the value only after source loading and construction succeed;
an initial failure leaves the slot empty and a subsequent constructor can
retry. This failure-order conclusion comes from source review, not a separate
runtime fault against the packaged file. The general ScriptSource loader
remains uncached.

After the first successful load, new backends in the same PHP execution reuse
those bytes. Replacing or deleting the packaged file during that execution no
longer affects later constructors. Restart long-lived workers after updating
the package. Ordinary PHP requests have separate userland state and do not
share this cache across requests. There is no public cache/reset API.

The only production edit is the local static and cached assignment in Engine.
Public signatures, options, keyspace grammar, error mapping and Lua are
unchanged. Engine SHA256 changes from
`10e993ebb4a5952567884b07dbbef8a3a430da33364925391568c95ccb04e458` to
`ebc8b813786deee0dd35282c681a8ce145e773f5a9300a32956d68c5e25bd4e3`.
Lua remains
`1a8101dffe91ab42296e703faee0903657025f87bc36c5e22d7eafe85d79918b`.

### Existing behavior before and after

The same existing Pest cases ran before and after the edit, with identical
assertion counts and skipped-case names. This is a GREEN baseline, measured
refactor, and GREEN acceptance; no historical production RED is claimed.

| Local gate | Baseline | Candidate |
| --- | ---: | ---: |
| UnitTest and RedisMigrationTest | 212 passed / 13,475 assertions | 212 passed / 13,475 assertions |
| Complete default suite | 369 passed / 28,396 assertions; 56 skips | 369 passed / 28,396 assertions; 56 skips |
| Ordinary Predis interoperability | 2 passed / 18 assertions | 2 passed / 18 assertions |

Runtime: PHP 8.5.13, Pest 4.7.8, PHPUnit 12.5.33, PHPStan 2.4.0, Predis 3.8.0
and an owned loopback Redis 7.4.2 with atomic mode disabled. The 425 collected
default cases include 56 explicit skips: 33 need Redis 8.4; four need the admin
opt-in; five need cluster/failover; two need replication; one needs the AOF
restart job; ten need TLS fixtures; one needs unavailable posix_kill. The
atomic Predis profile retains its real Redis 8.4 CI requirement.

Candidate PHPStan MAX, strict production/disposable Composer validation,
platform requirements, PHP benchmark syntax and git diff checks passed. All
installed shared Redis source files matched
`5b6419b56e24c0f20a1b9b9a358cb052ba431882`; all 36 core source files and both
imported conformance fixtures matched
`1b0b0d43d8ce6b425286fc86b0d0beac0da2505d`. Production dependencies, test
assertions and fixtures were not changed for this optimization. Existing
conformance cases alternate instances with different limits, while the
migration suite checks physical keys, exact Lua bytes and operation effects.

### Reproducible constructor measurement

[compare-construction.py](../benchmarks/compare-construction.py) uses
[constructor-sample.php](../benchmarks/constructor-sample.php) to compare two
complete source/resource trees with one Composer dependency environment and
one PHP executable. Prepare the baseline from the parent revision above, then
run from the candidate checkout:

```sh
python3 benchmarks/compare-construction.py "$BENCH_BASELINE_ROOT" . \
  vendor/autoload.php --php php --rounds 9 --iterations 5000 \
  > constructor-report.json
```

The worker selects only the requested adapter source, including with an
authoritative Composer class map. It rejects preloaded adapter definitions and
missing owned classes; the driver rejects different source/resource inventories
and different packaged Lua bytes. Independent controls reproduced an initial
prototype's fallback to another Engine on an incomplete source tree, then
confirmed rejection after the harness was repaired. A complete baseline still
loads its own Engine even when Composer maps to the candidate. These controls
concern benchmark provenance and are not added to the library's Pest counts.

The final harness ran nine alternating pairs, 5,000 constructions per batch,
in fresh PHP 8.5.13 CLI processes. CLI OPcache, JIT and coverage were disabled.
Class definitions load before measurement. Prepared input contexts are outside
timing; the default profile includes construction of default keyspace/options.
The warm loop includes replacing and releasing the previous instance.

| Warm profile | Backend | Baseline median batch mean, ns | Candidate median batch mean, ns |
| --- | --- | ---: | ---: |
| Prepared inputs | Regular | 2690.2730 | 244.9454 |
| Prepared inputs | Atomic | 2727.3604 | 250.6578 |
| Default inputs | Regular | 2941.9300 | 564.1454 |
| Default inputs | Atomic | 2988.8322 | 566.4110 |

These are medians of batch means, not percentiles of individual calls. First
construction medians were 113,940 and 117,686 ns; initial construction did not
show an improvement. The OS file cache was not flushed, so this is not a
disk-cold startup measurement. Constructor modes reject any executor call.
Eight separate public inspect controls check distinct backend contexts and
literal quota snapshots; both variants emitted identical script bytes,
reservation flags, keys, arguments and operation effects.

| Retained backend objects | Baseline PHP allocation increment, bytes | Candidate increment, bytes |
| ---: | ---: | ---: |
| 1 | 29,632 | 30,040 |
| 64 | 1,852,712 | 41,744 |
| 256 | 7,412,264 | 80,912 |
| 512 | 14,828,072 | 136,208 |

Memory is measured with memory_get_usage(false), including retention from one
discarded warmup, with prepared input objects outside the increment. It is not
RSS. The candidate uses 408 more bytes for a single live backend in this
fixture; sharing benefits multiple live backends. After release it retains
about 29 KB more than baseline until PHP userland state ends. Both variants
still show another 8,192-byte increment after release in the 512-object sample,
so zero-growth or leak-freedom is not inferred.

The JSON output retains every timing pair, memory sample, runtime setting and
source SHA256, and checks unchanged sources after measurement. The final raw
report SHA256 is
`1980cfacedd84b94de5dc3d28010d7ec49f8d33e1d6e9bc2082faec58d7c1374`.
This establishes a reduction in repeated CLI construction and retained PHP
allocations for multiple backends. It establishes no consume, Redis/network,
FPM request or production throughput improvement. No performance threshold is
introduced; operation latency remains the existing round-trip benchmark's
separate scope.

PHP Pro 1.1.3, Pest Testing 1.4.5, Design Software Interfaces 1.1.1 and the
verified original TDD snapshot guided the refactor and ownership review.
Independent ordinary reviews accepted the immutable cache boundary, existing
behavioral coverage and repaired benchmark provenance. Coverage, mutation,
Redis 8.4 and topology acceptance remain the unchanged published CI gates.
All changes remain on refactor/unify-throttle-rate-limiter; no main merge or
release was performed.

## Validated batch uniqueness — 2026-12-13

The public backends already establish distinct canonical bucket digests before
the internal engine builds Redis keys. Their scalar operations construct one
RateLimitCharge; the only multi-input method is RedisAtomicBackend::consumeMany,
which accepts a final readonly RateLimitBatch. Its constructor rejects repeated
digests, including different policies for the same bucket, and native restoration
validates its fields and calls that constructor again. Charges and bucket keys
are also final readonly values with validated restoration. The immutable shared
RedisKeyspace adds one fixed prefix to every digest, an injective mapping within
one backend.

Read-only review compared RateLimitBatch, RateLimitCharge, BucketKey and
AtomicMultiBucketBackendInterface in the core's stable v1.0.0 Git object
29ba06fe1f2d8d50e9bb3113306c61e691f5c4df, CI pin
1b0b0d43d8ce6b425286fc86b0d0beac0da2505d and the installed runtime. All four
files are byte-identical across those sources. The path fixture's version
metadata is not evidence of a separate release. The constructor/restore and
fixed-prefix invariants hold in the existing ^1.0 dependency floor.

The candidate removes only Engine::run's repeated array_unique key traversal
and records the public-input invariant at that point. Internal raw-array entry
points are not the supported consumer API. Batch-size, cost, supported-policy,
resource/horizon and reply validation remain in place. Public signatures,
Lua bytes, persisted records, dependencies and workflow gates are unchanged.
The exact Engine SHA256 is
92f96b004708450752200a64ac33513883c7ad28c25f36a014f15d6f09b37cb2;
its preceding fec0a4e08394a239a1753eea01380e894902c0c0 source is
ebc8b813786deee0dd35282c681a8ce145e773f5a9300a32956d68c5e25bd4e3.

The unchanged public unit suite and real non-atomic Predis/socket integration
passed 196 cases / 13,447 assertions both before and after the scratch candidate.
The candidate used a separately selected complete adapter source tree with a
physical Engine-path check, rather than silently falling back to Composer's
installed adapter. These are GREEN baseline/candidate results; no historical
RED or functional bug fix is claimed.

After copying the byte-identical candidate to the real checkout, final local
acceptance on PHP 8.5.13 and owned loopback Redis 7.4.2 passed 369 cases /
28,396 assertions, PHPStan and strict Composer validation. The separate real
Predis/socket interoperability profile passed two cases / 18 assertions.
The 56 skipped default-suite cases exactly match the earlier accepted skip
name multiset: 33 need Redis 8.4 capability, ten TLS fixtures, five cluster or
failover topology, four administrative opt-ins, two replication topology plus
admin opt-in, one two-phase AOF restart and one unavailable POSIX-signal
capability. They are not passes; broader runtime/server/topology coverage
remains part of the unchanged exact-candidate CI. Tracked inputs stayed stable
during the gates. Source/tests/configuration of the shared dependencies were
not altered for this acceptance.

One fixed-protocol comparison measures the public consumeMany denial path
with prepared, valid, distinct fixed-window charges and a bounded external
executor response fixture. The real backend, core value objects and result
validation execute normally. There is no Redis I/O in this benchmark.
Nine alternating pairs for each of the 1/16/128-bucket profiles produced
54 fresh PHP processes and 162 timed batches on PHP 8.5.13 CLI, with JIT,
CLI OPcache and coverage disabled. Independent keys/ARGV/Lua/effect and public
result oracles run outside the timers. The interval includes loop/assignment,
replacement of results and the same bounded executor capture/return work.

| Distinct buckets | Median paired candidate/baseline | Full paired range | Candidate faster |
| --- | --- | --- | --- |
| 1 | 0.971031 | 0.796964–1.122248 | 5/9 |
| 16 | 0.972160 | 0.914451–1.227886 | 6/9 |
| 128 | 0.897595 | 0.760848–1.043773 | 7/9 |

The 128-bucket profile shows an observed favorable paired median, about 10.2%
lower elapsed time, with two contrary pairs. The small profiles do not establish
a stable speed improvement. For one bucket, the separate process medians are
1,842.2958 ns and 1,888.1124 ns; their ratio is a different statistic from the
median paired ratio. Host scheduling, scaling and temperature are uncontrolled.
No confidence interval, speed threshold, timing-driven test, memory measurement,
Redis-latency claim or universal production improvement is introduced. There
was one complete series, without tuning or rerunning unfavorable results.

The [portable harness and method](../benchmarks/consume-many.md) and
[complete timing projection](evidence/consume-many-comparison-2026-12-13.json)
preserve the measured source identities and every process/sample/pair. The full
raw-report SHA256 is
2eb2a33421c0e4d265d9ebbfcf6ba603517a23a600a3f6fec857aee56aae0401.
The production Engine and published executable harness are byte-identical to
the measured files. This is separate evidence from real Redis behavior tests.

PHP Pro, Pest Testing, the verified original TDD snapshot and Design Software
Interfaces guided the contract and provenance reviews. No tests assert private
method calls, internal object identity or an allocation count to force a
mutation score. Removing production code changes the generated source scope;
the normal exact-candidate CI must provide its own coverage and mutation counts.
No local mutation replay, exclusion, weakened gate or manual detection credit
is used. Work remains on refactor/unify-throttle-rate-limiter; no main merge or
release is performed.
