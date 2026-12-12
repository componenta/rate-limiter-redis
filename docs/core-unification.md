# Rate Limiter core integration

The branch checks the Redis adapter against the same candidate core used by HTTP Throttle: `1b0b0d43d8ce6b425286fc86b0d0beac0da2505d` from `componenta/rate-limiter`. The current core branch adds the local filesystem backend, shares its time conversion with the in-memory backend, and separates the fixed-window-only conformance subset from the full five-policy suite. No Redis production code or public contract is changed here.

## Verification matrix

The existing published-dependency integration jobs are preserved. On `refactor/unify-throttle-rate-limiter`, each of the six PHP 8.4/8.5 and Redis 7.0/7.4/8.4 configurations also executes the full existing adapter test suite and PHPStan against the exact candidate checkout. Atomic batch tests retain their existing Redis 8.4 requirement. The other existing workflows retain their published dependency graph.

The candidate is installed as a root-only Composer path repository with explicit fixture metadata 1.0.0, in the disposable CI checkout only. Verify the checkout SHA, installed lock entry, stable resolution, complete installed source tree, both imported core test fixtures and platform requirements. The production manifest continues to require `componenta/rate-limiter:^1.0`. Fixture metadata does not assert that the candidate is published.

The existing real Redis conformance tests invoke `BackendConformance::run()` and `runAtomic()` where supported, and compare weighted operations, inspection, reset and batch results with the actual PHP in-memory backend. This is cross-package behavioral evidence, not merely an autoload or version check. The core's fixed-window-only subset is not substituted for the full suite.

## Acceptance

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

CI and the existing paired migration benchmark now pin `componenta/redis` at `5b6419b56e24c0f20a1b9b9a358cb052ba431882` on its unification branch. The shared immutable keyspace computes its prefix once; Rate Limiter key bytes, Lua, routing, failure classification and Composer constraints are unchanged.

Local candidate acceptance at consumer `7b5e96b`: PHP 8.5.13 and disposable Redis 7.4.2, 372 passed / 28,455 assertions, PHPStan and platform requirements passed. All installed Redis source files matched the candidate by SHA-256, including RedisKeyspace `3583f87d162d9fcda627659bd6f2802a9e0b486bd117c31abc89cba5568f7c07`. The 51 explicit environment skips need Redis 8.4 or cluster, replication, persistence and TLS fixtures; they are not counted as passed. Existing full CI still owns those gates. The isolated method benchmark does not establish a limiter throughput improvement. No main merge or release.
