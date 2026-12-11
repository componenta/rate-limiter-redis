# Rate Limiter core integration

The branch checks the Redis adapter against the same candidate core used by HTTP Throttle: `1b0b0d43d8ce6b425286fc86b0d0beac0da2505d` from `componenta/rate-limiter`. The current core branch adds the local filesystem backend, shares its time conversion with the in-memory backend, and separates the fixed-window-only conformance subset from the full five-policy suite. No Redis production code or public contract is changed here.

## Verification matrix

The existing published-dependency integration jobs are preserved. On `refactor/unify-throttle-rate-limiter`, each of the six PHP 8.4/8.5 and Redis 7.0/7.4/8.4 configurations also executes the full existing adapter test suite and PHPStan against the exact candidate checkout. Atomic batch tests retain their existing Redis 8.4 requirement. The other existing workflows retain their published dependency graph.

The candidate is installed as a root-only Composer path repository with explicit fixture metadata 1.0.0, in the disposable CI checkout only. Verify the checkout SHA, installed lock entry, stable resolution, complete installed source tree, both imported core test fixtures and platform requirements. The production manifest continues to require `componenta/rate-limiter:^1.0`. Fixture metadata does not assert that the candidate is published.

The existing real Redis conformance tests invoke `BackendConformance::run()` and `runAtomic()` where supported, and compare weighted operations, inspection, reset and batch results with the actual PHP in-memory backend. This is cross-package behavioral evidence, not merely an autoload or version check. The core's fixed-window-only subset is not substituted for the full suite.

## Acceptance

Previous published graph: [CI](https://github.com/componenta/rate-limiter-redis/actions/runs/48206879759) on `3272e49c1d29a6971960ae249c7c213172ac32e2` passed. The new exact-source matrix requires its own successful CI result before acceptance. No test exclusions, lowered quality thresholds, source changes, main merge or release are authorized by this change.
