# Componenta Redis Rate Limiter

Distributed weighted rate limiting for PHP 8.4+ (64-bit). Implements the existing Componenta rate-limiter backend contracts; no dependency on a framework or Redis PHP extension. All five policies are evaluated atomically on Redis using its own millisecond time.

**Development status:** targets the extended-policy core branch; the dependency must be switched to its compatible release once published. Not yet production-certified. Redis 7.0+ for single-key operations; Redis 8.4+ for multi-key batches.

## Usage

```php
use Componenta\RateLimiter\RateLimiter;
use Componenta\RateLimiter\Policy\TokenBucketPolicy;
use Componenta\RateLimiter\Redis\RedisBackend;
use Componenta\RateLimiter\Redis\RedisKeyspace;
use Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor;

$executor = new RedisSocketExecutor('127.0.0.1:6379');
$backend = new RedisBackend($executor, new RedisKeyspace('production:rl'));
$limiter = new RateLimiter('api', new TokenBucketPolicy(20, 10, 1000), $backend);
$result = $limiter->consume('user:42', 3);
```

All workers must use the same Redis primary/cluster, keyspace, policy and operational bounds. Reuse an executor within a synchronous process; create it after fork (inherited executors reject operations); close all live Redis connections before forking, especially TLS sockets and do not share it across concurrent fiber calls or asynchronous signal handlers. Configure credentials, TLS, finite connection/command timeouts and explicit cluster endpoints using constructor arguments. TLS requires OpenSSL and negotiates TLS 1.2 or 1.3 with certificate and endpoint-name validation. Set `tls: true` and optional `tlsCaFile` for a private CA; `tlsClientCertificate` and `tlsClientKey` enable mutual TLS (PEM files, unencrypted key; a combined PEM may omit `tlsClientKey`). Each redirected endpoint must independently match its certificate. No option disables certificate verification. Keep private-key files access-restricted. Connection and command timeouts are per connection/command, not a single end-to-end deadline across redirects; DNS resolution is subject to the system resolver. No credentials in keys. Use HMAC-derived subject identifiers when confidentiality matters.

`RedisAtomicBackend` additionally implements `AtomicMultiBucketBackendInterface`. It shares the same representation as `RedisBackend`. Pass it to the core `CompositeRateLimiter`. Every charge is validated even after a quota denial; denial never debits any bucket. In Redis Cluster, use an explicit hash tag shared by all buckets participating in an atomic batch, e.g. `new RedisKeyspace('production:rl', 'auth')`. Enable `cluster: true` on the executor and explicitly allow every advertised node endpoint, including possible failover primaries. All batch keys must be in one slot; cross-slot batches are rejected. Co-location concentrates load. A failed connection invalidates its cached slot mappings and rotates a failed bootstrap endpoint for later independent operations; it never replays an indeterminate mutation. Do not vary the keyspace between single and composite operations.

## State and consistency

Each canonical bucket digest maps to one Redis string. State format v1 stores algorithm, canonical policy fingerprint, parameters, last accepted timestamp, logical expiry and validated payload as canonical pipe-delimited integers. Token bucket and GCRA use equivalent scaled integer debt but distinct fingerprints. Fixed windows are anchored at first acceptance; sliding logs are exact and coalesce the same millisecond; sliding counters approximate rolling usage; all costs and retry/reset results follow core semantics.

The script declares explicit default Redis 7+ script flags, rejecting execution on read-only replicas even for inspection or denial. It checks the executing node's version (multi-key batches require 8.4+ even on denial), samples TIME once, validates every input and existing state, and computes results before any mutation. A single-key commit is SET PXAT; a batch commit is one Redis 8.4 MSETEX PXAT. Its shared physical expiry is the latest individual logical deadline. Shorter-lived records may remain physically present until that deadline; they are logically absent at their own expiry. Inspection and denial never create state or extend expiry. Reset removes only a compatible active bucket. Corrupt records and clock regression on retained records fail rather than restore quota. Lua arithmetic is bounded to 2^52-1 and serializes integers with explicit decimal formatting.

## Operational bounds

Default options: maxLogEntries=1024, maxRecordBytes=65536, maxBatchSize=128, maxBatchBytes=1048576, maxRecoveryHorizonMilliseconds=86400000. These are conservative starting configuration limits, not measured production latency guarantees. A log is supported only when min(capacity, windowMilliseconds) fits the entry bound. Records and cumulative batch input/output are byte-bounded. All deployments sharing a keyspace must agree on bounds; raising/lowering them requires planning. Native PHP restoration of `RedisBackendOptions` and `RedisKeyspace` revalidates the full field set, types and constructor constraints. Do not deserialize untrusted PHP input. Exact log transition is O(n); inspection and denied batches do not copy/materialize an accepted journal. The flat parsed journal reuses validated canonical decimal fields when persisting its surviving suffix; only changed or new fields are formatted. Other transitions are O(1), plus bounded serialization and Redis/network cost. Batch is proportional to the aggregate work. No global bucket scans, locks or background maintenance. Redis itself expires keys.

## Failure model

Normal denial is a result; infrastructure errors are exceptions from the core. Unexpected or lost mutating responses are indeterminate; do not blindly retry, including reset (which could erase subsequent consumption). No local fallback or automatic fail-open. Confirmed server-side rejections (e.g. READONLY, TRYAGAIN or ACL denial) are known no-commit failures. Under memory or persistence pressure Redis may refuse the entire write-capable script, including inspection, denial or reset; these are operational failures, not quota denials. The provided RESP2 transport retries only explicit NOSCRIPT (EVAL fallback) and bounded MOVED/ASK redirections to allowed endpoints; never retries a network error. Custom executors must meet the same contract. The initial transport uses PHP streams rather than PhpRedis to avoid hidden write retries; additional clients may implement the executor contract after verification.

Use a dedicated Redis instance or isolated keyspace, a finite positive `maxmemory` sized to the workload, and `maxmemory-policy noeviction`. Configure Redis ACLs for EVAL/EVALSHA, TIME, STRLEN, GET, PEXPIRETIME, SET, DEL, MSETEX (batch), AUTH and ASKING (as needed). Use primary-only connections, keep replica-read-only enabled, use TLS where appropriate, and restrict credentials/key patterns. A writable replica or a split-brain primary is outside the consistency guarantee. An active quota removed externally, evicted, lost on restart or rolled back by failover cannot be reconstructed. Redis async replication is not a failover-proof linearizable store. Clock discipline is required; the adapter cannot detect arbitrary forward jumps or clock regression after physical state loss. Guaranteed all-or-nothing behavior is scoped to the healthy authoritative Redis primary and supported same-slot domain.

## Development

Until the extended core branch is released, configure its VCS repository in the root Composer project:

```sh
composer config repositories.rate-limiter vcs https://github.com/componenta/rate-limiter.git
composer install
composer test
REDIS_ENDPOINT=127.0.0.1:6379 REDIS_ATOMIC=1 composer test
composer analyse
```

The real-Redis integration tests require a dedicated test instance and unique prefixes. Set REDIS_ATOMIC=1 only on Redis 8.4+. CI targets PHP 8.4/8.5 with Redis 7.0/7.4/8.4, a dedicated three-primary Redis 8.4 cluster with slot migration, a disposable primary/replica with controlled promotion, and mutual TLS using ephemeral certificates. Admin tests (CONFIG, CLUSTER SETSLOT, MIGRATE, REPLICAOF) require REDIS_TEST_ADMIN=1: never enable them against production. Replication tests cover controlled promotion after observed replication and deliberate promotion of a stale replica after acknowledged but unreplicated consumption. They demonstrate the failover durability limitation, not automatic failover or split-brain prevention. Deterministic real-server conformance and differential tests use a test-only script with a controllable clock; the production script never accepts client timestamps. Fork-based concurrency and fake-server transport fault tests require pcntl. Run `composer test:coverage` with PCOV or Xdebug and `REDIS_ENDPOINT` / `REDIS_ATOMIC` for measured PHP line coverage; this excludes Lua. The TLS CI job runs combined PHP line coverage with both a regular Redis and a real mutual TLS Redis. Run `composer stress` on disposable Redis 8.4+ to verify weighted single/batch contention across eight processes and 16,000 operations per round; `STRESS_ROUNDS=30` (CI) exercises 480,000 operations using long-lived worker connections and independent per-round quota assertions. Allocated PHP memory growth is an observation, not a process RSS or leak guarantee. `composer bench:large-log` exercises the hard aggregate byte and journal limits using preseeded valid state and reports the latency of a near-limit batch. Such batches are not recommended for latency-sensitive traffic: Redis executes Lua serially, and the maximum configurable byte budget is not a wall-clock budget. Run `composer bench` against a disposable Redis instance to measure end-to-end serial p50/p95/p99 and throughput for each policy, full rolling logs and a 16-key batch. Results depend on the machine, network, Redis configuration and load; no production latency guarantee is claimed. `composer test:mutation` measures PHP mutation coverage using Pest; the separate Lua numeric and curated semantic mutant tests run production arithmetic in Redis and compare against an independent PHP reference. A curated Lua mutant set is not exhaustive mutation coverage.

MIT.
