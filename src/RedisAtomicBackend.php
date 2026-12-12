<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis;

use Componenta\RateLimiter\{AtomicMultiBucketBackendInterface, BucketKey, CompositeRateLimitResult, RateLimitBackendInterface, RateLimitBatch, RateLimitCharge, RateLimitResult, RateLimitSnapshot};
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, GcraPolicy, SlidingWindowCounterPolicy, SlidingWindowLogPolicy, TokenBucketPolicy};
use Componenta\RateLimiter\Redis\Internal\Engine;
use Componenta\Redis\{RedisKeyspace, RedisScriptExecutorInterface};

/** Multi-key writes require Redis 8.4+ and a single atomic consistency domain. */
final class RedisAtomicBackend implements RateLimitBackendInterface, AtomicMultiBucketBackendInterface
{
    private readonly Engine $engine;

    public function __construct(
        RedisScriptExecutorInterface $executor,
        RedisKeyspace $keyspace = new RedisKeyspace('componenta:rl:v1'),
        RedisBackendOptions $options = new RedisBackendOptions(),
    ) {
        $this->engine = new Engine($executor, $keyspace, $options);
    }

    public function consume(BucketKey $key, FixedWindowPolicy|GcraPolicy|SlidingWindowCounterPolicy|SlidingWindowLogPolicy|TokenBucketPolicy $policy, int $cost): RateLimitResult
    {
        $result = $this->engine->consume([new RateLimitCharge($key, $policy, $cost)]);
        return new RateLimitResult($result->accepted, $result->snapshots[0], $result->retryAfterMilliseconds);
    }

    public function consumeMany(RateLimitBatch $batch): CompositeRateLimitResult
    {
        return $this->engine->consume($batch->charges);
    }

    public function inspect(BucketKey $key, FixedWindowPolicy|GcraPolicy|SlidingWindowCounterPolicy|SlidingWindowLogPolicy|TokenBucketPolicy $policy): RateLimitSnapshot
    {
        return $this->engine->inspect(new RateLimitCharge($key, $policy));
    }

    public function reset(BucketKey $key, FixedWindowPolicy|GcraPolicy|SlidingWindowCounterPolicy|SlidingWindowLogPolicy|TokenBucketPolicy $policy): void
    {
        $this->engine->reset(new RateLimitCharge($key, $policy));
    }

    /** @return array<array-key, mixed> */
    public function __serialize(): array
    {
        throw new \LogicException('A live Redis backend cannot be serialized.');
    }

    /** @param array<array-key, mixed> $data */
    public function __unserialize(array $data): void
    {
        throw new \LogicException('A live Redis backend cannot be deserialized.');
    }
}
