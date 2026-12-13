<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

use Componenta\RateLimiter\{BucketKey, RateLimitCharge, RateLimitResult, RateLimitSnapshot};
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, GcraPolicy, SlidingWindowCounterPolicy, SlidingWindowLogPolicy, TokenBucketPolicy};
use Componenta\RateLimiter\Redis\RedisBackendOptions;
use Componenta\Redis\{RedisKeyspace, RedisScriptExecutorInterface};

/** @internal Shared single-bucket API and lifecycle of a live Redis backend. */
trait SingleBucketOperations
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
