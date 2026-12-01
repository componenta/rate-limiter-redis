<?php

declare(strict_types=1);

use Componenta\RateLimiter\{BucketKey, RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Exception\PolicyMismatchException;
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, GcraPolicy, SlidingWindowCounterPolicy, SlidingWindowLogPolicy, TokenBucketPolicy};
use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisBackend, RedisKeyspace};
use Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor;

function integrationExecutor(): RedisSocketExecutor
{
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Set REDIS_ENDPOINT to run real Redis integration tests.');
    }
    return new RedisSocketExecutor($endpoint);
}

test('all five policies share authoritative state across independent clients', function (): void {
    $executor = integrationExecutor();
    $other = integrationExecutor();
    $space = new RedisKeyspace('test:' . bin2hex(random_bytes(8)));
    $one = new RedisBackend($executor, $space);
    $two = new RedisBackend($other, $space);
    foreach ([
        new FixedWindowPolicy(4, 60000),
        new SlidingWindowLogPolicy(4, 60000),
        new SlidingWindowCounterPolicy(4, 60000),
        new TokenBucketPolicy(4, 1, 60000),
        new GcraPolicy(4, 1, 60000),
    ] as $i => $policy) {
        $key = BucketKey::from('integration', (string) $i);
        try {
            expect($one->inspect($key, $policy)->remaining)->toBe(4);
            expect($one->consume($key, $policy, 3)->accepted)->toBeTrue();
            expect($two->consume($key, $policy, 2)->accepted)->toBeFalse();
            expect($two->inspect($key, $policy)->remaining)->toBe(1);
            expect(fn () => $two->reset($key, new FixedWindowPolicy(5, 60000)))->toThrow(PolicyMismatchException::class);
            $two->reset($key, $policy);
            expect($one->inspect($key, $policy)->remaining)->toBe(4);
        } finally {
            $one->reset($key, $policy);
        }
    }
});

test('real Redis MSETEX batch is all or nothing and interoperates with single operations', function (): void {
    $executor = integrationExecutor();
    if (getenv('REDIS_ATOMIC') !== '1') {
        test()->markTestSkipped('MSETEX requires Redis 8.4+; set REDIS_ATOMIC=1.');
    }
    $space = new RedisKeyspace('test:' . bin2hex(random_bytes(8)), 'integration');
    $backend = new RedisAtomicBackend($executor, $space);
    $first = RateLimitCharge::from('api', 'a', new FixedWindowPolicy(2, 60000));
    $second = RateLimitCharge::from('api', 'b', new SlidingWindowLogPolicy(1, 30000));
    try {
        expect($backend->consumeMany(new RateLimitBatch($first,$second))->accepted)->toBeTrue();
        $denied = $backend->consumeMany(new RateLimitBatch($first,$second));
        expect($denied->accepted)->toBeFalse()->and($denied->snapshots[0]->remaining)->toBe(1);
        expect($backend->inspect($first->key,$first->policy)->remaining)->toBe(1);
        $backend->reset($second->key,$second->policy);
        expect($backend->consumeMany(new RateLimitBatch($first,$second))->accepted)->toBeTrue();
        expect($backend->inspect($first->key,$first->policy)->remaining)->toBe(0);
    } finally {
        $backend->reset($first->key,$first->policy);
        $backend->reset($second->key,$second->policy);
    }
});
