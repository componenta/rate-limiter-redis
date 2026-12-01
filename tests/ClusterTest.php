<?php

declare(strict_types=1);

use Componenta\RateLimiter\{BucketKey, RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Exception\UnsupportedPolicyException;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisBackend, RedisKeyspace};
use Componenta\RateLimiter\Redis\Internal\ClusterSlot;
use Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor;

test('real three-primary cluster routes across slots and shares same-slot atomic quota', function (): void {
    $configured = getenv('REDIS_CLUSTER_NODES');
    if ($configured === false || $configured === '') {
        test()->markTestSkipped('Set REDIS_CLUSTER_NODES to three advertised primary endpoints.');
    }
    $nodes = explode(',', $configured);
    $executor = new RedisSocketExecutor($nodes[0], cluster: true, clusterNodes: $nodes);
    $other = new RedisSocketExecutor($nodes[count($nodes)-1], cluster: true, clusterNodes: $nodes);
    $prefix = 'cluster:' . bin2hex(random_bytes(8));
    $space = new RedisKeyspace($prefix);
    $first = new RedisBackend($executor,$space);
    $second = new RedisAtomicBackend($other,$space);
    $policy = new FixedWindowPolicy(3,60000);
    // The test workflow creates three primaries with these slot ranges.
    $keys = [];
    for ($i=0; $i<1000 && count($keys)<3; ++$i) {
        $key = BucketKey::from('cluster', (string) $i);
        $slot = ClusterSlot::of($space->key($key));
        $range = $slot<=5460 ? 0 : ($slot<=10922 ? 1 : 2);
        $keys[$range] = $key;
    }
    expect(count($keys))->toBe(3);
    try {
        foreach ($keys as $key) {
            expect($first->consume($key,$policy,2)->accepted)->toBeTrue();
            expect($second->inspect($key,$policy)->remaining)->toBe(1);
        }
        expect(fn () => $second->consumeMany(new RateLimitBatch(
            new RateLimitCharge($keys[0],$policy),
            new RateLimitCharge($keys[1],$policy),
        )))->toThrow(UnsupportedPolicyException::class);
        expect($first->inspect($keys[0],$policy)->remaining)->toBe(1);
        expect($first->inspect($keys[1],$policy)->remaining)->toBe(1);
    } finally {
        foreach ($keys as $key) {
            $first->reset($key,$policy);
        }
    }

    $tagged = new RedisKeyspace($prefix,'atomic');
    $batchBackend = new RedisAtomicBackend($executor,$tagged);
    $single = new RedisBackend($other,$tagged);
    $a=RateLimitCharge::from('cluster','a',new FixedWindowPolicy(2,60000));
    $b=RateLimitCharge::from('cluster','b',new FixedWindowPolicy(1,60000));
    try {
        expect($batchBackend->consumeMany(new RateLimitBatch($a,$b))->accepted)->toBeTrue();
        expect($single->inspect($a->key,$a->policy)->remaining)->toBe(1);
        expect($batchBackend->consumeMany(new RateLimitBatch($a,$b))->accepted)->toBeFalse();
        expect($single->inspect($a->key,$a->policy)->remaining)->toBe(1);
        expect($single->inspect($b->key,$b->policy)->remaining)->toBe(0);
    } finally {
        $single->reset($a->key,$a->policy);
        $single->reset($b->key,$b->policy);
    }
});
