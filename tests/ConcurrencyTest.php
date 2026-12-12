<?php

declare(strict_types=1);

use Componenta\RateLimiter\{BucketKey, RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisBackend};
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\RedisSocketExecutor;

test('parallel processes cannot overspend one or several quotas', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '' || !function_exists('pcntl_fork')) {
        test()->markTestSkipped('Requires real Redis and pcntl.');
    }
    $atomic = getenv('REDIS_ATOMIC') === '1';
    $space = new RedisKeyspace('concurrency:' . bin2hex(random_bytes(8)), 'test');
    $key = BucketKey::from('api', 'shared');
    $other = BucketKey::from('api', 'other');
    $policy = new FixedWindowPolicy(100, 60000);
    $large = new FixedWindowPolicy(1000, 60000);
    $children = [];
    // Each child creates its own connection after fork. Exit code carries
    // the number of accepted operations (at most 50).
    for ($i = 0; $i < 8; ++$i) {
        $pid = pcntl_fork();
        if ($pid === -1) {
            throw new RuntimeException('Cannot fork worker.');
        }
        if ($pid === 0) {
            try {
                $executor = new RedisSocketExecutor($endpoint);
                $backend = $atomic ? new RedisAtomicBackend($executor,$space) : new RedisBackend($executor,$space);
                $count = 0;
                for ($j = 0; $j < 50; ++$j) {
                    $result = $atomic
                        ? $backend->consumeMany(new RateLimitBatch(new RateLimitCharge($key,$policy),new RateLimitCharge($other,$large)))
                        : $backend->consume($key,$policy,1);
                    $count += (int) $result->accepted;
                }
                exit($count);
            } catch (Throwable $e) {
                fwrite(STDERR, $e::class . ': ' . $e->getMessage() . PHP_EOL);
                exit(250);
            }
        }
        $children[] = $pid;
    }
    $accepted = 0;
    $statuses = [];
    foreach ($children as $pid) {
        pcntl_waitpid($pid, $status);
        $statuses[] = pcntl_wifexited($status) && pcntl_wexitstatus($status) <= 50;
        $accepted += pcntl_wexitstatus($status);
    }
    $backend = new RedisBackend(new RedisSocketExecutor($endpoint),$space);
    try {
        expect($statuses)->not->toContain(false);
        expect($accepted)->toBe(100);
        expect($backend->inspect($key,$policy)->remaining)->toBe(0);
        if ($atomic) {
            expect($backend->inspect($other,$large)->remaining)->toBe(900);
        }
    } finally {
        $backend->reset($key,$policy);
        $backend->reset($other,$large);
    }
});
