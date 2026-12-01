<?php

declare(strict_types=1);

use Componenta\RateLimiter\Backend\InMemoryBackend;
use Componenta\RateLimiter\{BucketKey, RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, GcraPolicy, SlidingWindowCounterPolicy, SlidingWindowLogPolicy, TokenBucketPolicy};
use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisBackend, RedisBackendOptions, RedisKeyspace, RedisScriptExecutorInterface};
use Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor;
use Componenta\RateLimiter\Tests\{BackendConformance, TestClock};

require_once __DIR__ . '/../vendor/componenta/rate-limiter/tests/BackendConformance.php';
require_once __DIR__ . '/../vendor/componenta/rate-limiter/tests/TestClock.php';

/** Test-only clock injection; stable script source across timestamps. */
final class ControlledRedisClock implements RedisScriptExecutorInterface
{
    public function __construct(private readonly RedisScriptExecutorInterface $inner, private readonly TestClock $clock) {}

    public function execute(string $script, array $keys, array $arguments, bool $mutating): array
    {
        $script = str_replace(
            'local M = 4503599627370495',
            "local M = 4503599627370495\nlocal testNow = tonumber(table.remove(ARGV))",
            $script,
            $first,
        );
        $script = str_replace(
            'local time = redis.call("TIME")',
            'local time = {string.format("%.0f",math.floor(testNow/1000)), string.format("%.0f",(testNow%1000)*1000)}',
            $script,
            $second,
        );
        if ($first !== 1 || $second !== 1) {
            throw new LogicException('Test clock injection target changed.');
        }
        $arguments[] = (string) $this->clock->ms;
        return $this->inner->execute($script, $keys, $arguments, $mutating);
    }
}

function controlledFixture(): array
{
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Set REDIS_ENDPOINT for real-server conformance.');
    }
    $clock = new TestClock();
    // Keep actual Redis TTLs in the future while moving the simulated clock.
    // The logical expiry path must independently discard expired records.
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $executor = new ControlledRedisClock(new RedisSocketExecutor($endpoint), $clock);
    $backend = new RedisAtomicBackend($executor, new RedisKeyspace('conformance:' . bin2hex(random_bytes(8)), 'test'));
    return [$backend, $clock];
}

test('reuses core single-bucket conformance against real Redis', function (): void {
    $count = BackendConformance::run(static function (): array {
        [$backend, $clock] = controlledFixture();
        return [$backend, static function (int $milliseconds) use ($clock): void {
            $clock->ms += $milliseconds;
        }];
    });
    expect($count)->toBeGreaterThan(50);
});

test('reuses core atomic conformance against real Redis 8.4', function (): void {
    if (getenv('REDIS_ATOMIC') !== '1') {
        test()->markTestSkipped('Requires Redis 8.4+.');
    }
    $count = BackendConformance::runAtomic(static function (): array {
        [$backend, $clock] = controlledFixture();
        return [$backend, static function (int $milliseconds) use ($clock): void {
            $clock->ms += $milliseconds;
        }];
    });
    expect($count)->toBeGreaterThan(30);
});

test('seeded differential sequence matches the PHP reference backend', function (): void {
    [$redis, $clock] = controlledFixture();
    $memory = new InMemoryBackend($clock, 100, 1024);
    $policies = [
        new FixedWindowPolicy(12, 31),
        new SlidingWindowLogPolicy(12, 41),
        new SlidingWindowCounterPolicy(12, 37),
        new TokenBucketPolicy(12, 7, 23),
        new GcraPolicy(12, 7, 23),
    ];
    $keys = array_map(fn (int $i) => BucketKey::from('differential', (string) $i), range(0, 4));
    $random = new Random\Randomizer(new Random\Engine\Mt19937(218907));
    for ($i = 0; $i < 1000; ++$i) {
        $clock->ms += $random->getInt(0, 12);
        $index = $random->getInt(0, 4);
        $key = $keys[$index];
        $policy = $policies[$index];
        $op = $random->getInt(0, 9);
        if ($op === 0) {
            $memory->reset($key, $policy);
            $redis->reset($key, $policy);
        } elseif ($op <= 2) {
            expect(serialize($redis->inspect($key, $policy)))->toBe(serialize($memory->inspect($key, $policy)));
        } elseif ($op === 3 && getenv('REDIS_ATOMIC') === '1') {
            $other = ($index + 1) % count($policies);
            $batch = new RateLimitBatch(
                new RateLimitCharge($key, $policy, $random->getInt(1, 12)),
                new RateLimitCharge($keys[$other], $policies[$other], $random->getInt(1, 12)),
            );
            expect(serialize($redis->consumeMany($batch)))->toBe(serialize($memory->consumeMany($batch)));
        } else {
            $cost = $random->getInt(1, 12);
            expect(serialize($redis->consume($key, $policy, $cost)))->toBe(serialize($memory->consume($key, $policy, $cost)));
        }
        expect(serialize($redis->inspect($key, $policy)))->toBe(serialize($memory->inspect($key, $policy)));
    }
    foreach ($keys as $i => $key) {
        $redis->reset($key, $policies[$i]);
    }
});

test('near binary64 range boundaries preserve decimal values and quota arithmetic', function (): void {
    [$redis, $clock] = controlledFixture();
    $memory = new InMemoryBackend($clock, 10, 1024);
    $m = 4503599627370495;
    $policies = [
        new FixedWindowPolicy($m, 10000),
        new TokenBucketPolicy($m, $m-1, 1),
        new GcraPolicy($m, $m-1, 1),
        new SlidingWindowCounterPolicy(intdiv($m, 2), 2),
    ];
    foreach ($policies as $i => $policy) {
        $key = BucketKey::from('boundary', (string) $i);
        foreach ([$policy->capacity - 1, 1, 1] as $cost) {
            expect(serialize($redis->consume($key, $policy, $cost)))->toBe(serialize($memory->consume($key, $policy, $cost)));
        }
        ++$clock->ms;
        expect(serialize($redis->inspect($key, $policy)))->toBe(serialize($memory->inspect($key, $policy)));
        $redis->reset($key, $policy);
    }
});
