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


test('retained state rejects clock regression without changing accepted quota', function (): void {
    [$backend,$clock]=controlledFixture();
    $key=BucketKey::from('clock','regression');
    $policy=new FixedWindowPolicy(5,1000);
    expect($backend->consume($key,$policy,2)->accepted)->toBeTrue();
    --$clock->ms;
    expect(fn()=> $backend->inspect($key,$policy))->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
    expect(fn()=> $backend->consume($key,$policy,1))->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
    expect(fn()=> $backend->reset($key,$policy))->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
    ++$clock->ms;
    expect($backend->inspect($key,$policy)->remaining)->toBe(3);
    $backend->reset($key,$policy);
});

test('sliding log coalesces weighted costs and prunes the exact half-open boundary', function (): void {
    [$backend,$clock]=controlledFixture();
    $key=BucketKey::from('log','weighted-boundary');
    $policy=new SlidingWindowLogPolicy(10,100);
    expect($backend->consume($key,$policy,2)->accepted)->toBeTrue();
    expect($backend->consume($key,$policy,3)->accepted)->toBeTrue();
    $clock->ms+=20;
    expect($backend->consume($key,$policy,4)->accepted)->toBeTrue();
    $result=$backend->consume($key,$policy,7);
    expect($result->accepted)->toBeFalse()->and($result->snapshot->remaining)->toBe(1)->and($result->retryAfterMilliseconds)->toBe(100);
    $clock->ms+=80;
    expect($backend->inspect($key,$policy)->remaining)->toBe(6);
    $result=$backend->consume($key,$policy,6);
    expect($result->accepted)->toBeTrue()->and($result->snapshot->remaining)->toBe(0);
    $clock->ms+=20;
    expect($backend->inspect($key,$policy)->remaining)->toBe(4);
    $backend->reset($key,$policy);
});

test('planned records and aggregate batch byte budgets never cause partial debits', function (): void {
    if (getenv('REDIS_ATOMIC')!=='1') {
        test()->markTestSkipped('Requires Redis 8.4+.');
    }
    $endpoint=getenv('REDIS_ENDPOINT');
    if ($endpoint===false || $endpoint==='') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $clock=new TestClock();
    $clock->ms=(int)(microtime(true)*1000)+600000;
    $executor=new ControlledRedisClock(new RedisSocketExecutor($endpoint),$clock);
    $space=new RedisKeyspace('budget:' . bin2hex(random_bytes(8)),'budget');
    $backend=new RedisAtomicBackend($executor,$space,new RedisBackendOptions(maxLogEntries:64,maxRecordBytes:512,maxBatchBytes:4096));
    $fixed=RateLimitCharge::from('budget','fixed',new FixedWindowPolicy(100,10000));
    $log=RateLimitCharge::from('budget','log',new SlidingWindowLogPolicy(64,10000));
    try {
        $refused=false;
        for($i=0;$i<64;++$i) {
            ++$clock->ms;
            $beforeFixed=$backend->inspect($fixed->key,$fixed->policy)->remaining;
            $beforeLog=$backend->inspect($log->key,$log->policy)->remaining;
            try {
                expect($backend->consumeMany(new RateLimitBatch($fixed,$log))->accepted)->toBeTrue();
            } catch (\Componenta\RateLimiter\Exception\BackendCapacityException) {
                expect($backend->inspect($fixed->key,$fixed->policy)->remaining)->toBe($beforeFixed);
                expect($backend->inspect($log->key,$log->policy)->remaining)->toBe($beforeLog);
                $refused=true;
                break;
            }
        }
        expect($refused)->toBeTrue();
    } finally {
        $backend->reset($fixed->key,$fixed->policy);
        $backend->reset($log->key,$log->policy);
    }
    $backend=new RedisAtomicBackend($executor,$space,new RedisBackendOptions(maxRecordBytes:512,maxBatchBytes:512));
    $charges=[];
    for($i=0;$i<6;++$i) {
        $charges[]=RateLimitCharge::from('budget',(string)$i,new FixedWindowPolicy(2,10000));
    }
    expect(fn()=> $backend->consumeMany(new RateLimitBatch(...$charges)))->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
    foreach($charges as $charge) {
        expect($backend->inspect($charge->key,$charge->policy)->remaining)->toBe(2);
    }
});
