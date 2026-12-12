<?php

declare(strict_types=1);

use Componenta\RateLimiter\{BucketKey, RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, SlidingWindowLogPolicy, SlidingWindowCounterPolicy, TokenBucketPolicy, GcraPolicy};
use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisBackend};
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\Internal\RespConnection;
use Componenta\Redis\Transport\RedisSocketExecutor;
use Componenta\RateLimiter\Tests\TestClock;

require_once __DIR__ . '/Support/ControlledRedisClock.php';

test('AOF restart preserves quota bytes, absolute expiry and subsequent decisions', function (): void {
    $phase = getenv('REDIS_PERSISTENCE_PHASE');
    $endpoint = getenv('REDIS_PERSISTENCE_ENDPOINT');
    $fixture = getenv('REDIS_PERSISTENCE_FIXTURE');
    if (!in_array($phase,['seed','verify'],true) || $endpoint === false || $fixture === false || getenv('REDIS_TEST_ADMIN') !== '1') {
        test()->markTestSkipped('Requires the disposable two-phase AOF restart job.');
    }

    $atomic = getenv('REDIS_ATOMIC') === '1';
    $clock = new TestClock();
    if ($phase === 'seed') {
        $clock->ms = (int) (microtime(true) * 1000) + 600000;
        $prefix = 'persistence:' . bin2hex(random_bytes(12));
    } else {
        $metadata = json_decode(file_get_contents($fixture),true,512,JSON_THROW_ON_ERROR);
        $clock->ms = $metadata['now'];
        $prefix = $metadata['prefix'];
    }

    $space = new RedisKeyspace($prefix,'persistence');
    $transport = new RedisSocketExecutor($endpoint);
    $backend = new RedisAtomicBackend(new ControlledRedisClock($transport,$clock),$space);
    $realTime = new RedisBackend($transport,$space);
    $admin = new RespConnection('tcp://' . $endpoint,1.0,2.0);
    $policies = [
        new FixedWindowPolicy(4,60000),
        new SlidingWindowLogPolicy(4,60000),
        new SlidingWindowCounterPolicy(4,60000),
        new TokenBucketPolicy(4,1,60000),
        new GcraPolicy(4,1,60000),
    ];
    $charges = [];
    foreach ($policies as $i=>$policy) {
        $charges[] = new RateLimitCharge(BucketKey::from('persistence',(string)$i),$policy,2);
    }
    $short = BucketKey::from('persistence','short-lived');
    $shortPolicy = new FixedWindowPolicy(1,10000);
    $capture = static function () use ($admin,$space,$charges): array {
        $records = [];
        foreach ($charges as $charge) {
            $key = $space->key($charge->key->digest);
            $records[] = [$admin->request(['GET',$key]),$admin->request(['PEXPIRETIME',$key])];
        }
        return $records;
    };

    if ($phase === 'seed') {
        if ($atomic) {
            expect($backend->consumeMany(new RateLimitBatch(...$charges))->accepted)->toBeTrue();
        } else {
            foreach ($charges as $charge) {
                expect($backend->consume($charge->key,$charge->policy,$charge->cost)->accepted)->toBeTrue();
            }
        }
        $snapshots = [];
        foreach ($charges as $charge) {
            $snapshot = $backend->inspect($charge->key,$charge->policy);
            expect($snapshot->remaining)->toBe(2);
            $snapshots[] = [$snapshot->limit,$snapshot->remaining,$snapshot->resetAfterMilliseconds];
        }
        $records = $capture();
        foreach ($records as [$raw,$deadline]) {
            expect(is_string($raw) && $deadline > $clock->ms)->toBeTrue();
        }
        expect($realTime->consume($short,$shortPolicy,1)->accepted)->toBeTrue();
        $shortDeadline = $admin->request(['PEXPIRETIME',$space->key($short->digest)]);
        expect($shortDeadline)->toBeGreaterThan((int)(microtime(true)*1000));
        $payload = json_encode(['now'=>$clock->ms,'prefix'=>$prefix,'records'=>$records,'snapshots'=>$snapshots,'shortDeadline'=>$shortDeadline],JSON_THROW_ON_ERROR);
        expect(file_put_contents($fixture,$payload))->toBe(strlen($payload));
        $transport->close();
        return;
    }

    try {
        expect($capture())->toBe($metadata['records']);
        foreach ($charges as $i=>$charge) {
            $snapshot = $backend->inspect($charge->key,$charge->policy);
            expect([$snapshot->limit,$snapshot->remaining,$snapshot->resetAfterMilliseconds])->toBe($metadata['snapshots'][$i]);
        }
        // Expiration happened before recovery. The absolute deadline must
        // not become a fresh relative TTL when AOF commands are replayed.
        expect((int)(microtime(true)*1000))->toBeGreaterThanOrEqual($metadata['shortDeadline']);
        expect($admin->request(['GET',$space->key($short->digest)]))->toBeNull();
        expect($realTime->inspect($short,$shortPolicy)->remaining)->toBe(1);
        if ($atomic) {
            expect($backend->consumeMany(new RateLimitBatch(...$charges))->accepted)->toBeTrue();
            $before = $capture();
            expect($backend->consumeMany(new RateLimitBatch(...$charges))->accepted)->toBeFalse();
            expect($capture())->toBe($before);
        } else {
            foreach ($charges as $charge) {
                expect($backend->consume($charge->key,$charge->policy,2)->accepted)->toBeTrue();
                expect($backend->consume($charge->key,$charge->policy,1)->accepted)->toBeFalse();
            }
        }
        foreach ($charges as $charge) {
            expect($backend->inspect($charge->key,$charge->policy)->remaining)->toBe(0);
        }
    } finally {
        foreach ($charges as $charge) {
            $backend->reset($charge->key,$charge->policy);
        }
        $realTime->reset($short,$shortPolicy);
    }
});
