<?php

declare(strict_types=1);

use Componenta\RateLimiter\{RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisBackend};
use Componenta\Redis\{RedisKeyspace, RedisScriptExecutor, RedisScriptExecutorInterface};
use Componenta\Redis\Transport\{PredisExecutor, RedisSocketExecutor};

/**
 * Own both connections and clean up only registered public bucket operations.
 *
 * @param Closure(RedisScriptExecutorInterface, RedisScriptExecutorInterface, RedisKeyspace, Closure(RateLimitCharge): RateLimitCharge): void $exercise
 */
function withRateLimiterRedisTransports(Closure $exercise): void
{
    $endpoint = getenv('REDIS_ENDPOINT');
    if (!is_string($endpoint)
        || preg_match('/\A127\.0\.0\.1:([1-9][0-9]{0,4})\z/', $endpoint, $matches) !== 1
        || (int) $matches[1] > 65535) {
        throw new RuntimeException('Set REDIS_ENDPOINT to an isolated loopback Redis primary.');
    }

    $socket = new RedisSocketExecutor($endpoint);
    $keyspace = new RedisKeyspace('predis-interop:' . bin2hex(random_bytes(12)), 'quota');
    $cleanup = new RedisBackend($socket, $keyspace);
    $predis = null;
    $charges = [];
    $failure = null;

    try {
        $predis = new PredisExecutor([
            'host' => '127.0.0.1',
            'port' => (int) $matches[1],
            'timeout' => 1.0,
            'read_write_timeout' => 1.0,
        ]);
        $register = static function (RateLimitCharge $charge) use (&$charges): RateLimitCharge {
            $charges[] = $charge;

            return $charge;
        };

        $exercise(new RedisScriptExecutor($predis), $socket, $keyspace, $register);
    } catch (Throwable $error) {
        $failure = $error;
    } finally {
        foreach ($charges as $charge) {
            try {
                $cleanup->reset($charge->key, $charge->policy);
            } catch (Throwable $error) {
                $failure ??= $error;
            }
        }
        try {
            $predis?->close();
        } catch (Throwable $error) {
            $failure ??= $error;
        }
        try {
            $socket->close();
        } catch (Throwable $error) {
            $failure ??= $error;
        }
    }

    if ($failure !== null) {
        throw $failure;
    }
}

test('Predis and socket backends share weighted quota, denial and reset', function (bool $socketFirst): void {
    withRateLimiterRedisTransports(function (
        RedisScriptExecutorInterface $predis,
        RedisScriptExecutorInterface $socket,
        RedisKeyspace $keyspace,
        Closure $register,
    ) use ($socketFirst): void {
        [$first, $second] = $socketFirst ? [$socket, $predis] : [$predis, $socket];
        $one = new RedisBackend($first, $keyspace);
        $two = new RedisBackend($second, $keyspace);
        $charge = $register(RateLimitCharge::from('interop', 'single', new FixedWindowPolicy(5, 60_000), 2));

        expect($two->inspect($charge->key, $charge->policy)->remaining)->toBe(5);
        $accepted = $one->consume($charge->key, $charge->policy, $charge->cost);
        expect($accepted->accepted)->toBeTrue()
            ->and($accepted->snapshot->remaining)->toBe(3)
            ->and($two->inspect($charge->key, $charge->policy)->remaining)->toBe(3);

        $denied = $two->consume($charge->key, $charge->policy, 4);
        expect($denied->accepted)->toBeFalse()
            ->and($denied->snapshot->remaining)->toBe(3)
            ->and($one->inspect($charge->key, $charge->policy)->remaining)->toBe(3);

        $two->reset($charge->key, $charge->policy);
        $reset = $one->inspect($charge->key, $charge->policy);
        expect($reset->remaining)->toBe(5)
            ->and($reset->resetAfterMilliseconds)->toBe(0);
    });
})->with(['Predis consumes first' => [false], 'socket consumes first' => [true]]);

test('Predis and socket atomic backends share all-or-nothing weighted batches', function (bool $socketFirst): void {
    if (getenv('REDIS_ATOMIC') !== '1') {
        throw new RuntimeException('Run the atomic interoperability profile with REDIS_ATOMIC=1 on disposable Redis 8.4+.');
    }

    withRateLimiterRedisTransports(function (
        RedisScriptExecutorInterface $predis,
        RedisScriptExecutorInterface $socket,
        RedisKeyspace $keyspace,
        Closure $register,
    ) use ($socketFirst): void {
        [$first, $second] = $socketFirst ? [$socket, $predis] : [$predis, $socket];
        $one = new RedisAtomicBackend($first, $keyspace);
        $two = new RedisAtomicBackend($second, $keyspace);
        $a = $register(RateLimitCharge::from('interop', 'batch-a', new FixedWindowPolicy(5, 60_000), 2));
        $b = $register(RateLimitCharge::from('interop', 'batch-b', new FixedWindowPolicy(3, 60_000), 2));
        $batch = new RateLimitBatch($a, $b);

        $accepted = $one->consumeMany($batch);
        expect($accepted->accepted)->toBeTrue()
            ->and(array_column($accepted->snapshots, 'remaining'))->toBe([3, 1])
            ->and($two->inspect($a->key, $a->policy)->remaining)->toBe(3)
            ->and($two->inspect($b->key, $b->policy)->remaining)->toBe(1);

        $denied = $two->consumeMany($batch);
        expect($denied->accepted)->toBeFalse()
            ->and(array_column($denied->snapshots, 'remaining'))->toBe([3, 1])
            ->and($one->inspect($a->key, $a->policy)->remaining)->toBe(3)
            ->and($one->inspect($b->key, $b->policy)->remaining)->toBe(1);

        $two->reset($b->key, $b->policy);
        expect($one->inspect($b->key, $b->policy)->remaining)->toBe(3);

        $recovered = $two->consumeMany($batch);
        expect($recovered->accepted)->toBeTrue()
            ->and(array_column($recovered->snapshots, 'remaining'))->toBe([1, 1])
            ->and($one->inspect($a->key, $a->policy)->remaining)->toBe(1)
            ->and($one->inspect($b->key, $b->policy)->remaining)->toBe(1);
    });
})->with(['Predis consumes first' => [false], 'socket consumes first' => [true]])
    ->group('redis-predis-atomic');
