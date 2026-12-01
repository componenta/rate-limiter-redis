<?php

declare(strict_types=1);

use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisKeyspace, RedisScriptExecutorInterface};
use Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor;
use Componenta\RateLimiter\Tests\TestClock;

require_once __DIR__ . '/../../vendor/componenta/rate-limiter/tests/TestClock.php';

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
            'local time = redis.pcall("TIME")',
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
