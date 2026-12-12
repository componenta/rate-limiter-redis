<?php

declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';
require_once __DIR__ . '/../tests/Support/ScriptFixture.php';
require_once __DIR__ . '/../tests/Support/ControlledRedisClock.php';

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Policy\SlidingWindowLogPolicy;
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\RedisSocketExecutor;
use Componenta\RateLimiter\Tests\TestClock;

// Compare two production scripts on the same Redis node with identical
// seeded records, frozen logical time and alternating invocation order.
// Timing covers executor/Redis round-trip, not fixture setup or assertions.
$endpoint = getenv('REDIS_ENDPOINT');
$baselinePath = getenv('BASELINE_LUA');
if ($endpoint === false || $endpoint === '' || $baselinePath === false || !is_readable($baselinePath)) {
    throw new RuntimeException('Use disposable Redis 7+ with REDIS_ENDPOINT and BASELINE_LUA pointing to a compatible earlier script.');
}
$baseline = file_get_contents($baselinePath);
$current = file_get_contents(__DIR__ . '/../resources/lua/transition.lua');
if ($baseline === false || $current === false || $baseline === '' || $current === '' || $baseline === $current) {
    throw new RuntimeException('Expected two distinct nonempty Lua scripts.');
}
$scripts = ['baseline' => $baseline, 'current' => $current];
$configured = getenv('COMPARE_LOG_SAMPLES');
$samples = $configured === false ? 200 : filter_var($configured, FILTER_VALIDATE_INT, [
    'options' => ['min_range' => 50, 'max_range' => 1000],
]);
if ($samples === false) {
    throw new InvalidArgumentException('COMPARE_LOG_SAMPLES must be in 50..1000.');
}

$clock = new TestClock();
$start = (int) (microtime(true) * 1000) + 600000;
$transport = new RedisSocketExecutor($endpoint, commandTimeout: 10.0);
$executor = new ControlledRedisClock($transport, $clock);
$space = new RedisKeyspace('bench-compare:' . bin2hex(random_bytes(12)), 'log');
$keys = [];
foreach (array_keys($scripts) as $name) {
    $keys[$name] = $space->key(BucketKey::from('comparison', $name)->digest);
}
$allKeys = array_values($keys);
$seed = static function (string $record, int $ttl) use ($transport, $allKeys): void {
    if (executeFixtureScript($transport, 
        'for _,key in ipairs(KEYS) do redis.call("SET",key,ARGV[1],"PXAT",ARGV[2]) end return {"ok"}',
        $allKeys, [$record, (string) $ttl], true,
    ) !== ['ok']) {
        throw new RuntimeException('Cannot seed the paired comparison.');
    }
};
$capture = static fn (): array => executeFixtureScript($transport, 
    'local r={} for _,key in ipairs(KEYS) do local raw=redis.call("GET",key); r[#r+1]=raw and redis.sha1hex(raw) or "absent"; r[#r+1]=string.format("%.0f",redis.call("PEXPIRETIME",key)); end return r',
    $allKeys, [], false,
);

$record = static function (SlidingWindowLogPolicy $policy, array $journal, int $last): string {
    $fields = ['1', 'log', $policy->fingerprint, (string) $policy->capacity, (string) $policy->windowMilliseconds,
        '0', (string) $last, (string) ($last + $policy->windowMilliseconds)];
    foreach ($journal as $at => $weight) {
        $fields[] = (string) $at;
        $fields[] = (string) $weight;
    }
    return implode('|', $fields);
};

/** @param non-empty-list<float> $values
 * @return array{float,float,float}
 */
function comparisonPercentiles(array $values): array
{
    sort($values, SORT_NUMERIC);
    $p = static fn (float $q): float => $values[(int) ceil($q * count($values)) - 1];
    return [$p(0.5), $p(0.95), $p(0.99)];
}

printf("Paired exact-log comparison: %d samples per script and case; baseline %s; current %s\n",
    $samples, sha1($baseline), sha1($current));

$modes = match (true) {
    getenv('COMPARE_LOG_SUFFIX') === '1' => ['deny-eight', 'deny-half', 'deny-full-minus-33', 'deny-full-minus-32', 'deny-full-minus-8', 'deny-near-full', 'deny-full'],
    getenv('COMPARE_LOG_WEIGHTED') === '1' => ['deny-one', 'deny-two', 'deny-eight', 'deny-half', 'deny-near-full', 'deny-full', 'append-eight', 'merge-eight', 'partial-expiry-eight'],
    default => ['inspect', 'deny-one', 'deny-half', 'deny-full', 'append', 'merge', 'partial-expiry'],
};

try {
    foreach ([1024, 8192] as $limit) {
        $policy = new SlidingWindowLogPolicy($limit, 600000);
        $window = $policy->windowMilliseconds;
        foreach ($modes as $mode) {
            $count = match ($mode) {
                'append', 'merge' => $limit - 1,
                'append-eight', 'merge-eight' => $limit - 8,
                default => $limit,
            };
            $journal = [];
            for ($i = $count - 1; $i >= 0; --$i) {
                $journal[$start - $i] = 1;
            }
            $raw = $record($policy, $journal, $start);
            $ttl = $start + $window;
            $clock->ms = match ($mode) {
                'merge', 'merge-eight' => $start,
                'partial-expiry', 'partial-expiry-eight' => $start + $window - intdiv($count, 2),
                default => $start + 1,
            };
            $cost = match ($mode) {
                'deny-two' => 2,
                'deny-eight', 'append-eight', 'merge-eight', 'partial-expiry-eight' => 8,
                'deny-half' => intdiv($limit, 2),
                'deny-near-full' => $limit - 1,
                'deny-full-minus-33' => $limit - 33,
                'deny-full-minus-32' => $limit - 32,
                'deny-full-minus-8' => $limit - 8,
                'deny-full' => $limit,
                default => 1,
            };
            $inspect = $mode === 'inspect';
            $args = [$inspect ? 'inspect' : 'consume', '8192', '262144', '1048576', '86400000', '8192',
                'log', $policy->fingerprint, (string) $policy->capacity, (string) $window, '0', (string) $cost];

            // Independent, straightforward reference calculation for every
            // result and persisted byte sequence, not merely script equality.
            $live = array_filter($journal, static fn (int $at): bool => $clock->ms - $at < $window, ARRAY_FILTER_USE_KEY);
            $remaining = $limit - array_sum($live);
            $reset = $live === [] ? 0 : array_key_last($live) + $window - $clock->ms;
            $accepted = !$inspect && $cost <= $remaining;
            $expectedRecord = $raw;
            $expectedTtl = $ttl;
            if ($inspect) {
                $expected = ['ok', (string) $remaining, (string) $reset];
            } elseif ($accepted) {
                $live[$clock->ms] = ($live[$clock->ms] ?? 0) + $cost;
                $expected = ['ok', '1', '0', (string) ($remaining - $cost), (string) $window];
                $expectedRecord = $record($policy, $live, $clock->ms);
                $expectedTtl = $clock->ms + $window;
            } else {
                $needed = $cost - $remaining;
                $retry = 0;
                foreach ($live as $at => $weight) {
                    $needed -= $weight;
                    if ($needed <= 0) {
                        $retry = $at + $window - $clock->ms;
                        break;
                    }
                }
                $expected = ['ok', '0', (string) $retry, (string) $remaining, (string) $reset];
            }
            $expectedHash = sha1($expectedRecord);
            $expectedState = [$expectedHash, (string) $expectedTtl, $expectedHash, (string) $expectedTtl];

            $latencies = ['baseline' => [], 'current' => []];
            $seed($raw, $ttl);
            // Warm both caches; discard the first five samples and switch
            // order every pair to distribute systematic ordering effects.
            for ($i = -5; $i < $samples; ++$i) {
                if ($accepted) {
                    $seed($raw, $ttl);
                }
                $order = $i % 2 === 0 ? ['baseline', 'current'] : ['current', 'baseline'];
                foreach ($order as $name) {
                    $begin = hrtime(true);
                    $result = executeFixtureScript($executor, $scripts[$name], [$keys[$name]], $args, !$inspect);
                    $elapsed = (hrtime(true) - $begin) / 1000;
                    if ($result !== $expected) {
                        throw new RuntimeException("$name $limit $mode returned an incorrect result.");
                    }
                    if ($i >= 0) {
                        $latencies[$name][] = $elapsed;
                    }
                }
                if ($capture() !== $expectedState) {
                    throw new RuntimeException("$limit $mode changed persisted bytes or TTL unexpectedly.");
                }
            }

            $a = comparisonPercentiles($latencies['baseline']);
            $b = comparisonPercentiles($latencies['current']);
            printf(
                "%4d %-14s baseline p50/p95/p99 %9.1f/%9.1f/%9.1f us; current %9.1f/%9.1f/%9.1f us; p50 speedup %.3fx; p99 speedup %.3fx\n",
                $limit, $mode, ...[...$a, ...$b, $a[0] / $b[0], $a[2] / $b[2]],
            );
        }
    }
    printf("Verified %d paired responses and persisted states (including warmup); timing is not a production latency guarantee.\n",
        2 * count($modes) * ($samples + 5));
} finally {
    executeFixtureScript($transport, 'return {tostring(redis.call("DEL",unpack(KEYS)))}', $allKeys, [], true);
    $transport->close();
}
