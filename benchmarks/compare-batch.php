<?php

declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';
require_once __DIR__ . '/../tests/Support/ScriptFixture.php';
require_once __DIR__ . '/../tests/Support/ControlledRedisClock.php';

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, GcraPolicy, SlidingWindowCounterPolicy, SlidingWindowLogPolicy, TokenBucketPolicy};
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\RedisSocketExecutor;
use Componenta\RateLimiter\Tests\TestClock;

$endpoint = getenv('REDIS_ENDPOINT');
$baselinePath = getenv('BASELINE_LUA');
if ($endpoint === false || $endpoint === '' || getenv('REDIS_ATOMIC') !== '1'
    || $baselinePath === false || !is_readable($baselinePath)) {
    throw new RuntimeException('Use disposable Redis 8.4+, REDIS_ATOMIC=1 and BASELINE_LUA.');
}
$baseline = file_get_contents($baselinePath);
$current = file_get_contents(__DIR__ . '/../resources/lua/transition.lua');
if ($baseline === false || $current === false || $baseline === '' || $current === '' || $baseline === $current) {
    throw new RuntimeException('Expected two distinct compatible scripts.');
}
$samples = filter_var(getenv('COMPARE_BATCH_SAMPLES') ?: '75', FILTER_VALIDATE_INT, [
    'options' => ['min_range' => 20, 'max_range' => 100],
]);
if ($samples === false) {
    throw new InvalidArgumentException('COMPARE_BATCH_SAMPLES must be in 20..100.');
}
$clock = new TestClock();
$clock->ms = (int) (microtime(true) * 1000) + 600000;
$clock->ms += (1000 - $clock->ms % 1000) % 1000;
$now = $clock->ms;
$transport = new RedisSocketExecutor($endpoint, commandTimeout: 10.0);
$executor = new ControlledRedisClock($transport, $clock);
$space = new RedisKeyspace('paired-batch:' . bin2hex(random_bytes(12)), 'comparison');
$scripts = ['baseline' => $baseline, 'current' => $current];
$policies = [
    new FixedWindowPolicy(1024, 1000),
    new SlidingWindowLogPolicy(1024, 1000),
    new SlidingWindowCounterPolicy(1024, 1000),
    new TokenBucketPolicy(1024, 1, 5),
    new GcraPolicy(1024, 1, 5),
];

/**
 * Independent wire fixture for a fixed, aligned instant. Eligible logs
 * contain 64 distinct timestamps and every debit merges into the last pair.
 * Continuous quotas cannot refill while the authoritative clock is frozen.
 *
 * @return array{list<string>, string, int}
 */
function batchFixture(FixedWindowPolicy|SlidingWindowLogPolicy|SlidingWindowCounterPolicy|TokenBucketPolicy|GcraPolicy $p, int $now, int $used): array
{
    if ($p instanceof FixedWindowPolicy) {
        [$name, $period, $rate, $reset, $payload] = ['fixed', 1000, 0, 1000, [$now, $used]];
    } elseif ($p instanceof SlidingWindowLogPolicy) {
        [$name, $period, $rate, $reset] = ['log', 1000, 0, 1000];
        $payload = [];
        for ($i = 63; $i > 0; --$i) {
            array_push($payload, $now - $i, 1);
        }
        array_push($payload, $now, $used - 63);
    } elseif ($p instanceof SlidingWindowCounterPolicy) {
        [$name, $period, $rate, $reset, $payload] = ['counter', 1000, 0, 2000, [0, $used]];
    } else {
        $name = $p instanceof GcraPolicy ? 'gcra' : 'token';
        [$period, $rate, $reset, $payload] = [1, 5, $used * 5, [$used * 5]];
    }
    $identity = [$name, $p->fingerprint, (string) $p->capacity, (string) $period, (string) $rate];
    $raw = implode('|', ['1', ...$identity, (string) $now, (string) ($now + $reset), ...$payload]);
    return [$identity, $raw, $reset];
}

$seed = 'for i,key in ipairs(KEYS) do redis.call("SET",key,ARGV[i],"PXAT",ARGV[#KEYS+1]) end return {"ok"}';
$capture = 'local r={} for _,key in ipairs(KEYS) do local raw=redis.call("GET",key); r[#r+1]=raw and redis.sha1hex(raw) or "absent"; r[#r+1]=string.format("%.0f",redis.call("PEXPIRETIME",key)); end return r';
$cleanup = 'return {tostring(redis.call("DEL",unpack(KEYS)))}';

printf("Paired mixed-batch comparison: %d samples per script, frozen logical time\n", $samples);
foreach ([8, 32, 128] as $size) {
    foreach (['accepted' => -1, 'first' => 0, 'middle' => intdiv($size, 2), 'last' => $size - 1] as $mode => $denyAt) {
        $keys = ['baseline' => [], 'current' => []];
        $members = [];
        $args = ['consume', '1024', '65536', '1048576', '86400000', '8192'];
        $seedBytes = [];
        $seedDeadline = 0;
        for ($i = 0; $i < $size; ++$i) {
            $p = $i === $denyAt ? new FixedWindowPolicy(1, 1000) : $policies[$i % 5];
            $cost = $i === $denyAt ? 1 : 8;
            $initial = $i === $denyAt ? 1 : 64;
            [$identity, $raw, $reset] = batchFixture($p, $now, $initial);
            array_push($args, ...[...$identity, (string) $cost]);
            $members[] = [$p, $cost, $initial];
            $seedBytes[] = $raw;
            $seedDeadline = max($seedDeadline, $now + $reset);
            foreach (array_keys($keys) as $revision) {
                $keys[$revision][] = $space->key(BucketKey::from('batch', "$size:$mode:$revision:$i")->digest);
            }
        }

        try {
            foreach ($keys as $group) {
                if (executeFixtureScript($transport, $seed, $group, [...$seedBytes, (string) $seedDeadline], true) !== ['ok']) {
                    throw new RuntimeException('Cannot seed batch comparison.');
                }
            }
            $latencies = ['baseline' => [], 'current' => []];
            $expectedHashes = [];
            $deadline = $seedDeadline;
            // Each pair starts in equivalent states; successful calls debit
            // both groups exactly once. Discard five warmup pairs.
            for ($i = -5; $i < $samples; ++$i) {
                $accepted = $denyAt < 0;
                $expected = ['ok', $accepted ? '1' : '0', $accepted ? '0' : '1000'];
                $expectedHashes = [];
                $deadline = 0;
                foreach ($members as [$p, $cost, $initial]) {
                    $used = $initial + ($accepted ? ($i + 6) * $cost : 0);
                    [, $raw, $reset] = batchFixture($p, $now, $used);
                    $expected[] = (string) ($p->capacity - $used);
                    $expected[] = (string) $reset;
                    $expectedHashes[] = sha1($raw);
                    $deadline = max($deadline, $now + $reset);
                }
                $order = $i % 2 === 0 ? ['baseline', 'current'] : ['current', 'baseline'];
                foreach ($order as $revision) {
                    $start = hrtime(true);
                    $reply = executeFixtureScript($executor, $scripts[$revision], $keys[$revision], $args, true);
                    $elapsed = (hrtime(true) - $start) / 1000;
                    if ($reply !== $expected) {
                        throw new RuntimeException("$size/$mode/$revision produced an incorrect response.");
                    }
                    if ($i >= 0) {
                        $latencies[$revision][] = $elapsed;
                    }
                }
            }
            $expectedState = [];
            foreach ($expectedHashes as $hash) {
                array_push($expectedState, $hash, (string) $deadline);
            }
            foreach ($keys as $group) {
                if (executeFixtureScript($transport, $capture, $group, [], false) !== $expectedState) {
                    throw new RuntimeException("$size/$mode persisted unexpected bytes or deadlines.");
                }
            }
            $stats = [];
            foreach ($latencies as $revision => $values) {
                sort($values, SORT_NUMERIC);
                $stats[$revision] = [
                    $values[(int) ceil($samples * .5) - 1],
                    $values[(int) ceil($samples * .99) - 1],
                ];
            }
            printf(
                "%3d %-8s baseline p50/p99 %9.1f/%9.1f us; current %9.1f/%9.1f us; p50 speedup %.3fx\n",
                $size, $mode, ...[...$stats['baseline'], ...$stats['current'], $stats['baseline'][0] / $stats['current'][0]],
            );
        } finally {
            foreach ($keys as $group) {
                executeFixtureScript($transport, $cleanup, $group, [], true);
            }
        }
    }
}
printf("Verified %d paired responses and the final bytes/TTL of every bucket; timings are informational.\n", 12 * ($samples + 5));
