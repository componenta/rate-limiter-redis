<?php

declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';
require_once __DIR__ . '/../tests/Support/ScriptFixture.php';
require_once __DIR__ . '/../tests/Support/ControlledRedisClock.php';

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, GcraPolicy, SlidingWindowCounterPolicy, TokenBucketPolicy};
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\RedisSocketExecutor;
use Componenta\RateLimiter\Tests\TestClock;

// Compare the scalar transition implementations on one disposable Redis
// server. Use independent, explicitly calculated fixtures, not the new
// script or PHP backend as the source of expected answers.
$endpoint = getenv('REDIS_ENDPOINT');
$path = getenv('BASELINE_LUA');
if ($endpoint === false || $endpoint === '' || $path === false || !is_readable($path)) {
    throw new RuntimeException('Use disposable Redis 7+ with REDIS_ENDPOINT and BASELINE_LUA.');
}
$baseline = file_get_contents($path);
$current = file_get_contents(__DIR__ . '/../resources/lua/transition.lua');
if ($baseline === false || $current === false || $baseline === '' || $current === '' || $baseline === $current) {
    throw new RuntimeException('Expected two distinct compatible scripts.');
}
$samples = filter_var(getenv('COMPARE_SCALAR_SAMPLES') ?: '100', FILTER_VALIDATE_INT, [
    'options' => ['min_range' => 20, 'max_range' => 500],
]);
if ($samples === false) {
    throw new InvalidArgumentException('COMPARE_SCALAR_SAMPLES must be in 20..500.');
}

$clock = new TestClock();
$base = (int) (microtime(true) * 1000) + 600000;
$base += (11 - $base % 11) % 11;
$transport = new RedisSocketExecutor($endpoint, commandTimeout: 10.0);
$space = new RedisKeyspace('paired-scalar:' . bin2hex(random_bytes(12)), 'comparison');
$scripts = ['baseline' => $baseline, 'current' => $current];
$connections = $executors = $keys = [];
foreach ($scripts as $revision => $script) {
    // Separate warm connections avoid alternating the single-source
    // digest cache. Setup/capture commands use a third connection.
    $connections[$revision] = new RedisSocketExecutor($endpoint, commandTimeout: 10.0);
    $executors[$revision] = new ControlledRedisClock($connections[$revision], $clock);
    $keys[$revision] = $space->key(BucketKey::from('scalar', $revision)->digest);
}
$allKeys = array_values($keys);
$fixed = new FixedWindowPolicy(9, 11);
$counter = new SlidingWindowCounterPolicy(9, 11);
$token = new TokenBucketPolicy(9, 2, 7);
$gcra = new GcraPolicy(9, 2, 7);

// A case is [name, observation offset, cost, expected reply,
//             optional [saved observation offset, expiry offset, payload]].
// A missing final tuple means that the entire seeded record is unchanged.
// Fixed window: initial use=6, anchor=base.
// Counter: previous=5, current=4, last=base+3, scaled usage=84.
// Continuous: initial debt=63, refill=2 per tick, cost=7 per unit.
$continuous = [
    ['inspect-fraction', 1, 1, ['ok', 0, 31]],
    ['deny-fraction', 1, 1, ['ok', 0, 3, 0, 31]],
    ['deny-full', 1, 9, ['ok', 0, 31, 0, 31]],
    ['accept-fraction', 4, 1, ['ok', 1, 0, 0, 31], [4, 35, [62]]],
    ['inspect-before-full', 31, 1, ['ok', 8, 1]],
    ['accept-before-full', 31, 8, ['ok', 1, 0, 0, 29], [31, 60, [57]]],
    ['accept-at-expiry', 32, 2, ['ok', 1, 0, 7, 7], [32, 39, [14]]],
];
$fixtures = [
    ['fixed', $fixed->fingerprint, 11, 0, [0, 11, [$base, 6]], [
        ['inspect-active', 1, 1, ['ok', 3, 10]],
        ['deny-active', 1, 4, ['ok', 0, 10, 3, 10]],
        ['accept-active', 1, 2, ['ok', 1, 0, 1, 10], [1, 11, [$base, 8]]],
        ['accept-at-expiry', 11, 2, ['ok', 1, 0, 7, 11], [11, 22, [$base + 11, 2]]],
    ]],
    ['counter', $counter->fingerprint, 11, 0, [3, 22, [5, 4]], [
        ['inspect-current', 3, 1, ['ok', 1, 19]],
        ['deny-current', 3, 2, ['ok', 0, 2, 1, 19]],
        ['accept-current', 3, 1, ['ok', 1, 0, 0, 19], [3, 22, [5, 5]]],
        ['inspect-rollover', 11, 1, ['ok', 5, 11]],
        ['deny-rollover', 11, 6, ['ok', 0, 3, 5, 11]],
        ['accept-rollover', 11, 2, ['ok', 1, 0, 3, 22], [11, 33, [4, 2]]],
        ['accept-at-expiry', 22, 2, ['ok', 1, 0, 7, 22], [22, 44, [0, 2]]],
    ]],
    ['token', $token->fingerprint, 2, 7, [0, 32, [63]], $continuous],
    ['gcra', $gcra->fingerprint, 2, 7, [0, 32, [63]], $continuous],
];

$encode = static fn (array $identity, array $state): string => implode('|', [
    '1', ...$identity, (string) ($base + $state[0]), (string) ($base + $state[1]), ...$state[2],
]);
$seed = 'for _,key in ipairs(KEYS) do redis.call("SET",key,ARGV[1],"PXAT",ARGV[2]) end return {"ok"}';
$capture = 'local r={} for _,key in ipairs(KEYS) do local raw=redis.call("GET",key); r[#r+1]=raw and redis.sha1hex(raw) or "absent"; r[#r+1]=string.format("%.0f",redis.call("PEXPIRETIME",key)); end return r';
$cleanup = 'return {tostring(redis.call("DEL",unpack(KEYS)))}';

printf("Paired scalar comparison: %d samples per script and case; baseline %s; current %s\n",
    $samples, sha1($baseline), sha1($current));
$pairs = 0;
try {
    foreach ($fixtures as [$algorithm, $fingerprint, $p, $q, $initial, $cases]) {
        $identity = [$algorithm, $fingerprint, '9', (string) $p, (string) $q];
        $initialBytes = $encode($identity, $initial);
        $initialTtl = (string) ($base + $initial[1]);
        foreach ($cases as $case) {
            [$name, $offset, $cost, $reply] = $case;
            $inspect = str_starts_with($name, 'inspect-');
            $clock->ms = $base + $offset;
            $args = [$inspect ? 'inspect' : 'consume', '1024', '65536', '1048576', '86400000', '4096',
                ...$identity, (string) $cost];
            $expected = array_map('strval', $reply);
            $state = $case[4] ?? $initial;
            $hash = sha1($encode($identity, $state));
            $ttl = (string) ($base + $state[1]);
            $expectedState = [$hash, $ttl, $hash, $ttl];
            $latencies = ['baseline' => [], 'current' => []];
            for ($i = -5; $i < $samples; ++$i) {
                if (executeFixtureScript($transport, $seed, $allKeys, [$initialBytes, $initialTtl], true) !== ['ok']) {
                    throw new RuntimeException('Cannot seed scalar comparison.');
                }
                $order = $i % 2 === 0 ? ['baseline', 'current'] : ['current', 'baseline'];
                foreach ($order as $revision) {
                    $start = hrtime(true);
                    $result = executeFixtureScript($executors[$revision], $scripts[$revision], [$keys[$revision]], $args, !$inspect);
                    $elapsed = (hrtime(true) - $start) / 1000;
                    if ($result !== $expected) {
                        throw new RuntimeException("$algorithm/$name/$revision returned " . json_encode($result, JSON_THROW_ON_ERROR)
                            . ', expected ' . json_encode($expected, JSON_THROW_ON_ERROR));
                    }
                    if ($i >= 0) {
                        $latencies[$revision][] = $elapsed;
                    }
                }
                if (executeFixtureScript($transport, $capture, $allKeys, [], false) !== $expectedState) {
                    throw new RuntimeException("$algorithm/$name persisted unexpected bytes or deadlines.");
                }
                ++$pairs;
            }
            $stats = [];
            foreach ($latencies as $revision => $values) {
                sort($values, SORT_NUMERIC);
                $stats[$revision] = [
                    $values[(int) ceil($samples * .5) - 1],
                    $values[(int) ceil($samples * .95) - 1],
                    $values[(int) ceil($samples * .99) - 1],
                ];
            }
            printf("%-7s %-19s baseline p50/p95/p99 %7.1f/%7.1f/%7.1f us; current %7.1f/%7.1f/%7.1f us; p50 speedup %.3fx\n",
                $algorithm, $name, ...[...$stats['baseline'], ...$stats['current'], $stats['baseline'][0] / $stats['current'][0]]);
        }
    }
    printf("Verified %d paired scalar responses and persisted hashes/TTL (including warmup); timings include test-clock injection and Redis I/O.\n", $pairs);
} finally {
    try {
        executeFixtureScript($transport, $cleanup, $allKeys, [], true);
    } finally {
        $transport->close();
        foreach ($connections as $connection) {
            $connection->close();
        }
    }
}
