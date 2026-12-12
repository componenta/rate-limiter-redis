<?php

declare(strict_types=1);

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\RateLimitBatch;
use Componenta\RateLimiter\RateLimitCharge;
use Componenta\RateLimiter\Redis\RedisAtomicBackend;
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\RedisSocketExecutor;

$root = dirname(__DIR__);
$loader = require $root . '/vendor/autoload.php';
if (count($argv) !== 5) {
    throw new InvalidArgumentException('Expected variant, source directory, batch size and sample count.');
}
[, $variant, $source, $size, $samples] = $argv;
$endpoint = getenv('REDIS_ENDPOINT');
if (!in_array($variant, ['baseline', 'shared'], true)
    || !is_string($endpoint) || preg_match('/\A127\.0\.0\.1:([1-9][0-9]{0,4})\z/', $endpoint, $match) !== 1
    || (int) $match[1] > 65535
    || !in_array($size, ['1', '16'], true)
    || !ctype_digit($samples) || (int) $samples < 1 || (int) $samples > 2000) {
    throw new InvalidArgumentException('Use an explicit disposable loopback benchmark fixture.');
}

$source = realpath($source);
if ($source === false || !is_file($source . '/RedisAtomicBackend.php')) {
    throw new RuntimeException('Rate Limiter adapter source tree is missing.');
}
$loader->setPsr4('Componenta\\RateLimiter\\Redis\\', [$source]);
if ((new ReflectionClass(RedisAtomicBackend::class))->getFileName() !== $source . '/RedisAtomicBackend.php') {
    throw new RuntimeException('Unexpected Rate Limiter adapter source revision loaded.');
}

$prefix = 'migration-bench:' . bin2hex(random_bytes(12));
if ($variant === 'baseline') {
    $executor = new \Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor($endpoint);
    $space = new \Componenta\RateLimiter\Redis\RedisKeyspace($prefix, 'bench');
} else {
    $executor = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace($prefix, 'bench');
}

$backend = new RedisAtomicBackend($executor, $space);
$capacity = 100_000;
// Fixed long window: validate exact debits and reject a rollover rather than
// silently timing a different quota workload.
$policy = new FixedWindowPolicy($capacity, 86_400_000);
$charges = [];
for ($i = 0; $i < (int) $size; ++$i) {
    $charges[] = new RateLimitCharge(BucketKey::from('bench', 'bucket-' . $i), $policy, $i + 1);
}
$batch = new RateLimitBatch(...$charges);
$times = ['latencies_ns' => []];

try {
    for ($i = 0; $i < 50 + (int) $samples; ++$i) {
        $start = hrtime(true);
        if ($size === '1') {
            $result = $backend->consume($charges[0]->key, $policy, 1);
            $snapshots = [$result->snapshot];
        } else {
            $result = $backend->consumeMany($batch);
            $snapshots = $result->snapshots;
        }
        $finished = hrtime(true);

        if (!$result->accepted || $result->retryAfterMilliseconds !== 0 || count($snapshots) !== count($charges)) {
            throw new RuntimeException('Measured debit was not accepted.');
        }
        foreach ($charges as $index => $charge) {
            if ($snapshots[$index]->limit !== $capacity
                || $snapshots[$index]->remaining !== $capacity - ($i + 1) * $charge->cost) {
                throw new RuntimeException('Measured quota does not match the independent debit count.');
            }
        }
        if ($i >= 50) {
            $times['latencies_ns'][] = $finished - $start;
        }
    }

    foreach ($charges as $charge) {
        if ($backend->inspect($charge->key, $policy)->remaining !== $capacity - (50 + (int) $samples) * $charge->cost) {
            throw new RuntimeException('Final persisted quota diverges from measured debits.');
        }
    }

    echo json_encode(['variant' => $variant, 'profile' => (int) $size, ...$times], JSON_THROW_ON_ERROR) . PHP_EOL;
} finally {
    try {
        foreach ($charges as $charge) {
            $backend->reset($charge->key, $policy);
            if ($backend->inspect($charge->key, $policy)->remaining !== $capacity) {
                throw new RuntimeException('Benchmark left an active quota debit.');
            }
        }
    } finally {
        $executor->close();
    }
}
