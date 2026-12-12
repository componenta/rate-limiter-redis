<?php

declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';
require_once __DIR__ . '/../tests/Support/ScriptFixture.php';

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, SlidingWindowLogPolicy};
use Componenta\RateLimiter\Redis\{RedisBackend, RedisBackendOptions};
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\RedisSocketExecutor;

$endpoint = getenv('REDIS_ENDPOINT');
if ($endpoint === false || $endpoint === '' || !function_exists('pcntl_fork')) {
    throw new RuntimeException('Use disposable Redis 7+ with REDIS_ENDPOINT and pcntl.');
}
$configured = getenv('INTERFERENCE_SAMPLES');
$samples = $configured === false ? 2000 : filter_var($configured, FILTER_VALIDATE_INT, [
    'options' => ['min_range' => 1000, 'max_range' => 5000],
]);
if ($samples === false) {
    throw new InvalidArgumentException('INTERFERENCE_SAMPLES must be in 1000..5000.');
}

$configuredEntries = getenv('INTERFERENCE_LOG_ENTRIES');
$entries = $configuredEntries === false ? 8192 : filter_var($configuredEntries, FILTER_VALIDATE_INT, [
    'options' => ['min_range' => 1, 'max_range' => 8192],
]);
if ($entries === false) {
    throw new InvalidArgumentException('INTERFERENCE_LOG_ENTRIES must be in 1..8192.');
}

$space = new RedisKeyspace('bench-interference:' . bin2hex(random_bytes(12)));
$options = new RedisBackendOptions(maxLogEntries: $entries, maxRecordBytes: 262144, maxBatchLogEntries: $entries);
$log = new SlidingWindowLogPolicy($entries, 600000);
$fixed = new FixedWindowPolicy(1000, 600000);
$heavyKey = BucketKey::from('interference', 'heavy');
$probeKey = BucketKey::from('interference', 'probe');
$keys = [$space->key($heavyKey->digest), $space->key($probeKey->digest)];

$seed = <<<'LUA'
local time=redis.call("TIME")
local now=tonumber(time[1])*1000+math.floor(tonumber(time[2])/1000)
local c,w=tonumber(ARGV[2]),tonumber(ARGV[3])
local function dec(n) return string.format("%.0f",n) end
local fields={"1","log",ARGV[1],dec(c),dec(w),"0",dec(now),dec(now+w)}
for t=now-c+1,now do
    fields[#fields+1]=dec(t)
    fields[#fields+1]="1"
end
redis.call("SET",KEYS[1],table.concat(fields,"|"),"PXAT",dec(now+w))
return {"ok"}
LUA;

/** @return array{float, float, float, float} */
function interferenceLatency(RedisBackend $backend, BucketKey $key, FixedWindowPolicy $policy, int $samples): array
{
    $latencies = [];
    for ($i = 0; $i < $samples; ++$i) {
        $start = hrtime(true);
        $snapshot = $backend->inspect($key, $policy);
        $latencies[] = (hrtime(true) - $start) / 1000;
        if ($snapshot->remaining !== $policy->capacity - 1 || $snapshot->resetAfterMilliseconds === 0) {
            throw new RuntimeException('Probe quota changed during measurement.');
        }
    }
    sort($latencies, SORT_NUMERIC);
    $percentile = static fn (float $p): float => $latencies[(int) ceil($p * count($latencies)) - 1];
    return [$percentile(.5), $percentile(.95), $percentile(.99), $percentile(.999)];
}

/** @param resource $channel */
function interferenceSignal($channel, string $signal): void
{
    if (fwrite($channel, $signal) !== strlen($signal)) {
        throw new RuntimeException('Interference worker coordination failed.');
    }
}

/** @param resource $channel */
function interferenceAwait($channel, string $signal): void
{
    if (fread($channel, 1) !== $signal) {
        throw new RuntimeException('Unexpected interference worker status.');
    }
}

$parent = $child = null;
$pid = -1;
try {
    $seeder = new RedisSocketExecutor($endpoint, commandTimeout: 10.0);
    if (executeFixtureScript($seeder, $seed, [$keys[0]], [$log->fingerprint, (string) $log->capacity, (string) $log->windowMilliseconds], true) !== ['ok']) {
        throw new RuntimeException('Cannot seed the full rolling journal.');
    }
    // Never inherit a live Redis socket across fork.
    $seeder->close();

    $pair = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, STREAM_IPPROTO_IP);
    if ($pair === false) {
        throw new RuntimeException('Cannot create worker control channel.');
    }
    [$parent, $child] = $pair;
    $pid = pcntl_fork();
    if ($pid === -1) {
        throw new RuntimeException('Cannot fork interference worker.');
    }
    if ($pid === 0) {
        fclose($parent);
        try {
            stream_set_timeout($child, 120);
            $backend = new RedisBackend(new RedisSocketExecutor($endpoint, commandTimeout: 10.0), $space, $options);
            if ($backend->inspect($heavyKey, $log)->remaining !== 0) {
                throw new RuntimeException('Heavy fixture must have exhausted quota.');
            }
            interferenceSignal($child, 'R');
            interferenceAwait($child, 'G');
            if (!stream_set_blocking($child, false)) {
                throw new RuntimeException('Cannot configure worker control channel.');
            }
            $count = 0;
            $deadline = hrtime(true) + 120_000_000_000;
            do {
                $result = $backend->consume($heavyKey, $log, 1);
                if ($result->accepted || $result->snapshot->remaining !== 0) {
                    throw new RuntimeException('Heavy workload changed exhausted quota.');
                }
                if (++$count === 1) {
                    interferenceSignal($child, 'A');
                }
                $command = fread($child, 1);
                if ($command === false || feof($child) || hrtime(true) >= $deadline) {
                    throw new RuntimeException('Interference worker lost its controller or exceeded its safety deadline.');
                }
            } while ($command === '');
            if ($command !== 'S' || !stream_set_blocking($child, true)) {
                throw new RuntimeException('Invalid worker shutdown.');
            }
            interferenceSignal($child, $count . "\n");
            fclose($child);
            exit(0);
        } catch (Throwable $e) {
            fwrite(STDERR, $e::class . ': ' . $e->getMessage() . PHP_EOL);
            fclose($child);
            exit(1);
        }
    }

    fclose($child);
    $child = null;
    stream_set_timeout($parent, 120);
    interferenceAwait($parent, 'R');

    $backend = new RedisBackend(new RedisSocketExecutor($endpoint, commandTimeout: 10.0), $space, $options);
    if (!$backend->consume($probeKey, $fixed, 1)->accepted) {
        throw new RuntimeException('Cannot seed the probe bucket.');
    }
    // Warm both clients, then sample the same probe with and without a
    // concurrently running full exact-log denial workload.
    $baseline = interferenceLatency($backend, $probeKey, $fixed, $samples);
    interferenceSignal($parent, 'G');
    interferenceAwait($parent, 'A');
    $loaded = interferenceLatency($backend, $probeKey, $fixed, $samples);
    interferenceSignal($parent, 'S');
    $report = fgets($parent, 64);
    if ($report === false || !preg_match('/\A[1-9][0-9]*\n\z/', $report)) {
        throw new RuntimeException('Missing completed heavy-operation count.');
    }
    fclose($parent);
    $parent = null;
    $waited = pcntl_waitpid($pid, $status);
    if ($waited !== $pid || !pcntl_wifexited($status) || pcntl_wexitstatus($status) !== 0) {
        throw new RuntimeException('Heavy workload failed.');
    }
    $pid = -1;
    if ((int) $report < 2 || $backend->inspect($heavyKey, $log)->remaining !== 0) {
        throw new RuntimeException('Insufficient overlapping heavy work or unexpected quota.');
    }

    printf("Interference: %d probe samples per phase, %d heavy denials, %d-entry journal\n", $samples, (int) $report, $entries);
    foreach (['baseline' => $baseline, 'loaded' => $loaded] as $name => $values) {
        printf("%-8s p50=%.1f us p95=%.1f us p99=%.1f us p999=%.1f us\n", $name, ...$values);
    }
    printf("Observed p99 increase %.2fx; p999 increase %.2fx (not a production latency guarantee)\n",
        $loaded[2] / $baseline[2], $loaded[3] / $baseline[3]);
} finally {
    if (is_resource($parent)) {
        fclose($parent);
    }
    if (is_resource($child)) {
        fclose($child);
    }
    if ($pid > 0) {
        pcntl_waitpid($pid, $status);
    }
    executeFixtureScript(new RedisSocketExecutor($endpoint, commandTimeout: 10.0), 
        'return {tostring(redis.call("DEL",unpack(KEYS)))}', $keys, [], true,
    );
}
