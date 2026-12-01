<?php

declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';

use Componenta\RateLimiter\{RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Exception\BackendCapacityException;
use Componenta\RateLimiter\Policy\SlidingWindowLogPolicy;
use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisBackendOptions, RedisKeyspace};
use Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor;

$endpoint = getenv('REDIS_ENDPOINT');
if ($endpoint === false || $endpoint === '' || getenv('REDIS_ATOMIC') !== '1') {
    throw new RuntimeException('Use disposable Redis 8.4+ with REDIS_ENDPOINT and REDIS_ATOMIC=1.');
}

// Exercise the documented hard limits, not the normal recommended defaults.
// Seeding is test-only and creates a valid, almost full historical journal.
$space = new RedisKeyspace('large-log:' . bin2hex(random_bytes(12)), 'large-log');
$options = new RedisBackendOptions(8192, 1048576, 128, 4194304);
$executor = new RedisSocketExecutor($endpoint, commandTimeout: 10.0);
$backend = new RedisAtomicBackend($executor, $space, $options);
$policy = new SlidingWindowLogPolicy(8192, 300000);
$charges = $keys = [];
for ($i = 0; $i < 40; ++$i) {
    $charge = RateLimitCharge::from('large-log', (string) $i, $policy);
    $charges[] = $charge;
    $keys[] = $space->key($charge->key);
}

$seed = <<<'LUA'
local time=redis.call("TIME")
local now=tonumber(time[1])*1000+math.floor(tonumber(time[2])/1000)
local c,w=tonumber(ARGV[2]),tonumber(ARGV[3])
local function dec(n) return string.format("%.0f",n) end
local fields={"1","log",ARGV[1],dec(c),dec(w),"0",dec(now),dec(now+w)}
for t=now-c+2,now do
    fields[#fields+1]=dec(t)
    fields[#fields+1]="1"
end
local raw=table.concat(fields,"|")
for _,key in ipairs(KEYS) do
    redis.call("SET",key,raw,"PXAT",dec(now+w))
end
return {dec(#raw)}
LUA;

$hashes = static function (array $selected) use ($executor): array {
    return $executor->execute(
        'local result={} for i,key in ipairs(KEYS) do result[i]=redis.sha1hex(redis.call("GET",key)) end return result',
        $selected, [], false,
    );
};

try {
    $seeded = $executor->execute($seed, $keys, [$policy->fingerprint, (string) $policy->capacity, (string) $policy->windowMilliseconds], true);
    if (!isset($seeded[0]) || !is_string($seeded[0]) || !ctype_digit($seeded[0])) {
        throw new RuntimeException('Invalid fixture record size.');
    }
    $bytes = (int) $seeded[0];
    $count = intdiv($options->maxBatchBytes, $bytes + 64);
    $tooMany = intdiv($options->maxBatchBytes, $bytes) + 1;
    if ($count < 2 || $tooMany > count($keys)) {
        throw new RuntimeException('Fixture must straddle the aggregate byte limit.');
    }
    $selected = array_slice($keys, 0, $count);
    $batch = new RateLimitBatch(...array_slice($charges, 0, $count));
    $overflow = new RateLimitBatch(...array_slice($charges, 0, $tooMany));
    $overflowKeys = array_slice($keys, 0, $tooMany);

    $before = $hashes($overflowKeys);
    try {
        $backend->consumeMany($overflow);
        throw new RuntimeException('Oversized aggregate read was accepted.');
    } catch (BackendCapacityException) {
        if ($hashes($overflowKeys) !== $before) {
            throw new RuntimeException('Oversized aggregate read changed state.');
        }
    }

    // Ensure the next acceptance uses a new millisecond, not tail coalescing.
    usleep(2000);
    $started = hrtime(true);
    $accepted = $backend->consumeMany($batch);
    $acceptMs = (hrtime(true) - $started) / 1e6;
    if (!$accepted->accepted || count($accepted->snapshots) !== $count) {
        throw new RuntimeException('Large batch acceptance failed.');
    }
    foreach ($accepted->snapshots as $snapshot) {
        if ($snapshot->remaining !== 0 || $snapshot->resetAfterMilliseconds !== $policy->windowMilliseconds) {
            throw new RuntimeException('Incorrect large journal snapshot.');
        }
    }
    $after = $hashes($selected);
    $started = hrtime(true);
    $denied = $backend->consumeMany($batch);
    $denyMs = (hrtime(true) - $started) / 1e6;
    if ($denied->accepted || $denied->retryAfterMilliseconds < 1
        || $hashes($selected) !== $after) {
        throw new RuntimeException('Large batch denial changed stored state.');
    }
    foreach ($denied->snapshots as $snapshot) {
        if ($snapshot->remaining !== 0) {
            throw new RuntimeException('Large denied batch returned incorrect quota.');
        }
    }
    printf(
        "Large journal: %d buckets, %d entries each, %.2f MiB input, accept %.2f ms, deny %.2f ms; %d-bucket overflow refused without debit\n",
        $count, $policy->capacity, $count * $bytes / 1048576, $acceptMs, $denyMs, $tooMany,
    );
} finally {
    $executor->execute('return {tostring(redis.call("DEL",unpack(KEYS)))}', $keys, [], true);
}
