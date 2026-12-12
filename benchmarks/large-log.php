<?php

declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';
require_once __DIR__ . '/../tests/Support/ScriptFixture.php';

use Componenta\RateLimiter\{RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Exception\BackendCapacityException;
use Componenta\RateLimiter\Policy\SlidingWindowLogPolicy;
use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisBackendOptions};
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\RedisSocketExecutor;

$endpoint = getenv('REDIS_ENDPOINT');
if ($endpoint === false || $endpoint === '' || getenv('REDIS_ATOMIC') !== '1') {
    throw new RuntimeException('Use disposable Redis 8.4+ with REDIS_ENDPOINT and REDIS_ATOMIC=1.');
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

$executor = new RedisSocketExecutor($endpoint, commandTimeout: 10.0);
$hashes = static function (array $selected) use ($executor): array {
    return executeFixtureScript($executor, 
        'local r={} for _,key in ipairs(KEYS) do r[#r+1]=redis.sha1hex(redis.call("GET",key)); r[#r+1]=string.format("%.0f",redis.call("PEXPIRETIME",key)) end return r',
        $selected, [], false,
    );
};

// Default aggregate ceiling, explicit hard ceiling, and the maximum
// supported single journal. The extra bucket is within the byte budget
// but exceeds the independent entry budget.
foreach ([[1024, 4096, 4], [4096, 8192, 2], [8192, 8192, 1]] as [$entries, $aggregate, $count]) {
    $space = new RedisKeyspace('large-log:' . bin2hex(random_bytes(12)), 'large-log');
    $options = new RedisBackendOptions($entries, 1048576, 128, 4194304,
        maxBatchLogEntries: $aggregate);
    $backend = new RedisAtomicBackend($executor, $space, $options);
    $policy = new SlidingWindowLogPolicy($entries, 300000);
    $charges = $keys = [];
    for ($i = 0; $i <= $count; ++$i) {
        $charge = RateLimitCharge::from('large-log', (string) $i, $policy);
        $charges[] = $charge;
        $keys[] = $space->key($charge->key->digest);
    }

    try {
        $seeded = executeFixtureScript($executor, $seed, $keys, [$policy->fingerprint, (string) $entries, (string) $policy->windowMilliseconds], true);
        if (!isset($seeded[0]) || !is_string($seeded[0]) || !ctype_digit($seeded[0])) {
            throw new RuntimeException('Invalid fixture record size.');
        }
        $bytes = (int) $seeded[0];
        if (($count + 1) * $bytes >= $options->maxBatchBytes
            || ($count + 1) * ($entries - 1) <= $aggregate) {
            throw new RuntimeException('Fixture must exceed only the aggregate entry budget.');
        }
        $selected = array_slice($keys, 0, $count);
        $batch = new RateLimitBatch(...array_slice($charges, 0, $count));
        $overflow = new RateLimitBatch(...$charges);
        $before = $hashes($keys);
        $started = hrtime(true);
        try {
            $backend->consumeMany($overflow);
            throw new RuntimeException('Oversized aggregate read was accepted.');
        } catch (BackendCapacityException) {
            $overflowMs = (hrtime(true) - $started) / 1e6;
            if ($hashes($keys) !== $before) {
                throw new RuntimeException('Oversized aggregate read changed state.');
            }
        }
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
        if ($denied->accepted || $denied->retryAfterMilliseconds < 1 || $hashes($selected) !== $after) {
            throw new RuntimeException('Large batch denial changed stored state.');
        }
        foreach ($denied->snapshots as $snapshot) {
            if ($snapshot->remaining !== 0) {
                throw new RuntimeException('Large denied batch returned incorrect quota.');
            }
        }
        printf(
            "Large journal: %d buckets, %d entries each, aggregate %d, %.2f MiB input, accept %.2f ms, deny %.2f ms; %d-bucket overflow refused without debit in %.2f ms\n",
            $count, $entries, $aggregate, $count * $bytes / 1048576, $acceptMs, $denyMs, $count + 1, $overflowMs,
        );
    } finally {
        executeFixtureScript($executor, 'return {tostring(redis.call("DEL",unpack(KEYS)))}', $keys, [], true);
    }
}
