<?php

declare(strict_types=1);

require_once __DIR__ . '/Support/ScriptFixture.php';

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Exception\{BackendCapacityException, InvalidStoredStateException};
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\RedisBackend;
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\RedisSocketExecutor;

test('inspection and denial never create state or prolong a physical deadline', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $executor = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('expiry:' . bin2hex(random_bytes(8)));
    $backend = new RedisBackend($executor,$space);
    $key=BucketKey::from('api','ttl');
    $redisKey=$space->key($key->digest);
    $policy=new FixedWindowPolicy(1,500);
    $exists=fn () => executeFixtureScript($executor, 'return {tostring(redis.call("EXISTS",KEYS[1]))}',[$redisKey],[],false)[0];
    $expiry=fn () => executeFixtureScript($executor, 'return {string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}',[$redisKey],[],false)[0];
    try {
        expect($backend->inspect($key,$policy)->remaining)->toBe(1);
        expect($exists())->toBe('0');
        expect($backend->consume($key,$policy,1)->accepted)->toBeTrue();
        $deadline=$expiry();
        expect($backend->consume($key,$policy,1)->accepted)->toBeFalse();
        expect($backend->inspect($key,$policy)->remaining)->toBe(0);
        expect($expiry())->toBe($deadline);
        $until=hrtime(true)+2_000_000_000;
        while ($exists()==='1' && hrtime(true)<$until) {
            usleep(10000);
        }
        expect($exists())->toBe('0');
        expect($backend->inspect($key,new FixedWindowPolicy(2,500))->remaining)->toBe(2);
        expect($exists())->toBe('0');
    } finally {
        executeFixtureScript($executor, 'redis.call("DEL",KEYS[1]); return {"ok"}',[$redisKey],[],true);
    }
});

test('wrong type malformed state and missing expiry are rejected without resetting quota', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $executor=new RedisSocketExecutor($endpoint);
    $space=new RedisKeyspace('corrupt:' . bin2hex(random_bytes(8)));
    $backend=new RedisBackend($executor,$space);
    $key=BucketKey::from('api','state');
    $redisKey=$space->key($key->digest);
    $policy=new FixedWindowPolicy(3,60000);
    $cleanup=fn () => executeFixtureScript($executor, 'redis.call("DEL",KEYS[1]); return {"ok"}',[$redisKey],[],true);
    try {
        executeFixtureScript($executor, 'redis.call("LPUSH",KEYS[1],"bad"); return {"ok"}',[$redisKey],[],true);
        expect(fn () => $backend->consume($key,$policy,1))->toThrow(InvalidStoredStateException::class);
        expect(fn () => $backend->reset($key,$policy))->toThrow(InvalidStoredStateException::class);
        $cleanup();
        executeFixtureScript($executor, 'redis.call("SET",KEYS[1],"broken","PX","60000"); return {"ok"}',[$redisKey],[],true);
        expect(fn () => $backend->inspect($key,$policy))->toThrow(InvalidStoredStateException::class);
        expect(fn () => $backend->consume($key,$policy,1))->toThrow(InvalidStoredStateException::class);
        $cleanup();
        expect($backend->consume($key,$policy,1)->accepted)->toBeTrue();
        executeFixtureScript($executor, 'redis.call("PERSIST",KEYS[1]); return {"ok"}',[$redisKey],[],true);
        expect(fn () => $backend->inspect($key,$policy))->toThrow(InvalidStoredStateException::class);
        expect(fn () => $backend->reset($key,$policy))->toThrow(InvalidStoredStateException::class);
    } finally {
        $cleanup();
    }
});


test('decoder rejects malformed headers and policy payloads without changing stored bytes or TTL', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $executor = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('codec:' . bin2hex(random_bytes(12)));
    $backend = new RedisBackend($executor, $space);
    $policies = [
        new FixedWindowPolicy(4, 60000),
        new \Componenta\RateLimiter\Policy\SlidingWindowLogPolicy(4, 60000),
        new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(4, 60000),
        new \Componenta\RateLimiter\Policy\TokenBucketPolicy(4, 1, 60000),
        new \Componenta\RateLimiter\Policy\GcraPolicy(4, 1, 60000),
    ];
    $set = static function (string $key, string $raw, string $ttl) use ($executor): void {
        $result = executeFixtureScript($executor, 'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}', [$key], [$raw, $ttl], true);
        expect($result)->toBe(['ok']);
    };
    $state = static fn (string $key): array => executeFixtureScript($executor, 
        'return {redis.sha1hex(redis.call("GET",KEYS[1])),string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}', [$key], [], false,
    );
    foreach ($policies as $index => $policy) {
        $bucket = BucketKey::from('codec', (string) $index);
        $redisKey = $space->key($bucket->digest);
        try {
            expect($backend->consume($bucket, $policy, 2)->accepted)->toBeTrue();
            [$raw, $ttl] = executeFixtureScript($executor, 
                'return {redis.call("GET",KEYS[1]),string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}',
                [$redisKey], [], false,
            );
            $fields = explode('|', $raw);
            $field = static fn (int $at, string $value): string => implode('|', array_replace($fields, [$at => $value]));
            $corruptions = [
                'empty' => '',
                'truncated-header' => implode('|', array_slice($fields, 0, 7)),
                'wrong-version' => $field(0, '2'),
                'unknown-algorithm' => $field(1, 'unknown'),
                'invalid-fingerprint' => $field(2, str_repeat('g', 64)),
                'zero-capacity' => $field(3, '0'),
                'noncanonical-capacity' => $field(3, '04'),
                'zero-period' => $field(4, '0'),
                'negative-observation' => $field(6, '-1'),
                'observation-leading-zero' => $field(6, '0' . $fields[6]),
                'observation-empty' => $field(6, ''),
                'observation-binary' => $field(6, $fields[6] . "\0"),
                'observation-too-large' => $field(6, '4503599627370496'),
                'observation-too-long' => $field(6, str_repeat('9', 65)),
                'nonpositive-deadline' => $field(7, '0'),
                'deadline-leading-zero' => $field(7, '0' . $fields[7]),
                'deadline-empty' => $field(7, ''),
                'deadline-signed' => $field(7, '+' . $fields[7]),
                'deadline-too-large' => $field(7, '4503599627370496'),
                'deadline-too-long' => $field(7, str_repeat('9', 65)),
                'truncated-after-identity' => implode('|', array_slice($fields, 0, 6)) . '|',
                'parameter-with-extra-digit' => $field(5, $fields[5] . '0'),
                'empty-payload' => implode('|', array_slice($fields, 0, 8)),
                'extra-empty-field' => $raw . '|',
                'extra-field' => $raw . '|1',
            ];
            $last = (int) $fields[6];
            if ($policy instanceof \Componenta\RateLimiter\Policy\SlidingWindowLogPolicy) {
                $corruptions += [
                    'zero-entry-cost' => $field(9, '0'),
                    'excess-entry-cost' => $field(9, '5'),
                    'oldest-outside-window' => $field(8, (string) ($last - $policy->windowMilliseconds)),
                    'tail-not-observed' => $field(8, (string) ($last - 1)),
                    'duplicate-timestamp' => $raw . '|' . $last . '|1',
                    'odd-pair' => implode('|', array_slice($fields, 0, -1)),
                    'timestamp-leading-zero' => $field(8, '0' . $fields[8]),
                    'timestamp-sign' => $field(8, '+' . $fields[8]),
                    'timestamp-space' => $field(8, ' ' . $fields[8]),
                    'timestamp-decimal' => $field(8, $fields[8] . '.0'),
                    'timestamp-nondigit-prefix' => $field(8, 'junk' . $fields[8]),
                    'timestamp-nondigit-suffix' => $field(8, $fields[8] . 'junk'),
                    'timestamp-too-large' => $field(8, '4503599627370496'),
                    'timestamp-too-long' => $field(8, '10000000000000000'),
                    'weight-leading-zero' => $field(9, '02'),
                    'weight-sign' => $field(9, '+2'),
                    'weight-space' => $field(9, '2 '),
                    'weight-decimal' => $field(9, '2.0'),
                    'weight-exponent' => $field(9, '2e0'),
                    'weight-too-large' => $field(9, '4503599627370496'),
                    'weight-too-long' => $field(9, '10000000000000000'),
                    'weight-binary' => $field(9, "2\0"),
                    'empty-timestamp-before-valid-pair' => $field(8, '|' . $fields[8]),
                    'empty-weight-before-valid-pair' => $field(9, '|2'),
                ];
            } elseif ($policy instanceof FixedWindowPolicy) {
                $corruptions += [
                    'start-after-observation' => $field(8, (string) ($last + 1)),
                    'zero-used' => $field(9, '0'),
                    'excess-used' => $field(9, '5'),
                ];
            } elseif ($policy instanceof \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy) {
                $corruptions += [
                    'previous-over-capacity' => $field(8, '5'),
                    'zero-current' => $field(9, '0'),
                    'scaled-usage-over-capacity' => implode('|', array_replace($fields, [8 => '1', 9 => '4'])),
                ];
            } else {
                $corruptions += [
                    'zero-debt' => $field(8, '0'),
                    'debt-over-capacity' => $field(8, (string) ($policy->capacity * $policy->refillPeriodMilliseconds + 1)),
                    'debt-deadline-mismatch' => $field(8, '1'),
                ];
            }
            foreach ($corruptions as $name => $corrupt) {
                $set($redisKey, $corrupt, $ttl);
                $before = $state($redisKey);
                expect(fn () => $backend->inspect($bucket, $policy))->toThrow(InvalidStoredStateException::class);
                expect(fn () => $backend->consume($bucket, $policy, 1))->toThrow(InvalidStoredStateException::class);
                expect(fn () => $backend->reset($bucket, $policy))->toThrow(InvalidStoredStateException::class);
                expect($state($redisKey))->toBe($before);
            }
            // A well-formed record with an earlier physical deadline cannot
            // safely be accepted as intact state.
            $set($redisKey, $raw, (string) ((int) $ttl - 1));
            expect(fn () => $backend->consume($bucket, $policy, 1))->toThrow(InvalidStoredStateException::class);
            $set($redisKey, $raw, $ttl);
            expect($backend->inspect($bucket, $policy)->remaining)->toBe(2);
        } finally {
            executeFixtureScript($executor, 'return {tostring(redis.call("DEL",KEYS[1]))}', [$redisKey], [], true);
        }
    }
});


test('oversized and binary-corrupt Redis records cannot be treated as unused quota', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $executor = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('codec-large:' . bin2hex(random_bytes(12)));
    $options = new \Componenta\RateLimiter\Redis\RedisBackendOptions(maxRecordBytes: 65536);
    $backend = new RedisBackend($executor, $space, $options);
    $policy = new \Componenta\RateLimiter\Policy\SlidingWindowLogPolicy(4, 60000);
    $key = BucketKey::from('codec-large', 'a');
    $redisKey = $space->key($key->digest);
    $state = static fn (): array => executeFixtureScript($executor, 
        'return {redis.sha1hex(redis.call("GET",KEYS[1])),tostring(redis.call("STRLEN",KEYS[1])),string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}',
        [$redisKey], [], false,
    );
    try {
        expect($backend->consume($key, $policy, 2)->accepted)->toBeTrue();
        [$valid, $ttl] = executeFixtureScript($executor, 
            'return {redis.call("GET",KEYS[1]),string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}',
            [$redisKey], [], false,
        );
        // Generate the large input server-side. The production RESP parser
        // does not need to accept arbitrary large administrative replies.
        foreach ([
            // A value within the global ceiling but beyond the configured
            // budget has not been decoded: capacity, not certified damage.
            ['string.rep("x",65537)', [], BackendCapacityException::class],
            ['string.rep("x",1048576)', [], BackendCapacityException::class],
            ['string.rep("x",1048577)', [], InvalidStoredStateException::class],
            ['string.rep("x",65536)', [], InvalidStoredStateException::class],
            ['ARGV[1] .. "|" .. string.rep("9",60000)', [$valid], InvalidStoredStateException::class],
            ['ARGV[1] .. string.char(0)', [$valid], InvalidStoredStateException::class],
            ['ARGV[1] .. "|" .. string.rep("|",60000)', [$valid], InvalidStoredStateException::class],
        ] as [$expression, $arguments, $exception]) {
            $script = 'local raw=' . $expression . '; redis.call("SET",KEYS[1],raw,"PX","60000"); return {"ok"}';
            expect(executeFixtureScript($executor, $script, [$redisKey], $arguments, true))->toBe(['ok']);
            $before = $state();
            expect(fn () => $backend->inspect($key, $policy))->toThrow($exception);
            expect(fn () => $backend->consume($key, $policy, 1))->toThrow($exception);
            expect(fn () => $backend->reset($key, $policy))->toThrow($exception);
            expect($state())->toBe($before);
        }
        executeFixtureScript($executor, 'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}', [$redisKey], [$valid, $ttl], true);
        expect($backend->inspect($key, $policy)->remaining)->toBe(2);
    } finally {
        executeFixtureScript($executor, 'return {tostring(redis.call("DEL",KEYS[1]))}', [$redisKey], [], true);
    }
});


test('fixed window records must account for both the first and later accepted event', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $executor = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('fixed-invariant:' . bin2hex(random_bytes(12)));
    $backend = new RedisBackend($executor,$space);
    $policy = new FixedWindowPolicy(4,60000);
    $key = BucketKey::from('invariants','fixed');
    $redisKey = $space->key($key->digest);
    $state = static fn (): array => executeFixtureScript($executor, 
        'return {redis.call("GET",KEYS[1]),string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}',[$redisKey],[],false,
    );
    try {
        expect($backend->consume($key,$policy,1)->accepted)->toBeTrue();
        [$raw,$ttl] = $state();
        $fields = explode('|',$raw);
        // Keep the original deadline and start, but claim a second accepted
        // timestamp with only a single unit of total usage. Set start one
        // millisecond earlier than the observation (not a future clock).
        $fields[8] = (string) ((int) $fields[6] - 1);
        $fields[7] = (string) ((int) $fields[8] + $policy->windowMilliseconds);
        $corrupt = implode('|',$fields);
        executeFixtureScript($executor, 'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}',[$redisKey],[$corrupt,$ttl],true);
        expect(fn () => $backend->inspect($key,$policy))->toThrow(InvalidStoredStateException::class);
        expect(fn () => $backend->consume($key,$policy,1))->toThrow(InvalidStoredStateException::class);
        expect(fn () => $backend->reset($key,$policy))->toThrow(InvalidStoredStateException::class);
        expect($state())->toBe([$corrupt,$ttl]);

        // The same layout with two accepted units is structurally possible.
        $fields[9] = '2';
        $valid = implode('|',$fields);
        executeFixtureScript($executor, 'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}',[$redisKey],[$valid,$ttl],true);
        expect($backend->inspect($key,$policy)->remaining)->toBe(2);
    } finally {
        executeFixtureScript($executor, 'return {tostring(redis.call("DEL",KEYS[1]))}',[$redisKey],[],true);
    }
});

test('continuous persisted debts must represent an accepted integer debit and compatible refill history', function (bool $gcra): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    require_once __DIR__ . '/Support/ControlledRedisClock.php';
    $clock = new \Componenta\RateLimiter\Tests\TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $executor = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('debt-invariant:' . bin2hex(random_bytes(12)));
    $backend = new RedisBackend(new ControlledRedisClock($executor,$clock),$space);
    $key = BucketKey::from('invariants','continuous');
    $redisKey = $space->key($key->digest);
    $state = static fn (): array => executeFixtureScript($executor, 
        'return {redis.call("GET",KEYS[1]),string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}',[$redisKey],[],false,
    );
    $policy = static fn (int $rate) => $gcra
        ? new \Componenta\RateLimiter\Policy\GcraPolicy(4,$rate,100)
        : new \Componenta\RateLimiter\Policy\TokenBucketPolicy(4,$rate,100);
    try {
        foreach ([6,400,401] as $rate) {
            $p = $policy($rate);
            expect($backend->consume($key,$p,2)->accepted)->toBeTrue();
            [$raw,$ttl] = $state();
            $fields = explode('|',$raw);
            // All corrupt records use valid canonical integers, a valid
            // fingerprint, a self-consistent logical deadline, and a
            // physical deadline no earlier than the logical deadline.
            // Neither timestamp regression nor expiration can explain
            // rejection. These are specifically impossible stored debts.
            $invalidDebts = $rate === 6 ? [2,99,101] : [1,101,150];
            foreach ($invalidDebts as $debt) {
                $invalid = $fields;
                $invalid[8] = (string) $debt;
                $invalid[7] = (string) ($clock->ms + intdiv($debt,$rate) + (int) ($debt%$rate !== 0));
                $corrupt = implode('|',$invalid);
                executeFixtureScript($executor, 'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}',[$redisKey],[$corrupt,$ttl],true);
                expect(fn () => $backend->inspect($key,$p))->toThrow(InvalidStoredStateException::class);
                expect(fn () => $backend->consume($key,$p,1))->toThrow(InvalidStoredStateException::class);
                expect(fn () => $backend->reset($key,$p))->toThrow(InvalidStoredStateException::class);
                expect($state())->toBe([$corrupt,$ttl]);
            }
            executeFixtureScript($executor, 'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}',[$redisKey],[$raw,$ttl],true);
            expect($backend->inspect($key,$p)->remaining)->toBe(2);
            ++$clock->ms;
            // Rate 6 produces a nonintegral but valid persisted debt of
            // 294; a rate at or above capacity fully recovers in one tick.
            expect($backend->consume($key,$p,1)->accepted)->toBeTrue();
            $remaining = $rate === 6 ? 1 : 3;
            expect($backend->inspect($key,$p)->remaining)->toBe($remaining);
            $backend->reset($key,$p);
        }
    } finally {
        executeFixtureScript($executor, 'return {tostring(redis.call("DEL",KEYS[1]))}',[$redisKey],[],true);
    }
})->with([false,true]);


test('continuous stored debt validation agrees with a reachable post-debit state graph', function (bool $gcra): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    require_once __DIR__ . '/Support/ControlledRedisClock.php';
    $clock = new \Componenta\RateLimiter\Tests\TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $executor = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('reachable-debt:' . bin2hex(random_bytes(12)));
    $backend = new RedisBackend(new ControlledRedisClock($executor, $clock), $space);
    $key = BucketKey::from('invariants', 'reachable-debt');
    $redisKey = $space->key($key->digest);
    $state = static fn (): array => executeFixtureScript($executor, 
        'return {redis.call("GET",KEYS[1]),string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}', [$redisKey], [], false,
    );
    $set = static function (string $raw, string $ttl) use ($executor, $redisKey): void {
        expect(executeFixtureScript($executor, 
            'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}', [$redisKey], [$raw, $ttl], true,
        ))->toBe(['ok']);
    };

    try {
        foreach ([
            [2, 3, 5], [2, 5, 7], [3, 7, 17], [4, 6, 20], [3, 5, 10],
            [2, 6, 3], [2, 5, 10], [2, 5, 11], [1, 7, 3], [3, 5, 1],
        ] as [$capacity, $period, $rate]) {
            $policy = $gcra
                ? new \Componenta\RateLimiter\Policy\GcraPolicy($capacity, $rate, $period)
                : new \Componenta\RateLimiter\Policy\TokenBucketPolicy($capacity, $rate, $period);
            $maximum = $capacity * $period;

            // Start from zero debt. Traverse all reachable states using
            // single-tick refills and affordable positive integer debits.
            // Only the latter may create a persisted record. Do not reuse
            // the decoder's gcd, residue or interval equations.
            $queue = [0];
            $seen = [0 => true];
            $postDebit = [];
            for ($i = 0; $i < count($queue); ++$i) {
                $debt = $queue[$i];
                $next = [max(0, $debt - $rate)];
                for ($cost = 1; $debt + $cost * $period <= $maximum; ++$cost) {
                    $after = $debt + $cost * $period;
                    $postDebit[$after] = true;
                    $next[] = $after;
                }
                foreach ($next as $candidate) {
                    if (!isset($seen[$candidate])) {
                        $seen[$candidate] = true;
                        $queue[] = $candidate;
                    }
                }
            }

            expect($backend->consume($key, $policy, $capacity)->accepted)->toBeTrue();
            [$original, $ttl] = $state();
            $fields = explode('|', $original);
            // Retain the actual policy identity, last timestamp, canonical
            // encoding and sufficient physical expiry for every candidate.
            for ($debt = $period; $debt <= $maximum; ++$debt) {
                $remaining = intdiv($maximum - $debt, $period);
                $reset = intdiv($debt, $rate) + (int) ($debt % $rate !== 0);
                $raw = implode('|', array_replace($fields, [7 => (string) ($clock->ms + $reset), 8 => (string) $debt]));
                $set($raw, $ttl);
                if (isset($postDebit[$debt])) {
                    $snapshot = $backend->inspect($key, $policy);
                    expect([$snapshot->remaining, $snapshot->resetAfterMilliseconds])->toBe([$remaining, $reset]);
                } else {
                    expect(fn () => $backend->inspect($key, $policy))->toThrow(InvalidStoredStateException::class);
                    expect(fn () => $backend->consume($key, $policy, 1))->toThrow(InvalidStoredStateException::class);
                    expect(fn () => $backend->reset($key, $policy))->toThrow(InvalidStoredStateException::class);
                }
                expect($state())->toBe([$raw, $ttl]);
            }
            $set($original, $ttl);
            $backend->reset($key, $policy);
        }
    } finally {
        executeFixtureScript($executor, 'return {tostring(redis.call("DEL",KEYS[1]))}', [$redisKey], [], true);
    }
})->with([false, true]);

test('high-rate continuous debt residues remain exact near the scaled integer ceiling', function (bool $gcra): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    require_once __DIR__ . '/Support/ControlledRedisClock.php';
    $clock = new \Componenta\RateLimiter\Tests\TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $executor = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('large-debt-residue:' . bin2hex(random_bytes(12)));
    $backend = new RedisBackend(new ControlledRedisClock($executor, $clock), $space);
    $key = BucketKey::from('invariants', 'large-debt-residue');
    $redisKey = $space->key($key->digest);
    $period = 2000000000000000;
    $rate = 3000000000000001;
    $policy = $gcra
        ? new \Componenta\RateLimiter\Policy\GcraPolicy(2, $rate, $period)
        : new \Componenta\RateLimiter\Policy\TokenBucketPolicy(2, $rate, $period);
    $state = static fn (): array => executeFixtureScript($executor, 
        'return {redis.call("GET",KEYS[1]),string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}', [$redisKey], [], false,
    );

    try {
        expect($backend->consume($key, $policy, 2)->accepted)->toBeTrue();
        ++$clock->ms;
        expect($backend->consume($key, $policy, 1)->accepted)->toBeTrue();
        [$raw, $ttl] = $state();
        $fields = explode('|', $raw);
        $debt = 2999999999999999;
        expect($fields[8])->toBe((string) $debt);
        expect($backend->inspect($key, $policy)->remaining)->toBe(0);
        // Both neighbouring debts have the same valid deadline and
        // fingerprint, but neither residue can occur after an integer debit.
        foreach ([$debt - 1, $debt + 1] as $corruptDebt) {
            $invalid = implode('|', array_replace($fields, [8 => (string) $corruptDebt]));
            executeFixtureScript($executor, 'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}',
                [$redisKey], [$invalid, $ttl], true);
            expect(fn () => $backend->inspect($key, $policy))->toThrow(InvalidStoredStateException::class);
            expect(fn () => $backend->consume($key, $policy, 1))->toThrow(InvalidStoredStateException::class);
            expect(fn () => $backend->reset($key, $policy))->toThrow(InvalidStoredStateException::class);
            expect($state())->toBe([$invalid, $ttl]);
        }
        executeFixtureScript($executor, 'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}',
            [$redisKey], [$raw, $ttl], true);
        ++$clock->ms;
        expect($backend->inspect($key, $policy)->remaining)->toBe(2);
    } finally {
        executeFixtureScript($executor, 'return {tostring(redis.call("DEL",KEYS[1]))}', [$redisKey], [], true);
    }
})->with([false, true]);


test('a sliding counter cannot have previous-window usage before its first boundary', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    require_once __DIR__ . '/Support/ControlledRedisClock.php';
    $clock = new \Componenta\RateLimiter\Tests\TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $executor = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('first-counter-window:' . bin2hex(random_bytes(12)));
    // A valid but very large window makes the Unix first aligned window
    // observable while keeping the real Redis physical deadline in the future.
    $window = $clock->ms + 1000;
    $policy = new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(4, $window);
    $backend = new RedisBackend(
        new ControlledRedisClock($executor, $clock),
        $space,
        new \Componenta\RateLimiter\Redis\RedisBackendOptions(maxRecoveryHorizonMilliseconds: 2 * $window),
    );
    $key = BucketKey::from('invariants', 'first-counter-window');
    $redisKey = $space->key($key->digest);
    $state = static fn (): array => executeFixtureScript($executor, 
        'return {redis.call("GET",KEYS[1]),string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}', [$redisKey], [], false,
    );
    $set = static function (string $raw, string $ttl) use ($executor, $redisKey): void {
        expect(executeFixtureScript($executor, 
            'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}', [$redisKey], [$raw, $ttl], true,
        ))->toBe(['ok']);
    };

    try {
        expect($backend->consume($key, $policy, 1)->accepted)->toBeTrue();
        [$raw, $ttl] = $state();
        $fields = explode('|', $raw);
        expect(array_slice($fields, 8))->toBe(['0', '1']);
        $corrupt = implode('|', array_replace($fields, [8 => '1']));
        $set($corrupt, $ttl);
        // All other bounds and the fingerprint, logical expiry and physical
        // TTL remain valid; only previous usage in window zero is impossible.
        expect(fn () => $backend->inspect($key, $policy))->toThrow(InvalidStoredStateException::class);
        expect(fn () => $backend->consume($key, $policy, 1))->toThrow(InvalidStoredStateException::class);
        expect(fn () => $backend->reset($key, $policy))->toThrow(InvalidStoredStateException::class);
        expect($state())->toBe([$corrupt, $ttl]);

        $set($raw, $ttl);
        expect($backend->inspect($key, $policy)->remaining)->toBe(3);
        $clock->ms = $window;
        expect($backend->consume($key, $policy, 1)->snapshot->remaining)->toBe(2);
        // The identical counts are valid once the first boundary has passed.
        [$second, $secondTtl] = $state();
        expect(array_slice(explode('|', $second), 8))->toBe(['1', '1']);
        expect($secondTtl)->toBe((string) (3 * $window));
        expect($backend->inspect($key, $policy)->remaining)->toBe(2);
    } finally {
        executeFixtureScript($executor, 'return {tostring(redis.call("DEL",KEYS[1]))}', [$redisKey], [], true);
    }
});


test('retained v1 policy identity and parameters must agree in both directions', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    require_once __DIR__ . '/Support/ControlledRedisClock.php';
    $clock = new \Componenta\RateLimiter\Tests\TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $executor = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('identity-invariant:' . bin2hex(random_bytes(12)));
    $backend = new \Componenta\RateLimiter\Redis\RedisAtomicBackend(new ControlledRedisClock($executor, $clock), $space);
    $key = BucketKey::from('invariants', 'identity');
    $redisKey = $space->key($key->digest);
    $state = static fn (): array => executeFixtureScript($executor, 
        'return {redis.call("GET",KEYS[1]),string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}', [$redisKey], [], false,
    );
    $set = static function (string $raw, string $ttl) use ($executor, $redisKey): void {
        expect(executeFixtureScript($executor, 
            'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}', [$redisKey], [$raw, $ttl], true,
        ))->toBe(['ok']);
    };

    $policies = [
        [new FixedWindowPolicy(4, 1000), new FixedWindowPolicy(5, 1000)],
        [new \Componenta\RateLimiter\Policy\SlidingWindowLogPolicy(4, 1000), new \Componenta\RateLimiter\Policy\SlidingWindowLogPolicy(5, 1000)],
        [new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(4, 1000), new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(5, 1000)],
        [new \Componenta\RateLimiter\Policy\TokenBucketPolicy(4, 1, 1000), new \Componenta\RateLimiter\Policy\TokenBucketPolicy(5, 1, 1000)],
        [new \Componenta\RateLimiter\Policy\GcraPolicy(4, 1, 1000), new \Componenta\RateLimiter\Policy\GcraPolicy(5, 1, 1000)],
    ];
    $other = \Componenta\RateLimiter\RateLimitCharge::from('invariants', 'identity-other', new FixedWindowPolicy(3, 60000));
    $otherKey = $space->key($other->key->digest);
    try {
        expect($backend->consume($other->key, $other->policy, 1)->accepted)->toBeTrue();
        foreach ($policies as [$policy, $replacement]) {
            expect($backend->consume($key, $policy, 2)->accepted)->toBeTrue();
            [$raw, $ttl] = $state();
            $fields = explode('|', $raw);
            foreach ([
                [2 => $replacement->fingerprint], // Same parameters, different canonical fingerprint.
                [3 => '5'],                      // Same fingerprint, different capacity.
            ] as $changes) {
                $corrupt = implode('|', array_replace($fields, $changes));
                $set($corrupt, $ttl);
                expect(fn () => $backend->inspect($key, $policy))->toThrow(InvalidStoredStateException::class);
                expect(fn () => $backend->consume($key, $policy, 1))->toThrow(InvalidStoredStateException::class);
                expect(fn () => $backend->reset($key, $policy))->toThrow(InvalidStoredStateException::class);
                if (getenv('REDIS_ATOMIC') === '1') {
                    // A valid first bucket must not be debited by the failed batch.
                    expect(fn () => $backend->consumeMany(new \Componenta\RateLimiter\RateLimitBatch(
                        $other, new \Componenta\RateLimiter\RateLimitCharge($key, $policy),
                    )))->toThrow(InvalidStoredStateException::class);
                    expect($backend->inspect($other->key, $other->policy)->remaining)->toBe(2);
                }
                expect($state())->toBe([$corrupt, $ttl]);
            }

            // Positive control: both fingerprint and parameters differ from
            // the requested policy, but the original stored policy is intact.
            $set($raw, $ttl);
            expect($backend->inspect($key, $policy)->remaining)->toBe(2);
            expect(fn () => $backend->inspect($key, $replacement))
                ->toThrow(\Componenta\RateLimiter\Exception\PolicyMismatchException::class);
            expect(fn () => $backend->consume($key, $replacement, 1))
                ->toThrow(\Componenta\RateLimiter\Exception\PolicyMismatchException::class);
            expect(fn () => $backend->reset($key, $replacement))
                ->toThrow(\Componenta\RateLimiter\Exception\PolicyMismatchException::class);
            expect($state())->toBe([$raw, $ttl]);
            $clock->ms += $backend->inspect($key, $policy)->resetAfterMilliseconds;
            expect($backend->inspect($key, $replacement)->remaining)->toBe(5);
            expect($backend->consume($key, $replacement, 1)->accepted)->toBeTrue();
            $backend->reset($key, $replacement);
        }
    } finally {
        executeFixtureScript($executor, 'return {tostring(redis.call("DEL",unpack(KEYS)))}', [$redisKey, $otherKey], [], true);
    }
});
