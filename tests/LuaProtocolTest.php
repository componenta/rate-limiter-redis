<?php

declare(strict_types=1);

require_once __DIR__ . '/Support/ScriptFixture.php';

use Componenta\RateLimiter\{RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Exception\IndeterminateOperationException;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\RedisAtomicBackend;
use Componenta\Redis\{RedisKeyspace, RedisScriptExecutorInterface};
use Componenta\Redis\Transport\RedisSocketExecutor;
use Componenta\RateLimiter\Tests\TestClock;

require_once __DIR__ . '/Support/ControlledRedisClock.php';

/** Test-only fault injection at the final Lua command acknowledgement. */
final class LuaCommitAcknowledgementFault implements RedisScriptExecutorInterface
{
    public int $calls = 0;

    public function __construct(
        private readonly RedisScriptExecutorInterface $inner,
        private readonly string $needle,
        private readonly string $replacement,
    ) {}

    public function executeScript(\Componenta\Redis\RedisScript $script, array $keys, array $arguments, \Componenta\Redis\RedisOperationEffect $effect): array
    {
        if (substr_count($script->source, $this->needle) !== 1) {
            throw new LogicException('Expected exactly one acknowledgement injection target.');
        }
        ++$this->calls;
        return $this->inner->executeScript(
            new \Componenta\Redis\RedisScript(str_replace($this->needle, $this->replacement, $script->source)), $keys, $arguments, $effect,
        );
    }
}

test('unexpected final Lua write acknowledgements never certify success or replay a debit or reset', function (
    string $operation, bool $committed, string $badReply,
): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    if ($operation === 'batch' && getenv('REDIS_ATOMIC') !== '1') {
        test()->markTestSkipped('Requires Redis 8.4+.');
    }

    $clock = new TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $transport = new RedisSocketExecutor($endpoint);
    $executor = new ControlledRedisClock($transport, $clock);
    $space = new RedisKeyspace('lua-ack:' . bin2hex(random_bytes(12)), 'ack');
    $backend = new RedisAtomicBackend($executor, $space);
    $a = RateLimitCharge::from('ack', 'a', new FixedWindowPolicy(4, 60000));
    $b = RateLimitCharge::from('ack', 'b', new FixedWindowPolicy(6, 60000));
    $keys = [$space->key($a->key->digest), $space->key($b->key->digest)];

    // Start with live state on both keys and exact absolute deadlines.
    $capture = static fn (): array => executeFixtureScript($transport, 
        'local r={} for _,key in ipairs(KEYS) do local raw=redis.call("GET",key); r[#r+1]=raw or "absent"; r[#r+1]=string.format("%.0f",redis.call("PEXPIRETIME",key)); end return r',
        $keys, [], false,
    );
    try {
        expect($backend->consume($a->key, $a->policy, 1)->accepted)->toBeTrue();
        expect($backend->consume($b->key, $b->policy, 1)->accepted)->toBeTrue();
        $before = $capture();
        $needle = match ($operation) {
            'single' => 'result=redis.pcall("SET",writes[1],writes[2],"PXAT",dec(latest))',
            'batch' => 'result=redis.pcall("MSETEX",unpack(args))',
            'reset' => 'local result=redis.pcall("DEL",key)',
            default => throw new LogicException('Unknown fault scenario.'),
        };
        // One variant executes the real final command and changes only its
        // acknowledgement; the other never executes the command at all.
        // The client must not pretend to distinguish these two histories.
        $replacement = $committed
            ? $needle . "\n    result=" . $badReply
            : ($operation === 'reset' ? 'local result=' : 'result=') . $badReply;
        $fault = new LuaCommitAcknowledgementFault($executor, $needle, $replacement);
        $subject = new RedisAtomicBackend($fault, $space);
        $call = match ($operation) {
            'single' => fn () => $subject->consume($a->key, $a->policy, 1),
            'batch' => fn () => $subject->consumeMany(new RateLimitBatch($a, $b)),
            'reset' => fn () => $subject->reset($a->key, $a->policy),
        };

        expect($call)->toThrow(IndeterminateOperationException::class);
        expect($fault->calls)->toBe(1);
        $after = $capture();
        if (!$committed) {
            expect($after)->toBe($before);
            expect($backend->inspect($a->key, $a->policy)->remaining)->toBe(3);
            expect($backend->inspect($b->key, $b->policy)->remaining)->toBe(5);
        } elseif ($operation === 'reset') {
            expect($after[0])->toBe('absent');
            expect($after[1])->toBe('-2');
            expect(array_slice($after, 2))->toBe(array_slice($before, 2));
            expect($backend->inspect($a->key, $a->policy)->remaining)->toBe(4);
            expect($backend->inspect($b->key, $b->policy)->remaining)->toBe(5);
        } else {
            expect($after[0])->not->toBe($before[0]);
            expect($after[1])->toBe($before[1]);
            expect($backend->inspect($a->key, $a->policy)->remaining)->toBe(2);
            if ($operation === 'batch') {
                expect($after[2])->not->toBe($before[2]);
                expect($after[3])->toBe($before[3]);
                expect($backend->inspect($b->key, $b->policy)->remaining)->toBe(4);
            } else {
                expect(array_slice($after, 2))->toBe(array_slice($before, 2));
                expect($backend->inspect($b->key, $b->policy)->remaining)->toBe(5);
            }
        }
        // A later independent request operates on the observed state.
        expect($backend->consume($a->key, $a->policy, 1)->accepted)->toBeTrue();
        expect($backend->inspect($a->key, $a->policy)->remaining)
            ->toBe(!$committed ? 2 : ($operation === 'reset' ? 3 : 1));
    } finally {
        executeFixtureScript($transport, 'return {tostring(redis.call("DEL",unpack(KEYS)))}', $keys, [], true);
    }
})->with([
    ['single', false, 'false'],
    ['single', true, '{ok="UNEXPECTED"}'],
    ['batch', false, '0'],
    ['batch', true, '2'],
    ['reset', false, 'false'],
    ['reset', true, '2'],
    ['reset', true, '{ok="UNEXPECTED"}'],
]);

test('raw Lua requests validate every argument and key before any quota mutation', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $source = file_get_contents(__DIR__ . '/../resources/lua/transition.lua');
    if ($source === false) {
        throw new LogicException('Missing production Lua script.');
    }
    $transport = new RedisSocketExecutor($endpoint);
    $clock = new TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $executor = new ControlledRedisClock($transport, $clock);
    $space = new RedisKeyspace('lua-args:' . bin2hex(random_bytes(12)), 'args');
    $policy = new FixedWindowPolicy(4, 60000);
    $a = RateLimitCharge::from('args', 'a', $policy);
    $b = RateLimitCharge::from('args', 'b', $policy);
    $keys = [$space->key($a->key->digest), $space->key($b->key->digest)];
    $backend = new RedisAtomicBackend($executor, $space);
    $bounds = ['consume', '1024', '65536', '1048576', '86400000', '4096'];
    $charge = ['fixed', $policy->fingerprint, '4', '60000', '0', '1'];
    $valid = [...$bounds, ...$charge];
    $capture = static fn (): array => executeFixtureScript($transport, 
        'local r={} for _,key in ipairs(KEYS) do local raw=redis.call("GET",key); r[#r+1]=raw or "absent"; r[#r+1]=string.format("%.0f",redis.call("PEXPIRETIME",key)); end return r',
        $keys, [], false,
    );

    try {
        expect($backend->consume($a->key, $policy, 4)->accepted)->toBeTrue();
        expect($backend->consume($b->key, $policy, 1)->accepted)->toBeTrue();
        $before = $capture();

        $bad = [
            array_slice($valid, 0, -1),
            [...$valid, 'extra'],
        ];
        foreach ([
            0 => ['unknown', ''],
            1 => ['0', '8193', '01024', '1e3'],
            2 => ['511', '1048577', '-1'],
            3 => ['65535', '4194305'],
            4 => ['0', '59999', '4503599627370496'],
            5 => ['0', '1023', '8193'],
            6 => ['unknown', 'FIXED'],
            7 => [str_repeat('a', 63), str_repeat('g', 64)],
            8 => ['0', '04', '4503599627370496'],
            9 => ['0', '060000', 'NaN'],
            10 => ['1', '-1'],
            11 => ['0', '5', '-1', '+1', '1.0', '1e0', "1\0"],
        ] as $index => $values) {
            foreach ($values as $value) {
                $bad[] = array_replace($valid, [$index => $value]);
            }
        }
        foreach ($bad as $arguments) {
            expect(executeFixtureScript($executor, $source, [$keys[0]], $arguments, true))->toBe(['error', 'unsupported']);
            expect($capture())->toBe($before);
        }

        // All of these two-key calls are rejected before writes, including
        // the case where the first bucket is exhausted and the later charge
        // is invalid. On older Redis the capability check takes precedence.
        $batch = [...$bounds, ...$charge, ...$charge];
        foreach ([
            [$keys, array_replace($batch, [17 => '0'])],
            [[$keys[0], $keys[0]], $batch],
            [$keys, array_replace($batch, [0 => 'inspect'])],
            [$keys, array_replace($batch, [0 => 'reset'])],
            [$keys, $valid],
        ] as [$requestKeys, $arguments]) {
            expect(executeFixtureScript($executor, $source, $requestKeys, $arguments, true))->toBe(['error', 'unsupported']);
            expect($capture())->toBe($before);
        }

        // Positive controls: the same raw request is admissible and a
        // normal denial is distinguishable from invalid protocol input.
        expect(executeFixtureScript($executor, $source, [$keys[0]], $valid, true))->toBe(['ok', '0', '60000', '0', '60000']);
        expect($capture())->toBe($before);
        expect(executeFixtureScript($executor, $source, [$keys[1]], $valid, true))->toBe(['ok', '1', '0', '2', '60000']);
        expect($backend->inspect($b->key, $policy)->remaining)->toBe(2);
    } finally {
        executeFixtureScript($transport, 'return {tostring(redis.call("DEL",unpack(KEYS)))}', $keys, [], true);
    }
});
