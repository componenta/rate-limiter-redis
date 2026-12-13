<?php

declare(strict_types=1);

require_once __DIR__ . '/Support/ScriptFixture.php';

use Componenta\RateLimiter\{AtomicMultiBucketBackendInterface, BucketKey, RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Exception\{BackendCapacityException, BackendFailureException, IndeterminateOperationException, PolicyMismatchException, UnsupportedPolicyException};
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, SlidingWindowLogPolicy};
use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisBackend, RedisBackendOptions};
use Componenta\Redis\{RedisKeyspace, RedisScript, RedisScriptExecutorInterface};
use Componenta\Redis\RedisHashSlot;
use Componenta\Redis\Transport\RedisSocketExecutor;

final class RecordingExecutor implements RedisScriptExecutorInterface
{
    public array $reply = ['ok', '1', '0', '2', '1000'];
    public array $calls = [];
    public RedisScript $script;

    public function executeScript(RedisScript $script, array $keys, array $arguments, \Componenta\Redis\RedisOperationEffect $effect): array
    {
        $this->script = $script;
        $this->calls[] = [$keys, $arguments, $effect === \Componenta\Redis\RedisOperationEffect::MayMutate];
        return $this->reply;
    }
}

test('canonical keyspace and cluster slot vectors', function (): void {
    $bucket = BucketKey::from('api', 'user:1');
    $space = new RedisKeyspace('production', 'auth');
    expect($space->key($bucket->digest))->toBe('production:{auth}:' . $bucket->digest)
        ->and(RedisHashSlot::of('123456789'))->toBe(0x31c3)
        ->and(RedisHashSlot::of('x:{auth}:one'))->toBe(RedisHashSlot::of('y:{auth}:two'));
    expect(fn () => new RedisBackend(new RecordingExecutor(), new RedisKeyspace('wrong{tag}')))->toThrow(InvalidArgumentException::class);
});

test('both backends preserve the single-bucket protocol and their distinct capabilities', function (string $backendClass, bool $atomic): void {
    $executor = new RecordingExecutor();
    $backend = new $backendClass(executor: $executor);
    expect($backend instanceof AtomicMultiBucketBackendInterface)->toBe($atomic);
    $policy = new FixedWindowPolicy(3, 1000);
    $key = BucketKey::from('api', 'user');
    $result = $backend->consume($key, $policy, 1);
    expect($result->accepted)->toBeTrue()->and($result->snapshot->remaining)->toBe(2)
        ->and($executor->calls[0][1][5])->toBe('4096')
        ->and($executor->calls[0][1][7])->toBe($policy->fingerprint)
        ->and($executor->calls[0][2])->toBeTrue();
    $executor->reply = ['ok', '2', '1000'];
    expect($backend->inspect($key, $policy)->remaining)->toBe(2)
        ->and($executor->calls[1][2])->toBeFalse();

    $executor->reply = ['ok'];
    $backend->reset($key, $policy);
    expect($executor->calls[2][2])->toBeTrue();
})->with([
    'single bucket' => [RedisBackend::class, false],
    'atomic batch' => [RedisAtomicBackend::class, true],
]);

test('single and atomic backends reuse the packaged script while keeping their executors and keys separate', function (): void {
    $single = new RecordingExecutor();
    $atomic = new RecordingExecutor();
    $atomic->reply = ['ok', '1', '0', '2', '1000', '1', '1000'];
    $backend = new RedisBackend($single, new RedisKeyspace('single'));
    $batchBackend = new RedisAtomicBackend($atomic, new RedisKeyspace('batch', 'quota'));
    $policy = new FixedWindowPolicy(3, 1000);
    $user = RateLimitCharge::from('api', 'user', $policy);
    $tenant = RateLimitCharge::from('api', 'tenant', $policy, 2);

    $backend->consume($user->key, $policy, $user->cost);
    $result = $batchBackend->consumeMany(new RateLimitBatch($user, $tenant));

    expect($result->accepted)->toBeTrue()
        ->and(array_column($result->snapshots, 'remaining'))->toBe([2, 1])
        ->and(array_column($single->calls, 0))->toBe([['single:' . $user->key->digest]])
        ->and(array_column($atomic->calls, 0))->toBe([[
            'batch:{quota}:' . $user->key->digest,
            'batch:{quota}:' . $tenant->key->digest,
        ]])
        ->and($atomic->script)->toBe($single->script);
});

test('invalid input and unsupported policy are rejected before I/O', function (): void {
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor, options: new RedisBackendOptions(maxLogEntries: 2));
    $key = BucketKey::from('api', 'user');
    expect(fn () => $backend->consume($key, new FixedWindowPolicy(3, 1000), 0))->toThrow(InvalidArgumentException::class);
    expect(fn () => $backend->inspect($key, new SlidingWindowLogPolicy(3, 1000)))->toThrow(UnsupportedPolicyException::class);
    expect($executor->calls)->toBe([]);
});

test('malformed mutation response is indeterminate; malformed inspection is not', function (): void {
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor);
    $key = BucketKey::from('api', 'user');
    $policy = new FixedWindowPolicy(3, 1000);
    $executor->reply = ['ok', '1', '0', '3', '1000'];
    expect(fn () => $backend->consume($key, $policy, 1))->toThrow(IndeterminateOperationException::class);
    expect(fn () => $backend->inspect($key, $policy))->toThrow(BackendFailureException::class);
    $executor->reply = ['error', 'mismatch'];
    expect(fn () => $backend->reset($key, $policy))->toThrow(PolicyMismatchException::class);
});

test('batch response is ordered and preserves snapshots on denial', function (): void {
    $executor = new RecordingExecutor();
    $executor->reply = ['ok', '0', '1000', '3', '0', '0', '1000'];
    $backend = new RedisAtomicBackend($executor);
    $result = $backend->consumeMany(new RateLimitBatch(
        RateLimitCharge::from('api','x',new FixedWindowPolicy(3,1000)),
        RateLimitCharge::from('api','y',new FixedWindowPolicy(2,1000)),
    ));
    expect($result->accepted)->toBeFalse()->and($result->retryAfterMilliseconds)->toBe(1000)
        ->and($result->snapshots[0]->remaining)->toBe(3)->and($result->snapshots[1]->remaining)->toBe(0);
});

test('cross-slot cluster requests fail before connecting', function (): void {
    $executor = new RedisSocketExecutor(cluster: true);
    expect(fn () => executeFixtureScript($executor, 'return {}',['{a}:x','{b}:y'],[],true))->toThrow(InvalidArgumentException::class);
});


test('backend resource configuration rejects each unsafe bound independently', function (array $options): void {
    expect(fn()=>new RedisBackendOptions(...$options))->toThrow(InvalidArgumentException::class);
})->with([
    [['maxLogEntries'=>0]], [['maxLogEntries'=>8193]],
    [['maxRecordBytes'=>511]], [['maxRecordBytes'=>1048577]],
    [['maxBatchSize'=>0]], [['maxBatchSize'=>129]],
    [['maxBatchBytes'=>65535]], [['maxBatchBytes'=>4194305]],
    [['maxRecoveryHorizonMilliseconds'=>0]], [['maxRecoveryHorizonMilliseconds'=>4503599627370496]],
]);

test('batch and recovery horizon limits are enforced before invoking executor', function (): void {
    $executor=new RecordingExecutor();
    $backend=new RedisAtomicBackend($executor,options:new RedisBackendOptions(maxBatchSize:1,maxRecoveryHorizonMilliseconds:100));
    $a=RateLimitCharge::from('api','a',new FixedWindowPolicy(2,100));
    $b=RateLimitCharge::from('api','b',new FixedWindowPolicy(2,100));
    expect(fn()=> $backend->consumeMany(new RateLimitBatch($a,$b)))->toThrow(BackendCapacityException::class);
    expect(fn()=> $backend->inspect($a->key,new FixedWindowPolicy(2,101)))->toThrow(UnsupportedPolicyException::class);
    expect($executor->calls)->toBe([]);
    $executor->reply = ['ok', '1', '0', '1', '100'];
    $result = $backend->consumeMany(new RateLimitBatch($a));
    expect($result->accepted)->toBeTrue()
        ->and($result->snapshots[0]->remaining)->toBe(1)
        ->and($executor->calls)->toHaveCount(1);
});

test('each defined server protocol error maps to the core exception', function (string $code,string $class): void {
    $executor=new RecordingExecutor();
    $executor->reply=['error',$code];
    $backend=new RedisBackend($executor);
    $key=BucketKey::from('api','x');
    $policy=new FixedWindowPolicy(3,1000);
    expect(fn()=> $backend->consume($key,$policy,1))->toThrow($class);
    if ($code!=='indeterminate') {
        expect(fn()=> $backend->inspect($key,$policy))->toThrow($class);
    } else {
        expect(fn()=> $backend->inspect($key,$policy))->toThrow(BackendFailureException::class);
    }
})->with([
    ['mismatch',PolicyMismatchException::class],
    ['clock',\Componenta\RateLimiter\Exception\ClockRegressionException::class],
    ['state',\Componenta\RateLimiter\Exception\InvalidStoredStateException::class],
    ['unsupported',UnsupportedPolicyException::class],
    ['capacity',\Componenta\RateLimiter\Exception\BackendCapacityException::class],
    ['backend',BackendFailureException::class],
    ['indeterminate',IndeterminateOperationException::class],
]);

test('invalid wire replies cannot be mistaken for valid quota decisions', function (array $reply): void {
    $executor=new RecordingExecutor();
    $executor->reply=$reply;
    $backend=new RedisBackend($executor);
    $key=BucketKey::from('api','x');
    $policy=new FixedWindowPolicy(3,1000);
    expect(fn()=> $backend->consume($key,$policy,1))->toThrow(IndeterminateOperationException::class);
})->with([
    [['status'=>'ok']],
    [['ok','2','0','2','1000']],
    [['ok','1','0','03','1000']],
    [['ok','1','0','2','4503599627370496']],
    [['ok','1','0',2,'1000']],
    [['ok','1','1','2','1000']],
    [['ok','0','1000','2','1000']],
    [['ok','0','1001','0','1000']],
    [['ok','0','0','0','1000']],
    [['ok','1','0','3','0']],
]);

test('executor exceptions preserve a declared failure but classify unexpected failures conservatively', function (): void {
    $executor=new class implements RedisScriptExecutorInterface {
        public function executeScript(\Componenta\Redis\RedisScript $script, array $keys, array $arguments, \Componenta\Redis\RedisOperationEffect $effect): array {
            throw new RuntimeException('Unexpected transport failure.');
        }
    };
    $backend=new RedisBackend($executor);
    $key=BucketKey::from('api','x');
    $policy=new FixedWindowPolicy(3,1000);
    expect(fn()=> $backend->consume($key,$policy,1))->toThrow(IndeterminateOperationException::class);
    expect(fn()=> $backend->reset($key,$policy))->toThrow(IndeterminateOperationException::class);
    expect(fn()=> $backend->inspect($key,$policy))->toThrow(BackendFailureException::class);
    $recording=new RecordingExecutor();
    $backend=new RedisBackend($recording);
    $recording->reply=['ok','extra'];
    expect(fn()=> $backend->reset($key,$policy))->toThrow(IndeterminateOperationException::class);
});

test('live backends and executors cannot be serialized or restored and debug output redacts credentials', function (): void {
    $executor=new RedisSocketExecutor(username:'test-user',password:'unique-sensitive-test-value');
    foreach ([new RedisBackend($executor),new RedisAtomicBackend($executor),$executor] as $object) {
        expect(fn()=>serialize($object))->toThrow(LogicException::class);
        expect(fn()=> $object->__unserialize([]))->toThrow(LogicException::class);
    }
    $debug=$executor->__debugInfo();
    expect($debug['credentialsConfigured'])->toBeTrue();
    expect(json_encode($debug))->not->toContain('unique-sensitive-test-value')->not->toContain('test-user');
});

test('invalid transport configuration is rejected before connecting', function (array $options): void {
    expect(fn()=>new RedisSocketExecutor(...$options))->toThrow(InvalidArgumentException::class);
})->with([
    [['seed'=>'tcp://localhost:6379']],
    [['seed'=>'localhost:65536']],
    [['seed'=>'localhost']],
    [['seed'=>':6379']],
    [['seed'=>'localhost:0']],
    [['seed'=>'[127.0.0.1]:6379']],
    [['seed'=>'[1:::2]:6379']],
    [['seed'=>'[::g]:6379']],
    [['seed'=>'[::1]:65536']],
    [['cluster'=>true,'clusterNodes'=>['[1:::2]:6379']]],
    [['clusterNodes'=>['localhost:6380']]],
    [['cluster'=>true,'clusterNodes'=>[123]]],
    [['username'=>'user']],
    [['password'=>'']],
    [['connectTimeout'=>0.0]],
    [['commandTimeout'=>INF]],
    [['maxRedirects'=>17]],
]);

test('invalid transport arguments do not open a connection', function (): void {
    $executor=new RedisSocketExecutor('127.0.0.1:1');
    foreach ([[[],[]],[[1],[]],[['x'],[1]],[[2=>'x'],[]],[['x'],[2=>'a']],
        [array_fill(0,129,'x'),[]],[['x'],array_fill(0,1025,'a')]] as [$keys,$args]) {
        expect(fn()=> executeFixtureScript($executor, 'return {}',$keys,$args,true))->toThrow(InvalidArgumentException::class);
    }
});


test('wire recovery delays cannot exceed the algorithm horizon', function (object $policy,int $horizon):void {
    $executor=new RecordingExecutor();
    $backend=new RedisBackend($executor);
    $key=BucketKey::from('api','horizon');
    $executor->reply=['ok','1','0','0',(string)($horizon+1)];
    expect(fn()=> $backend->consume($key,$policy,1))->toThrow(IndeterminateOperationException::class);
    $executor->reply=['ok','0',(string)($horizon+1)];
    expect(fn()=> $backend->inspect($key,$policy))->toThrow(BackendFailureException::class);
    $executor->reply=['ok','0',(string)$horizon];
    expect($backend->inspect($key,$policy)->resetAfterMilliseconds)->toBe($horizon);
})->with([
    [new FixedWindowPolicy(3,1000),1000],
    [new SlidingWindowLogPolicy(3,1000),1000],
    [new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(3,1000),2000],
    [new \Componenta\RateLimiter\Policy\TokenBucketPolicy(3,2,1001),1502],
    [new \Componenta\RateLimiter\Policy\GcraPolicy(3,2,1001),1502],
]);

test('wire fixed-window denial cannot advertise retry earlier than its reset', function ():void {
    $executor=new RecordingExecutor();
    $executor->reply=['ok','0','999','0','1000'];
    $backend=new RedisBackend($executor);
    expect(fn()=> $backend->consume(BucketKey::from('api','fixed'),new FixedWindowPolicy(3,1000),1))
        ->toThrow(IndeterminateOperationException::class);
});

test('wire accepted log cannot have a shorter recovery delay than its window', function ():void {
    $executor=new RecordingExecutor();
    $executor->reply=['ok','1','0','2','999'];
    $backend=new RedisBackend($executor);
    expect(fn()=> $backend->consume(BucketKey::from('api','log'),new SlidingWindowLogPolicy(3,1000),1))
        ->toThrow(IndeterminateOperationException::class);
});


/** Construct the exact PHP object wire representation without using reflection. */
function redisConfigWire(string $class, array $fields): string
{
    $payload = '';
    foreach ($fields as $key => $value) {
        $payload .= serialize($key) . serialize($value);
    }
    return sprintf('O:%d:"%s":%d:{%s}', strlen($class), $class, count($fields), $payload);
}

test('Redis value configurations preserve validated native serialization', function (): void {
    foreach ([
        new RedisKeyspace('componenta:rl:v1'),
        new RedisKeyspace('production:auth', 'shared'),
        new RedisBackendOptions(),
        new RedisBackendOptions(64, 4096, 8, 8192, 120000),
    ] as $config) {
        $restored = unserialize(serialize($config));
        expect($restored)->toEqual($config);
        expect(serialize($restored))->toBe(serialize($config));
    }
});

test('native restoration cannot bypass keyspace validation or inject hash tags', function (array $fields): void {
    expect(fn () => new RedisBackend(new RecordingExecutor(), unserialize(redisConfigWire(RedisKeyspace::class, $fields))))
        ->toThrow(InvalidArgumentException::class);
})->with([
    [['prefix' => '{foreign}', 'hashTag' => null]],
    [['prefix' => 'safe', 'hashTag' => 'bad}tag']],
    [['prefix' => 'safe', 'hashTag' => '']],
    [['prefix' => '', 'hashTag' => null]],
    [['prefix' => 42, 'hashTag' => null]],
    [['prefix' => 'safe', 'hashTag' => 42]],
    [['prefix' => 'safe', 'foreign' => null]],
    [['prefix' => 'safe']],
    [['prefix' => 'safe', 'hashTag' => null, 'extra' => 1]],
]);

test('native restoration cannot bypass resource ceilings or accept malformed options', function (string $field, mixed $value): void {
    $fields = (new RedisBackendOptions())->__serialize();
    $fields[$field] = $value;
    expect(fn () => unserialize(redisConfigWire(RedisBackendOptions::class, $fields)))
        ->toThrow(InvalidArgumentException::class);
})->with([
    ['maxLogEntries', 8193],
    ['maxLogEntries', '1024'],
    ['maxRecordBytes', 511],
    ['maxRecordBytes', null],
    ['maxBatchSize', 129],
    ['maxBatchSize', 1.0],
    ['maxBatchBytes', 4194305],
    ['maxBatchBytes', false],
    ['maxRecoveryHorizonMilliseconds', 4503599627370496],
    ['maxRecoveryHorizonMilliseconds', '1000'],
    ['unknownField', 1],
]);

test('missing serialized resource option is rejected rather than defaulted', function (): void {
    $fields = (new RedisBackendOptions())->__serialize();
    unset($fields['maxBatchBytes']);
    expect(fn () => unserialize(redisConfigWire(RedisBackendOptions::class, $fields)))
        ->toThrow(InvalidArgumentException::class);
});

test('an indeterminate custom executor failure is only indeterminate for a mutation', function (): void {
    $failure = new \Componenta\Redis\Exception\RedisIndeterminateException('Unknown command result.');
    $executor = new class($failure) implements RedisScriptExecutorInterface {
        public function __construct(private readonly \Componenta\Redis\Exception\RedisIndeterminateException $failure) {}
        public function executeScript(\Componenta\Redis\RedisScript $script, array $keys, array $arguments, \Componenta\Redis\RedisOperationEffect $effect): array
        {
            throw $this->failure;
        }
    };
    $backend = new RedisBackend($executor);
    $key = BucketKey::from('api', 'x');
    $policy = new FixedWindowPolicy(3, 1000);
    expect(fn () => $backend->consume($key, $policy, 1))->toThrow(IndeterminateOperationException::class);
    expect(fn () => $backend->reset($key, $policy))->toThrow(IndeterminateOperationException::class);
    try {
        $backend->inspect($key, $policy);
        throw new RuntimeException('Expected known inspection failure.');
    } catch (BackendFailureException $e) {
        expect($e->getPrevious())->toBe($failure);
    }
});


test('aggregate log work budget is bounded and round-trips as an explicit option', function (): void {
    $options = new RedisBackendOptions(maxLogEntries: 8192, maxBatchLogEntries: 8192);
    expect(unserialize(serialize($options)))->toEqual($options);
    foreach ([
        ['maxBatchLogEntries' => 0, 'maxLogEntries' => 1],
        ['maxBatchLogEntries' => 8193],
        ['maxBatchLogEntries' => 1023],
        ['maxLogEntries' => 8192], // default aggregate limit is deliberately lower
    ] as $invalid) {
        expect(fn () => new RedisBackendOptions(...$invalid))->toThrow(InvalidArgumentException::class);
    }
    $fields = $options->__serialize();
    foreach ([0, 8191, 8193, '8192', null] as $invalid) {
        expect(fn () => unserialize(redisConfigWire(RedisBackendOptions::class, array_replace($fields, ['maxBatchLogEntries' => $invalid]))))
            ->toThrow(InvalidArgumentException::class);
    }
    unset($fields['maxBatchLogEntries']);
    expect(fn () => unserialize(redisConfigWire(RedisBackendOptions::class, $fields)))
        ->toThrow(InvalidArgumentException::class);
});


test('equivalent IPv6 endpoint spellings have a canonical socket identity', function (string $endpoint, string $expected): void {
    $executor = new RedisSocketExecutor($endpoint);
    expect($executor->__debugInfo()['seed'])->toBe($expected);
})->with([
    ['[0:0:0:0:0:0:0:1]:6379', '[::1]:6379'],
    ['::1:6379', '[::1]:6379'],
    ['[2001:0DB8:0:0:0:0:0:1]:6379', '[2001:db8::1]:6379'],
    ['[::ffff:192.0.2.1]:6379', '[::ffff:192.0.2.1]:6379'],
    ['127.0.0.1:6379', '127.0.0.1:6379'],
    ['redis.internal:6379', 'redis.internal:6379'],
]);


test('accepted counter snapshots must include a complete following window', function (): void {
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor);
    $key = BucketKey::from('api', 'counter');
    $policy = new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(3, 1000);
    // This could describe previous-window usage at inspection, but it
    // cannot describe the immediate result of a successful new debit.
    $executor->reply = ['ok', '1', '0', '2', '1000'];
    expect(fn () => $backend->consume($key, $policy, 1))->toThrow(IndeterminateOperationException::class);
    $executor->reply = ['ok', '2', '1000'];
    expect($backend->inspect($key, $policy)->resetAfterMilliseconds)->toBe(1000);
    foreach ([1001, 2000] as $valid) {
        $executor->reply = ['ok', '1', '0', '2', (string) $valid];
        expect($backend->consume($key, $policy, 1)->snapshot->resetAfterMilliseconds)->toBe($valid);
    }
});

test('continuous snapshots and retry bounds match an exhaustive reachable-credit oracle', function (bool $gcra, int $capacity, int $period, int $rate): void {
    $policy = $gcra
        ? new \Componenta\RateLimiter\Policy\GcraPolicy($capacity, $rate, $period)
        : new \Componenta\RateLimiter\Policy\TokenBucketPolicy($capacity, $rate, $period);
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor);
    $key = BucketKey::from('api', 'continuous-wire');
    $maximum = $capacity * $period;
    $possibleSnapshots = [];
    $possibleAccepted = [];
    $possibleDenied = [];
    $horizon = 0;

    // Explore the finite state graph from a full bucket using one refill
    // tick and every affordable integer debit as the only transitions.
    // In particular, do not assume that every scaled credit is reachable.
    $queue = [$maximum];
    $seen = [$maximum => true];
    $observe = static function (int $credit) use ($period, $maximum, $rate): array {
        $ticks = 0;
        $future = $credit;
        while ($future < $maximum) {
            $future = min($maximum, $future + $rate);
            ++$ticks;
        }
        return [intdiv($credit, $period), $ticks];
    };

    for ($i = 0; $i < count($queue); ++$i) {
        $credit = $queue[$i];
        [$remaining, $reset] = $observe($credit);
        $possibleSnapshots["$remaining:$reset"] = true;
        $horizon = max($horizon, $reset);
        $next = [min($maximum, $credit + $rate)];
        for ($cost = 1; $cost <= $capacity; ++$cost) {
            $debit = $cost * $period;
            if ($credit >= $debit) {
                $after = $credit - $debit;
                [$afterRemaining, $afterReset] = $observe($after);
                $possibleAccepted["$cost:$afterRemaining:$afterReset"] = true;
                $next[] = $after;
            } else {
                $ticks = 0;
                $future = $credit;
                while ($future < $debit) {
                    $future = min($maximum, $future + $rate);
                    ++$ticks;
                }
                $possibleDenied["$cost:$remaining:$reset:$ticks"] = true;
            }
        }
        foreach ($next as $candidate) {
            if (!isset($seen[$candidate])) {
                $seen[$candidate] = true;
                $queue[] = $candidate;
            }
        }
    }

    for ($remaining = 0; $remaining <= $capacity; ++$remaining) {
        for ($reset = 0; $reset <= $horizon + 1; ++$reset) {
            $executor->reply = ['ok', (string) $remaining, (string) $reset];
            $valid = isset($possibleSnapshots["$remaining:$reset"]);
            if ($valid) {
                $snapshot = $backend->inspect($key, $policy);
                expect([$snapshot->remaining, $snapshot->resetAfterMilliseconds])->toBe([$remaining, $reset]);
            } else {
                expect(fn () => $backend->inspect($key, $policy))->toThrow(BackendFailureException::class);
            }
            for ($cost = 1; $cost <= $capacity; ++$cost) {
                $executor->reply = ['ok', '1', '0', (string) $remaining, (string) $reset];
                if (isset($possibleAccepted["$cost:$remaining:$reset"])) {
                    expect($backend->consume($key, $policy, $cost)->accepted)->toBeTrue();
                } else {
                    expect(fn () => $backend->consume($key, $policy, $cost))->toThrow(IndeterminateOperationException::class);
                }
                for ($retry = 1; $retry <= $horizon + 1; ++$retry) {
                    $executor->reply = ['ok', '0', (string) $retry, (string) $remaining, (string) $reset];
                    if (isset($possibleDenied["$cost:$remaining:$reset:$retry"])) {
                        $decision = $backend->consume($key, $policy, $cost);
                        expect([$decision->accepted, $decision->retryAfterMilliseconds])->toBe([false, $retry]);
                    } else {
                        expect(fn () => $backend->consume($key, $policy, $cost))->toThrow(IndeterminateOperationException::class);
                    }
                }
            }
        }
    }
})->with([
    [false, 3, 5, 2], [true, 3, 5, 2],
    [false, 3, 2, 7], [true, 3, 2, 7],
    [false, 4, 6, 4], [true, 4, 6, 4], // Non-coprime refill and period.
    [false, 1, 7, 3], [true, 1, 7, 3], // Capacity one.
    [false, 5, 1, 2], [true, 5, 1, 2], // Single scaled unit.
    [false, 3, 5, 14], [true, 3, 5, 14], // Nearly full refill in one tick.
    [false, 3, 5, 15], [true, 3, 5, 15], // Full refill in one tick.
    [false, 3, 5, 16], [true, 3, 5, 16], // Refill saturates capacity.
    [false, 2, 5, 1], [true, 2, 5, 1], // Smallest refill rate.
]);

test('continuous wire debt products remain exact at the binary64 policy ceiling', function (): void {
    $m = 4503599627370495;
    $policy = new \Componenta\RateLimiter\Policy\TokenBucketPolicy($m, $m - 1, 1);
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor);
    $key = BucketKey::from('api', 'continuous-boundary');
    // reset*rate can exceed the Lua integer bound; PHP int64 can
    // represent it and intersect it with the original bounded debt.
    $executor->reply = ['ok', '1', '0', '0', '2'];
    expect($backend->consume($key, $policy, $m)->snapshot->remaining)->toBe(0);
    $executor->reply = ['ok', '0', '1', '0', '2'];
    expect($backend->consume($key, $policy, 1)->retryAfterMilliseconds)->toBe(1);
    $executor->reply = ['ok', '0', '2', '0', '2'];
    expect(fn () => $backend->consume($key, $policy, 1))->toThrow(IndeterminateOperationException::class);
});

test('mixed denied batches combine possible retry intervals instead of whole-reset deadlines', function (): void {
    $executor = new RecordingExecutor();
    $backend = new RedisAtomicBackend($executor);
    $a = RateLimitCharge::from('api','a',new FixedWindowPolicy(3,1000),2);
    $b = RateLimitCharge::from('api','b',new \Componenta\RateLimiter\Policy\TokenBucketPolicy(3,2,5),1);
    $batch = new RateLimitBatch($a,$b);
    // A fixed denial has retry 2. B reports zero whole remaining units
    // and reset 8: the only feasible debt is 15, with retry 3 for cost 1.
    foreach ([1,2,4,8] as $bad) {
        $executor->reply = ['ok','0',(string)$bad,'1','2','0','8'];
        expect(fn () => $backend->consumeMany($batch))->toThrow(IndeterminateOperationException::class);
    }
    $executor->reply = ['ok','0','3','1','2','0','8'];
    expect($backend->consumeMany($batch)->retryAfterMilliseconds)->toBe(3);

    // Non-denying members must never increase the aggregate retry bound.
    $executor->reply = ['ok','0','2','1','2','2','3'];
    expect($backend->consumeMany($batch)->retryAfterMilliseconds)->toBe(2);
});


/** Independent bit-at-a-time reference, deliberately not the bytewise implementation. */
function referenceRedisClusterSlot(string $key): int
{
    $open = strpos($key, '{');
    if ($open !== false) {
        $close = strpos($key, '}', $open + 1);
        if ($close !== false && $close > $open + 1) {
            $key = substr($key, $open + 1, $close - $open - 1);
        }
    }
    $crc = 0;
    for ($i = 0; $i < strlen($key); ++$i) {
        $crc ^= ord($key[$i]) << 8;
        for ($bit = 0; $bit < 8; ++$bit) {
            $crc = (($crc << 1) ^ (($crc & 0x8000) !== 0 ? 0x1021 : 0)) & 0xffff;
        }
    }
    return $crc % 16384;
}

test('bytewise slot calculation matches the polynomial reference for every two-byte key and binary hash tags', function (): void {
    // Includes every two-byte value, including embedded NUL and non-UTF8.
    for ($i = 0; $i < 65536; ++$i) {
        $key = pack('n', $i);
        if (RedisHashSlot::of($key) !== referenceRedisClusterSlot($key)) {
            throw new RuntimeException('Slot mismatch for key ' . bin2hex($key));
        }
    }

    $keys = ['', '{', '}', '{}', '{}{later}', '{tag}{second}', '{{tag}}',
        'prefix{tag', 'prefix}suffix{tag}', "prefix{\0\xff}suffix", "prefix\0\xff",
        '{x}{', '{x}{y}', 'x{{}y}z'];
    $random = new Random\Randomizer(new Random\Engine\Mt19937(617786));
    for ($i = 0; $i < 1024; ++$i) {
        $binary = $random->getBytes($random->getInt(1, 512));
        $keys[] = match ($i % 3) {
            0 => $binary,
            1 => 'prefix{' . $binary . '}suffix',
            2 => '{}{' . $binary . '}',
        };
    }
    foreach ($keys as $key) {
        expect(RedisHashSlot::of($key))->toBe(referenceRedisClusterSlot($key));
    }
    // Redis hashes the whole key when the first brace pair is empty.
    expect(RedisHashSlot::of('{}{later}'))->toBe(referenceRedisClusterSlot('{}{later}'));
    expect(RedisHashSlot::of('{x}{y}'))->toBe(RedisHashSlot::of('x'));
});


test('numeric aliases cannot enter the Redis endpoint allowlist as DNS identities', function (string $host): void {
    expect(fn () => new RedisSocketExecutor($host . ':6379'))->toThrow(InvalidArgumentException::class);
    expect(fn () => new RedisSocketExecutor(cluster: true, clusterNodes: [$host . ':6380']))
        ->toThrow(InvalidArgumentException::class);
})->with([
    '127.1', '127.0.1', '127.000.0.1', '127.0.0.01',
    '2130706433', '0x7f000001', '0X7F000001', '017700000001',
    '0x7f.0.0.1', '0177.1', '127.0.0.1.', '127.1.',
    'redis..example', '-redis.example', 'redis-.example', '.',
    'redis-.', 'redis.example-.', '9--.',
    "127.0.0.1\0junk", "redis\0.example", "redis\n.example", 'redis/example',
    str_repeat('a',64) . '.example',
]);

test('valid literal and DNS hosts retain their exact configured identity', function (string $host): void {
    $executor = new RedisSocketExecutor($host . ':6379');
    expect($executor->__debugInfo()['seed'])->toBe($host . ':6379');
})->with([
    '127.0.0.1', '192.0.2.1', 'redis', 'redis-2', 'Redis.Example',
    '123.example', '0x7f.example', 'redis.example.', str_repeat('a',63) . '.example',
]);


test('maximum DNS presentation length includes an optional root dot without weakening label limits', function (): void {
    $maximum = implode('.', [str_repeat('a',63), str_repeat('b',63), str_repeat('c',63), str_repeat('d',61)]);
    expect(strlen($maximum))->toBe(253);
    foreach ([$maximum, $maximum . '.'] as $name) {
        expect((new RedisSocketExecutor($name . ':6379'))->__debugInfo()['seed'])->toBe($name . ':6379');
    }
    foreach ([$maximum . 'd', $maximum . 'd.', $maximum . '..', str_repeat('x',64) . '.example'] as $name) {
        expect(fn () => new RedisSocketExecutor($name . ':6379'))->toThrow(InvalidArgumentException::class);
    }
});


test('full capacity denial always waits for complete recovery in both sliding-window algorithms', function (): void {
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor);
    $key = BucketKey::from('api','full-cost');
    foreach ([
        [new SlidingWindowLogPolicy(4,100),100],
        [new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(4,100),100],
        [new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(4,100),180],
    ] as [$policy,$reset]) {
        foreach ([1,$reset-1] as $tooEarly) {
            $executor->reply=['ok','0',(string)$tooEarly,'0',(string)$reset];
            expect(fn()=> $backend->consume($key,$policy,4))->toThrow(IndeterminateOperationException::class);
        }
        $executor->reply=['ok','0',(string)$reset,'0',(string)$reset];
        expect($backend->consume($key,$policy,4)->retryAfterMilliseconds)->toBe($reset);
    }
});

test('previous-window-only counter snapshots and retry bounds agree with an independent finite-state simulation', function (int $capacity,int $window): void {
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor);
    $key = BucketKey::from('api','counter-wire-oracle');
    $policy = new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy($capacity,$window);
    $snapshots = [];
    $delays = [];

    // Simulate each potential previous-window count at every remaining
    // tick. Determine eligible whole-unit costs by counting available
    // scaled credits one candidate at a time, rather than solving the
    // production interval or retry equations.
    for ($previous=1;$previous<=$capacity;++$previous) {
        for ($boundary=1;$boundary<=$window;++$boundary) {
            $remaining=0;
            $firstEligible=[];
            for ($delay=0;$delay<=$boundary;++$delay) {
                $usage=$previous*($boundary-$delay);
                for ($candidate=0;$candidate<=$capacity;++$candidate) {
                    if ($usage+$candidate*$window<=$capacity*$window) {
                        if ($delay===0) {
                            $remaining=$candidate;
                        }
                        $firstEligible[$candidate]??=$delay;
                    }
                }
            }
            $snapshots["$remaining:$boundary"]=true;
            for ($cost=$remaining+1;$cost<=$capacity;++$cost) {
                $delays["$remaining:$boundary:$cost"][]=$firstEligible[$cost];
            }
        }
    }

    for ($remaining=0;$remaining<$capacity;++$remaining) {
        for ($boundary=1;$boundary<=$window;++$boundary) {
            $executor->reply=['ok',(string)$remaining,(string)$boundary];
            if (!isset($snapshots["$remaining:$boundary"])) {
                expect(fn()=> $backend->inspect($key,$policy))->toThrow(BackendFailureException::class);
                $executor->reply=['ok','0','1',(string)$remaining,(string)$boundary];
                expect(fn()=> $backend->consume($key,$policy,$capacity))->toThrow(IndeterminateOperationException::class);
                continue;
            }
            $snapshot=$backend->inspect($key,$policy);
            expect([$snapshot->remaining,$snapshot->resetAfterMilliseconds])->toBe([$remaining,$boundary]);

            for ($cost=$remaining+1;$cost<=$capacity;++$cost) {
                $possible=$delays["$remaining:$boundary:$cost"];
                $minimum=min($possible);
                $maximum=max($possible);
                for ($retry=1;$retry<=$boundary;++$retry) {
                    $executor->reply=['ok','0',(string)$retry,(string)$remaining,(string)$boundary];
                    if ($retry>=$minimum && $retry<=$maximum) {
                        expect($backend->consume($key,$policy,$cost)->retryAfterMilliseconds)->toBe($retry);
                    } else {
                        expect(fn()=> $backend->consume($key,$policy,$cost))->toThrow(IndeterminateOperationException::class);
                    }
                }
            }
        }
    }
})->with([[2,1],[5,7],[8,3],[3,11]]);

test('previous-window counter arithmetic is exact for large valid scaled capacities', function (): void {
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor,options:new RedisBackendOptions(maxRecoveryHorizonMilliseconds:4503599627370495));
    $key = BucketKey::from('api','counter-wire-maximum');
    // A previous-window observation also requires now >= window,
    // with now+2*window <= M. Use a large but reachable phase.
    $window=1000000000000000;
    $boundary=intdiv($window,2)+1;
    $policy=new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(2,$window);

    $executor->reply=['ok','0','1'];
    expect(fn()=> $backend->inspect($key,$policy))->toThrow(BackendFailureException::class);

    // Previous count two contributes W+2 scaled units. One whole unit
    // becomes eligible after exactly one millisecond, not two.
    $executor->reply=['ok','0','1','0',(string)$boundary];
    expect($backend->consume($key,$policy,1)->retryAfterMilliseconds)->toBe(1);
    $executor->reply=['ok','0','2','0',(string)$boundary];
    expect(fn()=> $backend->consume($key,$policy,1))->toThrow(IndeterminateOperationException::class);

    $executor->reply=['ok','0',(string)$boundary,'0',(string)$boundary];
    expect($backend->consume($key,$policy,2)->retryAfterMilliseconds)->toBe($boundary);
});

test('mixed denied batches honor full-capacity and previous-window retry bounds in original order', function (): void {
    $executor=new RecordingExecutor();
    $backend=new RedisAtomicBackend($executor);
    $log=RateLimitCharge::from('api','log',new SlidingWindowLogPolicy(4,100),4);
    $counter=RateLimitCharge::from('api','counter',new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(4,100),3);
    // Previous-only counter with b=80 and remaining=1 admits p=3:
    // 240 scaled units are used, so 140 must decay before cost 3 fits.
    // Retry ceil(140/3)=47. The log requires its complete reset of 60.
    $batch=new RateLimitBatch($counter,$log);
    foreach ([46,47,59,61,80] as $retry) {
        $executor->reply=['ok','0',(string)$retry,'1','80','1','60'];
        expect(fn()=> $backend->consumeMany($batch))->toThrow(IndeterminateOperationException::class);
    }
    $executor->reply=['ok','0','60','1','80','1','60'];
    expect($backend->consumeMany($batch)->retryAfterMilliseconds)->toBe(60);
    $executor->reply=['ok','0','60','1','60','1','80'];
    expect($backend->consumeMany(new RateLimitBatch($log,$counter))->retryAfterMilliseconds)->toBe(60);
});


test('a first fixed-window debit must start a full window even in an atomic batch', function (): void {
    $executor = new RecordingExecutor();
    $backend = new RedisAtomicBackend($executor);
    $policy = new FixedWindowPolicy(10, 100);
    $charge = RateLimitCharge::from('api', 'fixed-first', $policy, 3);
    $other = RateLimitCharge::from('api', 'fixed-other', new FixedWindowPolicy(5, 200), 2);

    foreach ([1, 50, 99] as $reset) {
        $executor->reply = ['ok', '1', '0', '7', (string) $reset];
        expect(fn () => $backend->consume($charge->key, $policy, 3))->toThrow(IndeterminateOperationException::class);
        $executor->reply = ['ok', '1', '0', '3', '200', '7', (string) $reset];
        expect(fn () => $backend->consumeMany(new RateLimitBatch($other, $charge)))->toThrow(IndeterminateOperationException::class);
    }

    $executor->reply = ['ok', '1', '0', '7', '100'];
    expect($backend->consume($charge->key, $policy, 3)->snapshot->resetAfterMilliseconds)->toBe(100);
    // Previous usage permits a shorter window; do not reject real debits.
    $executor->reply = ['ok', '1', '0', '6', '50'];
    expect($backend->consume($charge->key, $policy, 3)->snapshot->resetAfterMilliseconds)->toBe(50);
    $executor->reply = ['ok', '1', '0', '3', '200', '6', '50'];
    $result = $backend->consumeMany(new RateLimitBatch($other, $charge));
    expect($result->accepted)->toBeTrue()
        ->and($result->snapshots[1]->resetAfterMilliseconds)->toBe(50);

    // Inspection and denial do not imply that the current call started a window.
    $executor->reply = ['ok', '7', '50'];
    expect($backend->inspect($charge->key, $policy)->resetAfterMilliseconds)->toBe(50);
    $executor->reply = ['ok', '0', '50', '7', '50'];
    expect($backend->consume($charge->key, $policy, 8)->retryAfterMilliseconds)->toBe(50);
});


test('current-window counter retry intervals reject impossible delays and preserve feasible ones', function (int $capacity, int $window, int $boundary, int $remaining, int $cost, int $lower, int $upper): void {
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor);
    $policy = new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy($capacity, $window);
    $key = BucketKey::from('api', 'current-counter');
    $reset = $window + $boundary;
    for ($retry = 1; $retry <= $reset; ++$retry) {
        $executor->reply = ['ok', '0', (string) $retry, (string) $remaining, (string) $reset];
        if ($retry < $lower || $retry > $upper) {
            expect(fn () => $backend->consume($key, $policy, $cost))->toThrow(IndeterminateOperationException::class);
        } else {
            expect($backend->consume($key, $policy, $cost)->retryAfterMilliseconds)->toBe($retry);
        }
    }
})->with([
    [10, 100, 100, 0, 1, 12, 110],
    [4, 10, 2, 0, 2, 6, 7],
    [4, 10, 4, 0, 1, 1, 7],
    [8, 12, 8, 2, 5, 4, 14], // Lower bound is deliberately conservative; actual minimum is 5.
    [5, 7, 3, 1, 3, 2, 7],
    [4, 10, 2, 0, 3, 9, 10],
    [4, 10, 1, 3, 4, 11, 11],
]);

test('current-window counter bounds preserve every denial generated by an independent tick oracle', function (int $capacity, int $window): void {
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor);
    $policy = new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy($capacity, $window);
    $key = BucketKey::from('api', 'current-counter-oracle');
    $delays = [];
    // Enumerate hidden counters and simulate each millisecond until eligibility.
    // No production division or retry-bound formula is used by this oracle.
    for ($boundary = 1; $boundary <= $window; ++$boundary) {
        for ($current = 1; $current <= $capacity; ++$current) {
            for ($previous = 0; $previous <= $capacity; ++$previous) {
                $usage = $current * $window + $previous * $boundary;
                if ($usage > $capacity * $window) {
                    continue;
                }
                $remaining = intdiv($capacity * $window - $usage, $window);
                for ($cost = $remaining + 1; $cost <= $capacity; ++$cost) {
                    for ($delay = 1; $delay <= $boundary + $window; ++$delay) {
                        $usageAtDelay = $delay <= $boundary
                            ? $current * $window + $previous * ($boundary - $delay)
                            : $current * ($boundary + $window - $delay);
                        if ($usageAtDelay + $cost * $window <= $capacity * $window) {
                            $delays["$boundary:$remaining:$cost"][$delay] = $delay;
                            break;
                        }
                    }
                }
            }
        }
    }

    foreach ($delays as $state => $possible) {
        [$boundary, $remaining, $cost] = array_map('intval', explode(':', $state));
        $reset = $boundary + $window;
        foreach ($possible as $delay) {
            $executor->reply = ['ok', '0', (string) $delay, (string) $remaining, (string) $reset];
            expect($backend->consume($key, $policy, $cost)->retryAfterMilliseconds)->toBe($delay);
        }
        $latest = max($possible);
        if ($latest < $reset) {
            $executor->reply = ['ok', '0', (string) ($latest + 1), (string) $remaining, (string) $reset];
            expect(fn () => $backend->consume($key, $policy, $cost))->toThrow(IndeterminateOperationException::class);
        }
        if ($boundary === $window && min($possible) > 1) {
            $executor->reply = ['ok', '0', (string) (min($possible) - 1), (string) $remaining, (string) $reset];
            expect(fn () => $backend->consume($key, $policy, $cost))->toThrow(IndeterminateOperationException::class);
        }
    }
})->with([[2, 1], [4, 10], [5, 7], [8, 3]]);

test('current-window retry bounds retain integer precision at the scaled capacity ceiling', function (): void {
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor, options: new RedisBackendOptions(maxRecoveryHorizonMilliseconds: 4503599627370495));
    $key = BucketKey::from('api', 'current-counter-maximum');
    $window = 2000000000000000;
    $policy = new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(2, $window);
    foreach ([$window - 1, $window, $window + intdiv($window, 2), $window + intdiv($window, 2) + 1] as $i => $delay) {
        $executor->reply = ['ok', '0', (string) $delay, '0', (string) (2 * $window)];
        if ($i === 0 || $i === 3) {
            expect(fn () => $backend->consume($key, $policy, 1))->toThrow(IndeterminateOperationException::class);
        } else {
            expect($backend->consume($key, $policy, 1)->retryAfterMilliseconds)->toBe($delay);
        }
    }
});

test('composite retry bounds include current-window counters and other denying buckets', function (): void {
    $executor = new RecordingExecutor();
    $backend = new RedisAtomicBackend($executor);
    $counter = RateLimitCharge::from('api', 'current-counter', new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(10, 100));
    $fixed = RateLimitCharge::from('api', 'fixed', new FixedWindowPolicy(4, 100));
    $batch = new RateLimitBatch($counter, $fixed);
    foreach ([69, 70, 110, 111] as $delay) {
        $executor->reply = ['ok', '0', (string) $delay, '0', '200', '0', '70'];
        if ($delay < 70 || $delay > 110) {
            expect(fn () => $backend->consumeMany($batch))->toThrow(IndeterminateOperationException::class);
        } else {
            expect($backend->consumeMany($batch)->retryAfterMilliseconds)->toBe($delay);
        }
    }
});


test('accepted counter snapshots with equal windows must agree on their boundary', function (int $aReset, int $bReset, bool $valid): void {
    $executor = new RecordingExecutor();
    $backend = new RedisAtomicBackend($executor);
    $a = RateLimitCharge::from('api', 'aligned-a', new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(4, 100));
    $b = RateLimitCharge::from('api', 'aligned-b', new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(5, 100), 2);

    foreach ([
        [new RateLimitBatch($a, $b), ['ok', '1', '0', '3', (string) $aReset, '3', (string) $bReset]],
        [new RateLimitBatch($b, $a), ['ok', '1', '0', '3', (string) $bReset, '3', (string) $aReset]],
    ] as [$batch, $reply]) {
        $executor->reply = $reply;
        if ($valid) {
            $result = $backend->consumeMany($batch);
            expect($result->accepted)->toBeTrue()
                ->and(array_map(static fn ($s) => (string) $s->resetAfterMilliseconds, $result->snapshots))
                ->toBe([$reply[4], $reply[6]]);
        } else {
            expect(fn () => $backend->consumeMany($batch))->toThrow(IndeterminateOperationException::class);
        }
    }
})->with([
    [101, 101, true], [180, 180, true], [200, 200, true],
    [180, 179, false], [101, 102, false], [200, 199, false],
]);

test('denied counter snapshots compare both current and previous windows without assigning a phase to empty counters', function (int $aReset, int $bRemaining, int $bReset, int $bWindow, bool $valid): void {
    $executor = new RecordingExecutor();
    $backend = new RedisAtomicBackend($executor);
    $a = RateLimitCharge::from('api', 'denied-aligned-a', new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(4, 100), 4);
    $b = RateLimitCharge::from('api', 'denied-aligned-b', new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(5, $bWindow), 2);

    foreach ([
        [new RateLimitBatch($a, $b), ['ok', '0', (string) $aReset, '2', (string) $aReset, (string) $bRemaining, (string) $bReset]],
        [new RateLimitBatch($b, $a), ['ok', '0', (string) $aReset, (string) $bRemaining, (string) $bReset, '2', (string) $aReset]],
    ] as [$batch, $reply]) {
        $executor->reply = $reply;
        if ($valid) {
            $result = $backend->consumeMany($batch);
            expect($result->accepted)->toBeFalse()
                ->and($result->retryAfterMilliseconds)->toBe($aReset);
        } else {
            expect(fn () => $backend->consumeMany($batch))->toThrow(IndeterminateOperationException::class);
        }
    }
})->with([
    [80, 3, 180, 100, true],  // Previous vs current usage.
    [80, 3, 179, 100, false],
    [180, 3, 80, 100, true],  // Current vs previous usage.
    [180, 3, 79, 100, false],
    [80, 3, 80, 100, true],   // Both previous-only.
    [80, 3, 79, 100, false],
    [80, 5, 0, 100, true],    // An empty bucket has no observable phase.
    [80, 3, 80, 50, true],    // Different but compatible window durations.
    [80, 3, 81, 50, false],   // Different durations, incompatible phase.
    [180, 3, 99, 60, false],
]);

test('script source preserves exact bytes and maps missing or empty resources to backend failures', function (): void {
    $path = tempnam(sys_get_temp_dir(), 'rl-lua-');
    if ($path === false) {
        throw new RuntimeException('Cannot create script fixture.');
    }
    try {
        expect(fn () => \Componenta\RateLimiter\Redis\Internal\ScriptSource::load($path))
            ->toThrow(BackendFailureException::class);
        $source = "#!lua\nreturn {'ok'}\n";
        file_put_contents($path, $source);
        expect(\Componenta\RateLimiter\Redis\Internal\ScriptSource::load($path))->toBe($source);
        unlink($path);
        // Observe the deliberately suppressed diagnostic ourselves rather
        // than letting PHPUnit register it as an unexpected test warning.
        $suppressed = [];
        set_error_handler(static function (int $severity) use (&$suppressed): bool {
            $suppressed[] = (error_reporting() & $severity) === 0;
            return true;
        });
        try {
            expect(fn () => \Componenta\RateLimiter\Redis\Internal\ScriptSource::load($path))
                ->toThrow(BackendFailureException::class);
            expect($suppressed)->toBe([true]);
        } finally {
            restore_error_handler();
        }

        // PHP still calls a custom handler for suppressed warnings. Preserve
        // the domain exception even when that handler throws unconditionally.
        set_error_handler(static function (int $severity, string $message, string $file, int $line): never {
            throw new ErrorException($message, 0, $severity, $file, $line);
        });
        try {
            \Componenta\RateLimiter\Redis\Internal\ScriptSource::load($path);
            throw new LogicException('Missing resource was accepted.');
        } catch (BackendFailureException $e) {
            expect($e->getPrevious())->toBeInstanceOf(ErrorException::class);
        } finally {
            restore_error_handler();
        }
    } finally {
        if (is_file($path)) {
            unlink($path);
        }
    }
});


test('oversized transport lists are rejected before allocating another list', function (): void {
    $executor = new RedisSocketExecutor('127.0.0.1:1');
    $large = array_fill(0, 131_073, 'arg');
    $reject = static function (array $keys, array $arguments) use ($executor): int {
        $baseline = memory_get_usage(false);
        memory_reset_peak_usage();
        try {
            executeFixtureScript($executor, 'return {}', $keys, $arguments, true);
            throw new RuntimeException('Oversized argument list was not rejected.');
        } catch (InvalidArgumentException) {
            return memory_get_peak_usage(false) - $baseline;
        }
    };
    // Warm both rejection paths before measuring transient allocations.
    $reject($large, []);
    $reject(['key'], $large);
    expect($reject($large, []))->toBeLessThan(256 * 1024);
    expect($reject(['key'], $large))->toBeLessThan(256 * 1024);
});


test('common cluster slot accepts exact shared materials and true collisions while rejecting every mismatched member', function (): void {
    // All two-byte binary keys partition into the actual CRC16 slots.
    // Distinct raw keys in each partition are accepted; equality of tags
    // must not become a necessary condition for same-slot operations.
    $groups = [];
    for ($i = 0; $i < 65536; ++$i) {
        $key = pack('n', $i);
        $groups[referenceRedisClusterSlot($key)][] = $key;
    }
    foreach ($groups as $slot => $keys) {
        if (RedisHashSlot::common(...$keys) !== $slot || RedisHashSlot::common(...array_reverse($keys)) !== $slot) {
            throw new RuntimeException('Rejected a true Redis hash-slot collision.');
        }
    }

    $oracle = static function (array $keys): ?int {
        $slot = referenceRedisClusterSlot($keys[0]);
        foreach ($keys as $key) {
            if (referenceRedisClusterSlot($key) !== $slot) {
                return null;
            }
        }
        return $slot;
    };
    $random = new Random\Randomizer(new Random\Engine\Mt19937(70621));
    foreach ([1, 4, 32, 128] as $length) {
        foreach ([1, 8, 32, 128] as $size) {
            $tag = str_repeat('a', $length);
            $keys = array_map(static fn (int $i): string => 'p:{' . $tag . '}:' . $i, range(1, $size));
            expect(RedisHashSlot::common(...$keys))->toBe($oracle($keys));
            foreach ([0, intdiv($size, 2), $size - 1] as $position) {
                $changed = $keys;
                $changed[$position] = '{foreign}:' . $position;
                expect(RedisHashSlot::common(...$changed))->toBe($oracle($changed));
            }
        }
    }
    // A bare key and a tagged key can have the same material. Only the
    // first pair matters: empty braces do not permit later-tag selection.
    foreach ([
        ['tag', '{tag}', 'a:{tag}:b'],
        ['{}later{tag}', '{tag}'],
        ["a:{x\0y}:b", "c:{x\0y}:d", "x\0y"],
        ['{', '}', '{{}}', '{x}{y}'],
        ['a:{0}', '0', 'b:{00}'],
        ['0', '0'],
        ['', ''],
    ] as $keys) {
        expect(RedisHashSlot::common(...$keys))->toBe($oracle($keys));
    }
    for ($i = 0; $i < 2000; ++$i) {
        $tag = $random->getBytes($random->getInt(1, 128));
        $keys = [];
        for ($j = 0, $size = $random->getInt(1, 16); $j < $size; ++$j) {
            $prefix = $random->getBytes($random->getInt(1, 16));
            $keys[] = match ($i % 5) {
                0 => 'p:{' . $tag . '}:' . $prefix,
                1 => '{}' . $prefix . '{' . $tag . '}',
                2 => $prefix,
                3 => '{' . $tag . '}',
                default => $j % 2 === 0 ? 'x{' . $tag . '}' : $tag,
            };
        }
        if (RedisHashSlot::common(...$keys) !== $oracle($keys)) {
            throw new RuntimeException('Common slot diverged from the polynomial reference.');
        }
    }
    expect(true)->toBeTrue();
});


test('different aligned counter durations must expose compatible phases for both accepted and denied batches', function (): void {
    $executor = new RecordingExecutor();
    $backend = new RedisAtomicBackend($executor);
    $a = RateLimitCharge::from('phase', 'a', new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(4, 100));
    $b = RateLimitCharge::from('phase', 'b', new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(4, 60));
    $c = RateLimitCharge::from('phase', 'c', new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(4, 7));
    // The genuine common instant 20 has boundaries 80, 40 and 1.
    foreach ([true, false] as $accepted) {
        foreach ([40, 39, 41] as $boundary) {
            $rows = [
                [$a, $accepted ? '3' : '0', '180'],
                [$b, '3', (string) (60 + $boundary)],
                [$c, '3', '8'],
            ];
            foreach ([$rows, array_reverse($rows), [$rows[1], $rows[2], $rows[0]]] as $ordered) {
                $charges = array_column($ordered, 0);
                $executor->reply = ['ok', $accepted ? '1' : '0', $accepted ? '0' : '105'];
                foreach ($ordered as [, $remaining, $reset]) {
                    array_push($executor->reply, $remaining, $reset);
                }
                $batch = new RateLimitBatch(...$charges);
                if ($boundary === 40) {
                    expect($backend->consumeMany($batch)->accepted)->toBe($accepted);
                } else {
                    expect(fn () => $backend->consumeMany($batch))->toThrow(IndeterminateOperationException::class);
                }
            }
        }
    }
});

test('bounded counter phase intersection matches an independent finite time oracle', function (): void {
    $cases = 0;
    for ($a = 1; $a <= 9; ++$a) {
        for ($b = $a + 1; $b <= 10; ++$b) {
            for ($x = 1; $x <= $a; ++$x) {
                for ($y = 1; $y <= $b; ++$y) {
                    $bounds = [$a => $x, $b => $y];
                    foreach ([0, 1, 7, 23, 60, 101] as $maximum) {
                        $possible = false;
                        for ($now = 0; $now <= $maximum; ++$now) {
                            if ($a - $now % $a === $x && $b - $now % $b === $y) {
                                $possible = true;
                                break;
                            }
                        }
                        if (\Componenta\RateLimiter\Redis\Internal\CounterClockPhase::compatible($bounds, $maximum) !== $possible
                            || \Componenta\RateLimiter\Redis\Internal\CounterClockPhase::compatible(array_reverse($bounds, true), $maximum) !== $possible) {
                            throw new RuntimeException('Counter congruences diverged from finite time enumeration.');
                        }
                        ++$cases;
                    }
                }
            }
        }
    }
    expect($cases)->toBe(7920);
});

test('counter phase intersection remains exact when products and combined periods exceed int64', function (): void {
    $m = 4503599627370495;
    // Large coprime windows: their LCM and the intermediate modular
    // products exceed int64. Generate known solutions from exact times.
    foreach ([0, 1, 123456789012345, $m - 1, $m] as $now) {
        $bounds = [];
        foreach ([1000000007, 1000000000039, 1000000000061, 1500000000000001, 1500000000000007, 13] as $window) {
            $bounds[$window] = $window - $now % $window;
        }
        foreach ([$bounds, array_reverse($bounds, true)] as $ordered) {
            expect(\Componenta\RateLimiter\Redis\Internal\CounterClockPhase::compatible($ordered, $now))->toBeTrue();
            if ($now > 0) {
                expect(\Componenta\RateLimiter\Redis\Internal\CounterClockPhase::compatible($ordered, $now - 1))->toBeFalse();
            }
            $changed = $ordered;
            $changed[13] = $bounds[13] === 13 ? 12 : $bounds[13] + 1;
            expect(\Componenta\RateLimiter\Redis\Internal\CounterClockPhase::compatible($changed, $m))->toBeFalse();
        }
    }

    // Coprime windows have an unrestricted CRT solution, but no such
    // observation may exceed M minus the greatest requested horizon.
    $executor = new RecordingExecutor();
    $backend = new RedisAtomicBackend($executor, options: new RedisBackendOptions(maxRecoveryHorizonMilliseconds: $m));
    $a = RateLimitCharge::from('phase', 'large-a', new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(1, 1000000000039));
    $b = RateLimitCharge::from('phase', 'large-b', new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(1, 1000000000061));
    $bound = $m - 2 * $b->policy->windowMilliseconds;
    foreach ([$bound, $bound + 1] as $now) {
        $reply = ['ok', '1', '0'];
        foreach ([$a, $b] as $charge) {
            $w = $charge->policy->windowMilliseconds;
            array_push($reply, '0', (string) (2 * $w - $now % $w));
        }
        $executor->reply = $reply;
        if ($now === $bound) {
            expect($backend->consumeMany(new RateLimitBatch($a, $b))->accepted)->toBeTrue();
        } else {
            expect(fn () => $backend->consumeMany(new RateLimitBatch($a, $b)))->toThrow(IndeterminateOperationException::class);
        }
    }
});


test('a single nonempty counter must have a possible observation before the numeric time ceiling', function (): void {
    $m = 4503599627370495;
    $window = intdiv($m, 2);
    $horizon = 2 * $window;
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor, options: new RedisBackendOptions(maxRecoveryHorizonMilliseconds: $m));
    $policy = new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(1, $window);
    $key = BucketKey::from('phase-range', 'single');

    // Only now=0 and now=1 fit this policy's full recovery horizon.
    // A previous-only record is impossible at either instant.
    foreach ([$horizon, $horizon - 1, $horizon - 2, $window, 1] as $reset) {
        $valid = $reset >= $horizon - 1;
        $executor->reply = ['ok', '0', (string) $reset];
        if ($valid) {
            expect($backend->inspect($key, $policy)->resetAfterMilliseconds)->toBe($reset);
        } else {
            expect(fn () => $backend->inspect($key, $policy))->toThrow(BackendFailureException::class);
        }
        $executor->reply = ['ok', '1', '0', '0', (string) $reset];
        if ($valid) {
            expect($backend->consume($key, $policy, 1)->accepted)->toBeTrue();
        } else {
            expect(fn () => $backend->consume($key, $policy, 1))->toThrow(IndeterminateOperationException::class);
        }
        $executor->reply = ['ok', '0', (string) $reset, '0', (string) $reset];
        if ($valid) {
            expect($backend->consume($key, $policy, 1)->retryAfterMilliseconds)->toBe($reset);
        } else {
            expect(fn () => $backend->consume($key, $policy, 1))->toThrow(IndeterminateOperationException::class);
        }
    }

    // An empty bucket has no observable phase and is possible at now=0.
    $executor->reply = ['ok', '1', '0'];
    expect($backend->inspect($key, $policy)->remaining)->toBe(1);
});

test('one counter phase must also fit the greatest horizon in a mixed atomic response', function (): void {
    $m = 4503599627370495;
    $executor = new RecordingExecutor();
    $backend = new RedisAtomicBackend($executor, options: new RedisBackendOptions(maxRecoveryHorizonMilliseconds: $m));
    $a = RateLimitCharge::from('phase-range', 'counter', new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(1, 100));
    $b = RateLimitCharge::from('phase-range', 'fixed', new FixedWindowPolicy(1, $m - 20));
    foreach ([180, 179] as $reset) {
        $rows = [[$a, '0', (string) $reset], [$b, '0', (string) ($m - 20)]];
        foreach ([$rows, array_reverse($rows)] as $ordered) {
            $executor->reply = ['ok', '1', '0'];
            foreach ($ordered as [, $remaining, $delay]) {
                array_push($executor->reply, $remaining, $delay);
            }
            $batch = new RateLimitBatch(...array_column($ordered, 0));
            if ($reset === 180) {
                expect($backend->consumeMany($batch)->accepted)->toBeTrue();
            } else {
                expect(fn () => $backend->consumeMany($batch))->toThrow(IndeterminateOperationException::class);
            }
        }
    }
});

test('previous-only snapshots require a common observation after their first window', function (): void {
    $m = 4503599627370495;
    $executor = new RecordingExecutor();
    $backend = new RedisAtomicBackend($executor, options: new RedisBackendOptions(maxRecoveryHorizonMilliseconds: $m));
    $a = RateLimitCharge::from('phase-range', 'previous', new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(1, 5));
    $b = RateLimitCharge::from('phase-range', 'current', new \Componenta\RateLimiter\Policy\SlidingWindowCounterPolicy(1, 7));
    foreach ([34, 35] as $maximum) {
        $c = RateLimitCharge::from('phase-range', 'long', new FixedWindowPolicy(1, $m - $maximum));
        // Both counters imply now=0 mod 35. A previous-only counter
        // requires now>=5, so the first admissible solution is 35.
        $rows = [[$a, '0', '5'], [$b, '0', '14'], [$c, '1', '0']];
        foreach ([$rows, array_reverse($rows)] as $ordered) {
            $executor->reply = ['ok', '0', '14'];
            foreach ($ordered as [, $remaining, $reset]) {
                array_push($executor->reply, $remaining, $reset);
            }
            $batch = new RateLimitBatch(...array_column($ordered, 0));
            if ($maximum === 35) {
                expect($backend->consumeMany($batch)->retryAfterMilliseconds)->toBe(14);
            } else {
                expect(fn () => $backend->consumeMany($batch))->toThrow(IndeterminateOperationException::class);
            }
        }
    }
});

test('bounded phase intersection with lower limits agrees with direct enumeration', function (): void {
    $cases = 0;
    for ($a = 1; $a <= 8; ++$a) {
        for ($b = $a + 1; $b <= 9; ++$b) {
            for ($x = 1; $x <= $a; ++$x) {
                for ($y = 1; $y <= $b; ++$y) {
                    $bounds = [$a => $x, $b => $y];
                    foreach ([[0,0], [1,1], [3,2], [4,7], [9,17], [31,31], [32,60], [20,100]] as [$min,$max]) {
                        $possible = false;
                        for ($now = $min; $now <= $max; ++$now) {
                            if ($a - $now % $a === $x && $b - $now % $b === $y) {
                                $possible = true;
                                break;
                            }
                        }
                        if (\Componenta\RateLimiter\Redis\Internal\CounterClockPhase::compatible($bounds, $max, $min) !== $possible
                            || \Componenta\RateLimiter\Redis\Internal\CounterClockPhase::compatible(array_reverse($bounds, true), $max, $min) !== $possible) {
                            throw new RuntimeException('Bounded phase interval diverged from finite enumeration.');
                        }
                        ++$cases;
                    }
                }
            }
        }
    }
    expect($cases)->toBe(6960);
    $now = 4503599627370000;
    $bounds = [];
    foreach ([1000000000039, 1000000000061, 13] as $window) {
        $bounds[$window] = $window - $now % $window;
    }
    expect(\Componenta\RateLimiter\Redis\Internal\CounterClockPhase::compatible($bounds, $now, $now))->toBeTrue();
    expect(\Componenta\RateLimiter\Redis\Internal\CounterClockPhase::compatible($bounds, 4503599627370495, $now + 1))->toBeFalse();
});
