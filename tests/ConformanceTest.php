<?php

declare(strict_types=1);

require_once __DIR__ . '/Support/ScriptFixture.php';

use Componenta\RateLimiter\Backend\InMemoryBackend;
use Componenta\RateLimiter\{BucketKey, RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, GcraPolicy, SlidingWindowCounterPolicy, SlidingWindowLogPolicy, TokenBucketPolicy};
use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisBackend, RedisBackendOptions};
use Componenta\Redis\{RedisKeyspace, RedisScriptExecutorInterface};
use Componenta\Redis\Transport\RedisSocketExecutor;
use Componenta\RateLimiter\Tests\{BackendConformance, TestClock};

require_once __DIR__ . '/../vendor/componenta/rate-limiter/tests/BackendConformance.php';

require_once __DIR__ . '/Support/ControlledRedisClock.php';

test('reuses core single-bucket conformance against real Redis', function (): void {
    $count = BackendConformance::run(static function (): array {
        [$backend, $clock] = controlledFixture();
        return [$backend, static function (int $milliseconds) use ($clock): void {
            $clock->ms += $milliseconds;
        }];
    });
    expect($count)->toBeGreaterThan(50);
});

test('reuses core atomic conformance against real Redis 8.4', function (): void {
    if (getenv('REDIS_ATOMIC') !== '1') {
        test()->markTestSkipped('Requires Redis 8.4+.');
    }
    $count = BackendConformance::runAtomic(static function (): array {
        [$backend, $clock] = controlledFixture();
        return [$backend, static function (int $milliseconds) use ($clock): void {
            $clock->ms += $milliseconds;
        }];
    });
    expect($count)->toBeGreaterThan(30);
});

test('seeded differential sequence matches the PHP reference backend', function (): void {
    [$redis, $clock] = controlledFixture();
    $memory = new InMemoryBackend($clock, 100, 1024);
    $policies = [
        new FixedWindowPolicy(12, 31),
        new SlidingWindowLogPolicy(12, 41),
        new SlidingWindowCounterPolicy(12, 37),
        new TokenBucketPolicy(12, 7, 23),
        new GcraPolicy(12, 7, 23),
    ];
    $keys = array_map(fn (int $i) => BucketKey::from('differential', (string) $i), range(0, 4));
    $random = new Random\Randomizer(new Random\Engine\Mt19937(218907));
    for ($i = 0; $i < 1000; ++$i) {
        $clock->ms += $random->getInt(0, 12);
        $index = $random->getInt(0, 4);
        $key = $keys[$index];
        $policy = $policies[$index];
        $op = $random->getInt(0, 9);
        if ($op === 0) {
            $memory->reset($key, $policy);
            $redis->reset($key, $policy);
        } elseif ($op <= 2) {
            expect(serialize($redis->inspect($key, $policy)))->toBe(serialize($memory->inspect($key, $policy)));
        } elseif ($op === 3 && getenv('REDIS_ATOMIC') === '1') {
            $other = ($index + 1) % count($policies);
            $batch = new RateLimitBatch(
                new RateLimitCharge($key, $policy, $random->getInt(1, 12)),
                new RateLimitCharge($keys[$other], $policies[$other], $random->getInt(1, 12)),
            );
            expect(serialize($redis->consumeMany($batch)))->toBe(serialize($memory->consumeMany($batch)));
        } else {
            $cost = $random->getInt(1, 12);
            expect(serialize($redis->consume($key, $policy, $cost)))->toBe(serialize($memory->consume($key, $policy, $cost)));
        }
        expect(serialize($redis->inspect($key, $policy)))->toBe(serialize($memory->inspect($key, $policy)));
    }
    foreach ($keys as $i => $key) {
        $redis->reset($key, $policies[$i]);
    }
});

test('near binary64 range boundaries preserve decimal values and quota arithmetic', function (): void {
    [$redis, $clock] = controlledFixture();
    $memory = new InMemoryBackend($clock, 10, 1024);
    $m = 4503599627370495;
    $policies = [
        new FixedWindowPolicy($m, 10000),
        new TokenBucketPolicy($m, $m-1, 1),
        new GcraPolicy($m, $m-1, 1),
        new SlidingWindowCounterPolicy(intdiv($m, 2), 2),
    ];
    foreach ($policies as $i => $policy) {
        $key = BucketKey::from('boundary', (string) $i);
        foreach ([$policy->capacity - 1, 1, 1] as $cost) {
            expect(serialize($redis->consume($key, $policy, $cost)))->toBe(serialize($memory->consume($key, $policy, $cost)));
        }
        ++$clock->ms;
        expect(serialize($redis->inspect($key, $policy)))->toBe(serialize($memory->inspect($key, $policy)));
        $redis->reset($key, $policy);
    }
});


test('retained state rejects clock regression without changing accepted quota', function (): void {
    [$backend,$clock]=controlledFixture();
    $key=BucketKey::from('clock','regression');
    $policy=new FixedWindowPolicy(5,1000);
    expect($backend->consume($key,$policy,2)->accepted)->toBeTrue();
    --$clock->ms;
    expect(fn()=> $backend->inspect($key,$policy))->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
    expect(fn()=> $backend->consume($key,$policy,1))->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
    expect(fn()=> $backend->reset($key,$policy))->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
    ++$clock->ms;
    expect($backend->inspect($key,$policy)->remaining)->toBe(3);
    $backend->reset($key,$policy);
});

test('Redis clock regression protection is relative to the last retained debit rather than read-only observations', function (): void {
    [$redis, $clock] = controlledFixture();
    $memory = new InMemoryBackend($clock, 10, 1024);
    $key = BucketKey::from('clock', 'observations');
    $policy = new TokenBucketPolicy(5, 1, 1000);
    $start = $clock->ms;
    expect($redis->consume($key, $policy, 5)->accepted)->toBeTrue();
    expect($memory->consume($key, $policy, 5)->accepted)->toBeTrue();

    $clock->ms = $start + 1500;
    foreach ([$redis, $memory] as $backend) {
        $snapshot = $backend->inspect($key, $policy);
        expect([$snapshot->remaining, $snapshot->resetAfterMilliseconds])->toBe([1, 3500]);
        $denied = $backend->consume($key, $policy, 2);
        expect($denied->accepted)->toBeFalse()
            ->and($denied->retryAfterMilliseconds)->toBe(500);
    }

    // Neither inspection nor denial persists a new Redis timestamp.
    $clock->ms = $start + 500;
    expect(fn () => $memory->inspect($key, $policy))->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
    $snapshot = $redis->inspect($key, $policy);
    expect([$snapshot->remaining, $snapshot->resetAfterMilliseconds])->toBe([0, 4500]);
    $denied = $redis->consume($key, $policy, 2);
    expect($denied->accepted)->toBeFalse()
        ->and($denied->retryAfterMilliseconds)->toBe(1500);

    // Regressing before the last accepted timestamp still fails closed.
    $clock->ms = $start - 1;
    expect(fn () => $redis->inspect($key, $policy))->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
    expect(fn () => $redis->consume($key, $policy, 1))->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
    $clock->ms = $start + 5000;
    expect($redis->inspect($key, $policy)->remaining)->toBe(5);
    $redis->reset($key, $policy);
});

test('sliding log coalesces weighted costs and prunes the exact half-open boundary', function (): void {
    [$backend,$clock]=controlledFixture();
    $key=BucketKey::from('log','weighted-boundary');
    $policy=new SlidingWindowLogPolicy(10,100);
    expect($backend->consume($key,$policy,2)->accepted)->toBeTrue();
    expect($backend->consume($key,$policy,3)->accepted)->toBeTrue();
    $clock->ms+=20;
    expect($backend->consume($key,$policy,4)->accepted)->toBeTrue();
    $result=$backend->consume($key,$policy,7);
    expect($result->accepted)->toBeFalse()->and($result->snapshot->remaining)->toBe(1)->and($result->retryAfterMilliseconds)->toBe(100);
    $clock->ms+=80;
    expect($backend->inspect($key,$policy)->remaining)->toBe(6);
    $result=$backend->consume($key,$policy,6);
    expect($result->accepted)->toBeTrue()->and($result->snapshot->remaining)->toBe(0);
    $clock->ms+=20;
    expect($backend->inspect($key,$policy)->remaining)->toBe(4);
    $backend->reset($key,$policy);
});

test('planned records and aggregate batch byte budgets never cause partial debits', function (): void {
    if (getenv('REDIS_ATOMIC')!=='1') {
        test()->markTestSkipped('Requires Redis 8.4+.');
    }
    $endpoint=getenv('REDIS_ENDPOINT');
    if ($endpoint===false || $endpoint==='') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $clock=new TestClock();
    $clock->ms=(int)(microtime(true)*1000)+600000;
    $executor=new ControlledRedisClock(new RedisSocketExecutor($endpoint),$clock);
    $space=new RedisKeyspace('budget:' . bin2hex(random_bytes(8)),'budget');
    $backend=new RedisAtomicBackend($executor,$space,new RedisBackendOptions(maxLogEntries:64,maxRecordBytes:512,maxBatchBytes:4096));
    $fixed=RateLimitCharge::from('budget','fixed',new FixedWindowPolicy(100,10000));
    $log=RateLimitCharge::from('budget','log',new SlidingWindowLogPolicy(64,10000));
    try {
        $refused=false;
        for($i=0;$i<64;++$i) {
            ++$clock->ms;
            $beforeFixed=$backend->inspect($fixed->key,$fixed->policy)->remaining;
            $beforeLog=$backend->inspect($log->key,$log->policy)->remaining;
            try {
                expect($backend->consumeMany(new RateLimitBatch($fixed,$log))->accepted)->toBeTrue();
            } catch (\Componenta\RateLimiter\Exception\BackendCapacityException) {
                expect($backend->inspect($fixed->key,$fixed->policy)->remaining)->toBe($beforeFixed);
                expect($backend->inspect($log->key,$log->policy)->remaining)->toBe($beforeLog);
                $refused=true;
                break;
            }
        }
        expect($refused)->toBeTrue();
    } finally {
        $backend->reset($fixed->key,$fixed->policy);
        $backend->reset($log->key,$log->policy);
    }
    $backend=new RedisAtomicBackend($executor,$space,new RedisBackendOptions(maxRecordBytes:512,maxBatchBytes:512));
    $charges=[];
    for($i=0;$i<6;++$i) {
        $charges[]=RateLimitCharge::from('budget',(string)$i,new FixedWindowPolicy(2,10000));
    }
    expect(fn()=> $backend->consumeMany(new RateLimitBatch(...$charges)))->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
    foreach($charges as $charge) {
        expect($backend->inspect($charge->key,$charge->policy)->remaining)->toBe(2);
    }
});


/** Test-only transformation: no production timestamp or script mutation API. */
final class MutatedLuaExecutor implements RedisScriptExecutorInterface
{
    public function __construct(
        private readonly RedisScriptExecutorInterface $inner,
        private readonly string $needle,
        private readonly string $replacement,
    ) {}

    public function executeScript(\Componenta\Redis\RedisScript $script, array $keys, array $arguments, \Componenta\Redis\RedisOperationEffect $effect): array
    {
        if (substr_count($script->source,$this->needle)!==1) {
            throw new LogicException('Mutation target must match exactly once.');
        }
        return $this->inner->executeScript(new \Componenta\Redis\RedisScript(str_replace($this->needle, $this->replacement, $script->source)), $keys, $arguments, $effect);
    }
}

/**
 * Run one independent deterministic trace against either the real script or a
 * single targeted mutant. Returning every result preserves the expected
 * snapshots and retry timing rather than merely checking for a rejection.
 * Unexpected domain errors are recorded so a semantic mismatch is visible;
 * infrastructure errors must fail the test, not kill a mutant. For the
 * intentionally altered script only, two specific PHP quota-invariant
 * rejections count as an observed semantic difference.
 */
function luaMutationTrace(string $scenario,?array $mutation=null):array
{
    $endpoint=getenv('REDIS_ENDPOINT');
    if ($endpoint===false || $endpoint==='') {
        test()->markTestSkipped('Requires real Redis.');
    }
    if ($scenario==='batch' && getenv('REDIS_ATOMIC')!=='1') {
        test()->markTestSkipped('Requires Redis 8.4+.');
    }
    $clock=new TestClock();
    $clock->ms=(int)(microtime(true)*1000)+600000;
    // Align deterministic traces to a 100-ms boundary.
    $clock->ms-=($clock->ms%100);
    $space=new RedisKeyspace('mutation:' . bin2hex(random_bytes(8)),'mutation');
    $transport=new RedisSocketExecutor($endpoint);
    $executor=new ControlledRedisClock($transport,$clock);
    if ($mutation!==null) { $executor=new MutatedLuaExecutor($executor,...$mutation); }
    $backend=new RedisAtomicBackend($executor,$space);
    $key=BucketKey::from('trace','a');
    $other=BucketKey::from('trace','b');
    $memory=new InMemoryBackend($clock,10,1024);
    $actual=[];
    $expected=[];
    $policies=[];
    $record=static function(callable $reference,callable $subject)use(&$actual,&$expected,$mutation):void {
        $get=static function(callable $call,bool $mutated=false):array {
            try {
                return ['value',serialize($call())];
            } catch (\Componenta\RateLimiter\Exception\PolicyMismatchException|\Componenta\RateLimiter\Exception\InvalidStoredStateException $e) {
                return ['exception',$e::class];
            } catch (\Componenta\RateLimiter\Exception\BackendFailureException|\Componenta\RateLimiter\Exception\IndeterminateOperationException $e) {
                // A mutated Lua response can now be rejected by the PHP
                // invariant validator before it reaches the trace. Count
                // only expected semantic invariant rejections, never
                // arbitrary exceptions, network failures or timeouts.
                $cause=$e->getPrevious();
                if ($mutated && $cause instanceof UnexpectedValueException
                    && (($e instanceof \Componenta\RateLimiter\Exception\BackendFailureException
                        && $e->getMessage()==='Invalid Redis inspection response.'
                        && in_array($cause->getMessage(), [
                            'Remaining quota and recovery delay describe incompatible previous-window usage.',
                            'Remaining quota and recovery delay describe incompatible continuous debt.',
                        ], true))
                    || ($e instanceof \Componenta\RateLimiter\Exception\IndeterminateOperationException
                        && $e->getMessage()==='Invalid response to a mutating Redis operation.'
                        && in_array($cause->getMessage(), [
                            'Remaining quota and recovery delay describe incompatible previous-window usage.',
                            'Remaining quota and recovery delay describe incompatible continuous debt.',
                            'Impossible denied quota.',
                        ], true)))) {
                    return ['invalid-wire-invariant',$e::class,$cause->getMessage()];
                }
                throw $e;
            }
        };
        $expected[]=$get($reference);
        $actual[]=$get($subject,$mutation!==null);
    };
    $consume=static function($key,$policy,int $cost)use($record,$memory,$backend,&$policies):void {
        $policies[$key->digest]=[$key,$policy];
        $record(fn()=> $memory->consume($key,$policy,$cost),fn()=> $backend->consume($key,$policy,$cost));
    };
    $inspect=static function($key,$policy)use($record,$memory,$backend):void {
        $record(fn()=> $memory->inspect($key,$policy),fn()=> $backend->inspect($key,$policy));
    };
    try {
        switch($scenario) {
            case 'fixed':
                $p=new FixedWindowPolicy(4,100);
                $consume($key,$p,2);
                $inspect($key,$p);
                $clock->ms+=100;
                $consume($key,$p,1);
                break;
            case 'log':
                $p=new SlidingWindowLogPolicy(10,100);
                $consume($key,$p,2);
                $consume($key,$p,3);
                $clock->ms+=20;
                $consume($key,$p,4);
                $consume($key,$p,6); // exact cumulative prefix boundary
                $consume($key,$p,7);
                $consume($key,$p,1); // fill on the same tick
                $consume($key,$p,1); // unit denial
                $consume($key,$p,10); // full-capacity denial
                $clock->ms+=80;
                $inspect($key,$p);
                break;
            case 'counter':
                $p=new SlidingWindowCounterPolicy(10,100);
                $consume($key,$p,10);
                $clock->ms+=125;
                $inspect($key,$p);
                $consume($key,$p,3);
                break;
            case 'token':
                $p=new TokenBucketPolicy(10,3,100);
                $consume($key,$p,10);
                $clock->ms+=34;
                $inspect($key,$p);
                $consume($key,$p,1);
                break;
            case 'gcra':
                $p=new GcraPolicy(10,3,100);
                $consume($key,$p,10);
                $clock->ms+=34;
                $inspect($key,$p);
                $consume($key,$p,1);
                break;
            case 'identity':
                $p=new FixedWindowPolicy(4,100);
                $consume($key,$p,2);
                $inspect($key,new FixedWindowPolicy(5,100));
                $inspect($key,$p);
                break;
            case 'batch':
                $a=new RateLimitCharge($key,new FixedWindowPolicy(4,100),4);
                $b=new RateLimitCharge($other,new SlidingWindowLogPolicy(5,200),5);
                $policies[$key->digest]=[$key,$a->policy];
                $policies[$other->digest]=[$other,$b->policy];
                $batch=new RateLimitBatch($a,$b);
                $record(fn()=> $memory->consumeMany($batch),fn()=> $backend->consumeMany($batch));
                $record(fn()=> $memory->consumeMany($batch),fn()=> $backend->consumeMany($batch));
                $clock->ms+=100;
                $inspect($key,$a->policy);
                $inspect($other,$b->policy);
                break;
            default:
                throw new LogicException('Unknown mutation trace.');
        }
        return [$expected,$actual];
    } finally {
        // A mutant may deliberately produce invalid state. Delete only the
        // exact isolated test keys, not through its mutated state decoder.
        foreach ($policies as [$bucket,$policy]) {
            executeFixtureScript($transport, 'return {tostring(redis.call("DEL",KEYS[1]))}',[$space->key($bucket->digest)],[],true);
        }
    }
}

test('curated Lua mutants are rejected by deterministic reference traces', function(string $scenario,string $needle,string $replacement):void {
    [$expected,$original]=luaMutationTrace($scenario);
    expect($original)->toBe($expected);
    [$expected,$mutant]=luaMutationTrace($scenario,[$needle,$replacement]);
    expect($mutant)->not->toBe($expected);
})->with([
    ['fixed','after,afterReset,payload=rem-k,start+w-now,{start,used+k}',
        'after,afterReset,payload=rem-k,start+w-now,{start,math.min(c,used+k+1)}'],
    ['log','if t<=cutoff then','if t<cutoff then'],
    ['log','dec(s.lastCost+k)','dec(s.lastCost)'],
    ['log','if entries[2*mid]<needed then','if entries[2*mid]<=needed then'],
    ['counter','local free=(c-cur)*w-prev*b','local free=(c-cur)*w-prev*w'],
    ['token','debt=s.debt-elapsed*w','debt=s.debt'],
    ['gcra','debt=s.debt-elapsed*w','debt=s.debt'],
    ['identity','if s and not samePolicy(s.p,p) then','if false and s and not samePolicy(s.p,p) then'],
    ['batch','maxRetry=math.max(maxRetry,next.retry)','maxRetry=next.retry == 0 and maxRetry or math.min(maxRetry == 0 and next.retry or maxRetry,next.retry)'],
    ['batch','latest=math.max(latest,expiry)','latest=latest==0 and expiry or math.min(latest,expiry)'],
]);


test('aggregate read budget failure preserves all existing live records', function ():void {
    if (getenv('REDIS_ATOMIC')!=='1') {
        test()->markTestSkipped('Requires Redis 8.4+.');
    }
    $endpoint=getenv('REDIS_ENDPOINT');
    if ($endpoint===false || $endpoint==='') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $clock=new TestClock();
    $clock->ms=(int)(microtime(true)*1000)+600000;
    $executor=new ControlledRedisClock(new RedisSocketExecutor($endpoint),$clock);
    $space=new RedisKeyspace('read-budget:' . bin2hex(random_bytes(8)),'budget');
    $backend=new RedisAtomicBackend($executor,$space,new RedisBackendOptions(maxRecordBytes:512,maxBatchBytes:512));
    $charges=[];
    for ($i=0;$i<6;++$i) {
        $charges[]=RateLimitCharge::from('budget',(string)$i,new FixedWindowPolicy(2,10000));
    }
    try {
        foreach ($charges as $charge) {
            expect($backend->consume($charge->key,$charge->policy,1)->accepted)->toBeTrue();
        }
        expect(fn()=> $backend->consumeMany(new RateLimitBatch(...$charges)))->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
        foreach ($charges as $charge) {
            expect($backend->inspect($charge->key,$charge->policy)->remaining)->toBe(1);
        }
    } finally {
        foreach ($charges as $charge) {
            $backend->reset($charge->key,$charge->policy);
        }
    }
});

test('largest supported batch returns all 128 snapshots and preserves quota on denial', function ():void {
    if (getenv('REDIS_ATOMIC')!=='1') {
        test()->markTestSkipped('Requires Redis 8.4+.');
    }
    [$backend,$clock]=controlledFixture();
    $charges=[];
    for ($i=0;$i<128;++$i) {
        $charges[]=RateLimitCharge::from('maximum-batch',(string)$i,new FixedWindowPolicy($i===127?1:3,10000));
    }
    $batch=new RateLimitBatch(...$charges);
    try {
        $result=$backend->consumeMany($batch);
        expect($result->accepted)->toBeTrue()->and(count($result->snapshots))->toBe(128);
        foreach ($result->snapshots as $i=>$snapshot) {
            expect($snapshot->remaining)->toBe($i===127?0:2);
        }
        $denied=$backend->consumeMany($batch);
        expect($denied->accepted)->toBeFalse()->and($denied->retryAfterMilliseconds)->toBe(10000);
        foreach ($charges as $i=>$charge) {
            expect($denied->snapshots[$i]->remaining)->toBe($i===127?0:2);
            expect($backend->inspect($charge->key,$charge->policy)->remaining)->toBe($i===127?0:2);
        }
    } finally {
        foreach ($charges as $charge) {
            $backend->reset($charge->key,$charge->policy);
        }
    }
});


test('authoritative time and deadline remain exact at the maximum supported instant', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $m = 4503599627370495;
    $clock = new TestClock();
    $clock->ms = $m - 100;
    $transport = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('max-time:' . bin2hex(random_bytes(8)));
    $backend = new RedisBackend(new ControlledRedisClock($transport, $clock), $space);
    $key = BucketKey::from('boundary', 'time');
    $policy = new FixedWindowPolicy(3, 100);
    $redisKey = $space->key($key->digest);
    try {
        $accepted = $backend->consume($key, $policy, 2);
        expect($accepted->accepted)->toBeTrue()
            ->and($accepted->snapshot->resetAfterMilliseconds)->toBe(100);
        $ttl = fn () => executeFixtureScript($transport, 'return {string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}', [$redisKey], [], false);
        expect($ttl())->toBe([(string) $m]);
        $clock->ms++;
        expect(fn () => $backend->consume($key, $policy, 1))
            ->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
        $clock->ms = $m + 1;
        expect(fn () => $backend->inspect($key, $policy))
            ->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
        $clock->ms = -1;
        expect(fn () => $backend->reset($key, $policy))
            ->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
        $clock->ms = $m - 100;
        expect($backend->inspect($key, $policy)->remaining)->toBe(1);
        expect($ttl())->toBe([(string) $m]);
    } finally {
        executeFixtureScript($transport, 'return {tostring(redis.call("DEL",KEYS[1]))}', [$redisKey], [], true);
    }
});


/** @return array{RedisAtomicBackend, TestClock, RedisSocketExecutor, RedisKeyspace} */
function logBudgetFixture(int $perLog, int $aggregate, ?array $mutation = null): array
{
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '' || getenv('REDIS_ATOMIC') !== '1') {
        test()->markTestSkipped('Requires real Redis 8.4+.');
    }
    $clock = new TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $transport = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('log-budget:' . bin2hex(random_bytes(12)), 'budget');
    $executor = new ControlledRedisClock($transport, $clock);
    if ($mutation !== null) {
        $executor = new MutatedLuaExecutor($executor, ...$mutation);
    }
    $backend = new RedisAtomicBackend($executor, $space,
        new RedisBackendOptions(maxLogEntries: $perLog, maxBatchLogEntries: $aggregate));
    return [$backend, $clock, $transport, $space];
}

/** Compare actual persisted bytes and physical deadlines, not just effective quota. */
function logBudgetState(RedisSocketExecutor $transport, RedisKeyspace $space, array $charges): array
{
    return executeFixtureScript($transport, 
        'local r={} for _,key in ipairs(KEYS) do local raw=redis.call("GET",key); r[#r+1]=raw and redis.sha1hex(raw) or "absent"; r[#r+1]=string.format("%.0f",redis.call("PEXPIRETIME",key)); end return r',
        array_map(static fn (RateLimitCharge $charge): string => $space->key($charge->key->digest), $charges), [], false,
    );
}

function cleanLogBudget(RedisSocketExecutor $transport, RedisKeyspace $space, array $charges): void
{
    executeFixtureScript($transport, 'return {tostring(redis.call("DEL",unpack(KEYS)))}',
        array_map(static fn (RateLimitCharge $charge): string => $space->key($charge->key->digest), $charges), [], true);
}

test('corrupt continuous debt aborts an atomic batch even after an earlier denial', function (bool $gcra): void {
    [$backend, $clock, $transport, $space] = logBudgetFixture(1024, 4096);
    $first = RateLimitCharge::from('corrupt-batch', 'first', new FixedWindowPolicy(4, 1000));
    $policy = $gcra ? new GcraPolicy(3, 12, 5) : new TokenBucketPolicy(3, 12, 5);
    $continuous = RateLimitCharge::from('corrupt-batch', 'continuous', $policy);
    $charges = [$first, $continuous];
    $redisKey = $space->key($continuous->key->digest);
    $set = static function (string $raw, string $ttl) use ($transport, $redisKey): void {
        expect(executeFixtureScript($transport, 
            'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}', [$redisKey], [$raw, $ttl], true,
        ))->toBe(['ok']);
    };

    try {
        expect($backend->consume($first->key, $first->policy, 2)->accepted)->toBeTrue();
        expect($backend->consume($continuous->key, $policy, 3)->accepted)->toBeTrue();
        [$original, $ttl] = executeFixtureScript($transport, 
            'return {redis.call("GET",KEYS[1]),string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}', [$redisKey], [], false,
        );
        $fields = explode('|', $original);

        // These unreachable debts have canonical encodings, a valid
        // fingerprint, a consistent logical deadline and enough effective
        // quota to accept one unit. Ignoring corruption would debit both.
        foreach ([7, 9] as $debt) {
            $raw = implode('|', array_replace($fields, [7 => (string) ($clock->ms + 1), 8 => (string) $debt]));
            $set($raw, $ttl);
            $before = logBudgetState($transport, $space, $charges);
            foreach ([
                new RateLimitBatch($first, $continuous),
                new RateLimitBatch($continuous, $first),
                new RateLimitBatch(new RateLimitCharge($first->key, $first->policy, 4), $continuous),
            ] as $batch) {
                expect(fn () => $backend->consumeMany($batch))
                    ->toThrow(\Componenta\RateLimiter\Exception\InvalidStoredStateException::class);
                expect(logBudgetState($transport, $space, $charges))->toBe($before);
            }
            expect($backend->inspect($first->key, $first->policy)->remaining)->toBe(2);
        }

        // Restoring valid bytes must restore normal all-or-nothing behavior.
        $set($original, $ttl);
        $before = logBudgetState($transport, $space, $charges);
        expect($backend->consumeMany(new RateLimitBatch(...$charges))->accepted)->toBeFalse();
        expect(logBudgetState($transport, $space, $charges))->toBe($before);
        ++$clock->ms;
        $result = $backend->consumeMany(new RateLimitBatch(...$charges));
        expect($result->accepted)->toBeTrue()
            ->and(array_map(static fn ($snapshot) => $snapshot->remaining, $result->snapshots))->toBe([1, 1]);
    } finally {
        cleanLogBudget($transport, $space, $charges);
    }
})->with([false, true]);

test('targeted Lua mutants cannot preserve continuous debt decoder behavior', function (string $needle, string $replacement, bool $valid): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $clock = new TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $transport = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('debt-mutant:' . bin2hex(random_bytes(12)));
    $executor = new ControlledRedisClock($transport, $clock);
    $backend = new RedisBackend($executor, $space);
    $mutant = new RedisBackend(new MutatedLuaExecutor($executor, $needle, $replacement), $space);
    $key = BucketKey::from('debt-mutant', 'bucket');
    $redisKey = $space->key($key->digest);
    $policy = new TokenBucketPolicy(2, 7, 5);
    $state = static fn (): array => executeFixtureScript($transport, 
        'return {redis.call("GET",KEYS[1]),string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}', [$redisKey], [], false,
    );
    try {
        expect($backend->consume($key, $policy, 2)->accepted)->toBeTrue();
        if ($valid) {
            // Legitimate high-rate sequence: debt 10 -> 8 -> 6.
            ++$clock->ms;
            expect($backend->consume($key, $policy, 1)->accepted)->toBeTrue();
            ++$clock->ms;
            expect($backend->consume($key, $policy, 1)->accepted)->toBeTrue();
            $before = $state();
            expect(explode('|', $before[0])[8])->toBe('6');
            $snapshot = $backend->inspect($key, $policy);
            expect([$snapshot->remaining, $snapshot->resetAfterMilliseconds])->toBe([0, 1]);
            expect(fn () => $mutant->inspect($key, $policy))
                ->toThrow(\Componenta\RateLimiter\Exception\InvalidStoredStateException::class);
        } else {
            // Debt 7 is unreachable even though its gcd, horizon and wire
            // representation are valid. Both tested mutants accept it.
            [$raw, $ttl] = $state();
            $corrupt = implode('|', array_replace(explode('|', $raw), [
                7 => (string) ($clock->ms + 1),
                8 => '7',
            ]));
            expect(executeFixtureScript($transport, 
                'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}', [$redisKey], [$corrupt, $ttl], true,
            ))->toBe(['ok']);
            $before = $state();
            expect(fn () => $backend->inspect($key, $policy))
                ->toThrow(\Componenta\RateLimiter\Exception\InvalidStoredStateException::class);
            // An arbitrary exception or timeout in the mutant is not a
            // successful mutation test: require the actual wrong snapshot.
            $snapshot = $mutant->inspect($key, $policy);
            expect([$snapshot->remaining, $snapshot->resetAfterMilliseconds])->toBe([0, 1]);
        }
        expect($state())->toBe($before);
    } finally {
        executeFixtureScript($transport, 'return {tostring(redis.call("DEL",KEYS[1]))}', [$redisKey], [], true);
    }
})->with([
    ['if residual<p.q then', 'if false and residual<p.q then', false],
    ['if residue>residual or remainder(residual-residue,step)~=0 then', 'if residue>residual then', false],
    ['local step=p.q-residual', 'local step=p.q', true],
]);

test('long mixed-policy trace preserves logical expiry and shared physical deadlines', function (): void {
    [$redis, $clock, $transport, $space] = logBudgetFixture(1024, 4096);
    $memory = new InMemoryBackend($clock, 32, 1024);
    $slow = RateLimitCharge::from('mixed-ttl', 'slow', new FixedWindowPolicy(10000, 60000));
    $policies = [
        new FixedWindowPolicy(8, 11),
        new SlidingWindowLogPolicy(8, 61),
        new SlidingWindowCounterPolicy(8, 23),
        new TokenBucketPolicy(8, 2, 33),
        new GcraPolicy(8, 3, 83),
    ];
    $keys = array_map(static fn (int $i) => BucketKey::from('mixed-ttl', 'fast-' . $i), range(0, 4));
    $all = [$slow];
    foreach ($keys as $i => $key) {
        $all[] = new RateLimitCharge($key, $policies[$i]);
    }

    try {
        $first = new RateLimitBatch($slow, $all[1]);
        expect(serialize($redis->consumeMany($first)))->toBe(serialize($memory->consumeMany($first)));
        $initial = logBudgetState($transport, $space, $first->charges);
        expect($initial[1])->toBe((string) ($clock->ms + 60000))
            ->and($initial[3])->toBe($initial[1]);
        $clock->ms += 11;
        expect($redis->inspect($keys[0], $policies[0])->remaining)->toBe(8);
        expect(logBudgetState($transport, $space, $first->charges))->toBe($initial);

        // A physically retained but logically expired bucket admits a new policy.
        $policies[0] = new SlidingWindowLogPolicy(8, 17);
        expect(serialize($redis->consume($keys[0], $policies[0], 1)))
            ->toBe(serialize($memory->consume($keys[0], $policies[0], 1)));
        $clock->ms += 17;
        $policies[0] = new FixedWindowPolicy(8, 11);

        $random = new Random\Randomizer(new Random\Engine\Mt19937(617307));
        $accepted = $denied = 0;
        for ($i = 0; $i < 2000; ++$i) {
            $clock->ms += $random->getInt(0, 31);
            if ($i % 200 === 0) {
                // Cross every logical deadline without relying on real sleep.
                $clock->ms += 60000;
            }
            $index = $random->getInt(0, 4);
            $other = ($index + $random->getInt(1, 4)) % 5;
            $a = new RateLimitCharge($keys[$index], $policies[$index], $random->getInt(1, 8));
            $b = new RateLimitCharge($keys[$other], $policies[$other], $random->getInt(1, 8));

            if ($i % 11 === 0) {
                $memory->reset($a->key, $a->policy);
                $redis->reset($a->key, $a->policy);
            } elseif ($i % 5 === 0) {
                expect(serialize($redis->consume($a->key, $a->policy, $a->cost)))
                    ->toBe(serialize($memory->consume($a->key, $a->policy, $a->cost)));
            } else {
                $batch = new RateLimitBatch($a, $slow, $b);
                $before = logBudgetState($transport, $space, $batch->charges);
                $actual = $redis->consumeMany($batch);
                $expected = $memory->consumeMany($batch);
                expect(serialize($actual))->toBe(serialize($expected));
                $after = logBudgetState($transport, $space, $batch->charges);
                if ($actual->accepted) {
                    ++$accepted;
                    $deadline = (string) ($clock->ms + max(array_map(
                        static fn ($snapshot) => $snapshot->resetAfterMilliseconds, $actual->snapshots,
                    )));
                    expect([$after[1], $after[3], $after[5]])->toBe([$deadline, $deadline, $deadline]);
                } else {
                    ++$denied;
                    expect($after)->toBe($before);
                }
            }

            foreach ([$a, $b, $slow] as $charge) {
                expect(serialize($redis->inspect($charge->key, $charge->policy)))
                    ->toBe(serialize($memory->inspect($charge->key, $charge->policy)));
            }
        }
        expect($accepted)->toBeGreaterThan(100)->and($denied)->toBeGreaterThan(100);
    } finally {
        cleanLogBudget($transport, $space, $all);
    }
});

test('aggregate journal output limit rejects fresh batches without creating any record', function (): void {
    [$backend, $clock, $transport, $space] = logBudgetFixture(2, 2);
    $log = new SlidingWindowLogPolicy(2, 1000);
    $a = RateLimitCharge::from('log-budget', 'a', $log);
    $b = RateLimitCharge::from('log-budget', 'b', $log);
    $c = RateLimitCharge::from('log-budget', 'c', $log);
    $fixed = RateLimitCharge::from('log-budget', 'fixed', new FixedWindowPolicy(3, 1000));
    $all = [$a, $b, $c, $fixed];
    try {
        $before = logBudgetState($transport, $space, $all);
        expect(fn () => $backend->consumeMany(new RateLimitBatch($a, $b, $c, $fixed)))
            ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
        expect(logBudgetState($transport, $space, $all))->toBe($before);
        // Fixed-window state does not consume any journal entry budget.
        $result = $backend->consumeMany(new RateLimitBatch($a, $b, $fixed));
        expect($result->accepted)->toBeTrue();
        expect(array_map(static fn ($s) => $s->remaining, $result->snapshots))->toBe([1, 1, 2]);
        expect($backend->inspect($c->key, $c->policy)->remaining)->toBe(2);
    } finally {
        cleanLogBudget($transport, $space, $all);
    }
});

test('aggregate output budget distinguishes new timestamps from same-millisecond coalescing', function (): void {
    [$backend, $clock, $transport, $space] = logBudgetFixture(3, 3);
    $policy = new SlidingWindowLogPolicy(3, 1000);
    $a = RateLimitCharge::from('log-budget', 'a', $policy);
    $b = RateLimitCharge::from('log-budget', 'b', $policy);
    $charges = [$a, $b];
    try {
        expect($backend->consume($a->key, $policy, 1)->accepted)->toBeTrue();
        ++$clock->ms;
        expect($backend->consume($a->key, $policy, 1)->accepted)->toBeTrue();
        expect($backend->consume($b->key, $policy, 1)->accepted)->toBeTrue();
        // Exactly three persisted entries. A new accepted timestamp would
        // exceed the output limit; the read limit alone would allow it.
        $before = logBudgetState($transport, $space, $charges);
        ++$clock->ms;
        expect(fn () => $backend->consumeMany(new RateLimitBatch($a, $b)))
            ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
        expect(logBudgetState($transport, $space, $charges))->toBe($before);
        // No accepted observation at the failed tick; the original instant
        // is still valid for both stored records.
        --$clock->ms;
        $result = $backend->consumeMany(new RateLimitBatch($a, $b));
        expect($result->accepted)->toBeTrue();
        expect(array_map(static fn ($s) => $s->remaining, $result->snapshots))->toBe([0, 1]);
        // A quota denial never prepares new records even if the eligible
        // second member alone would need another timestamp.
        ++$clock->ms;
        $before = logBudgetState($transport, $space, $charges);
        expect($backend->consumeMany(new RateLimitBatch($a, $b))->accepted)->toBeFalse();
        expect(logBudgetState($transport, $space, $charges))->toBe($before);
    } finally {
        cleanLogBudget($transport, $space, $charges);
    }
});

test('aggregate input counts all retained journal entries even after expiry or an earlier denial', function (): void {
    [$backend, $clock, $transport, $space] = logBudgetFixture(3, 3);
    $policy = new SlidingWindowLogPolicy(3, 100);
    $a = RateLimitCharge::from('log-budget', 'a', $policy);
    $b = RateLimitCharge::from('log-budget', 'b', $policy);
    $charges = [$a, $b];
    try {
        foreach ($charges as $charge) {
            expect($backend->consume($charge->key, $policy, 1)->accepted)->toBeTrue();
        }
        ++$clock->ms;
        foreach ($charges as $charge) {
            expect($backend->consume($charge->key, $policy, 2)->accepted)->toBeTrue();
        }
        $before = logBudgetState($transport, $space, $charges);
        // First bucket already denies, but processing the second bucket
        // would exceed the physical read work budget. Report capacity.
        expect(fn () => $backend->consumeMany(new RateLimitBatch($a, $b)))
            ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
        expect(logBudgetState($transport, $space, $charges))->toBe($before);
        $clock->ms += 99;
        expect($backend->inspect($a->key, $policy)->remaining)->toBe(1);
        // One expired entry per bucket, but still physically encoded.
        expect(fn () => $backend->consumeMany(new RateLimitBatch($a, $b)))
            ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
        expect(logBudgetState($transport, $space, $charges))->toBe($before);
        ++$clock->ms;
        expect($backend->inspect($a->key, $policy)->remaining)->toBe(3);
        expect($backend->inspect($b->key, $policy)->remaining)->toBe(3);
        // The controllable clock is in the future, so Redis itself has
        // not yet removed these logically expired records.
        expect(logBudgetState($transport, $space, $charges))->toBe($before);
        expect(fn () => $backend->consumeMany(new RateLimitBatch($a, $b)))
            ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
        expect(logBudgetState($transport, $space, $charges))->toBe($before);
        // An individually evaluated bucket can naturally replace its own
        // expired state; then the aggregate budget admits both records.
        expect($backend->consume($a->key, $policy, 1)->accepted)->toBeTrue();
        expect($backend->consumeMany(new RateLimitBatch($a, $b))->accepted)->toBeTrue();
        expect($backend->inspect($a->key, $policy)->remaining)->toBe(1);
        expect($backend->inspect($b->key, $policy)->remaining)->toBe(2);
    } finally {
        cleanLogBudget($transport, $space, $charges);
    }
});

test('pruning a prefix reduces planned output but not consumed read budget', function (): void {
    [$backend, $clock, $transport, $space] = logBudgetFixture(4, 4);
    $policy = new SlidingWindowLogPolicy(4, 100);
    $a = RateLimitCharge::from('log-budget', 'a', $policy);
    $b = RateLimitCharge::from('log-budget', 'b', $policy);
    $charges = [$a, $b];
    try {
        expect($backend->consumeMany(new RateLimitBatch($a, $b))->accepted)->toBeTrue();
        ++$clock->ms;
        expect($backend->consumeMany(new RateLimitBatch($a, $b))->accepted)->toBeTrue();
        $clock->ms += 99;
        // Read 4 entries, discard one from each, append one to each:
        // planned writes remain at exactly 4 rather than 6.
        $accepted = $backend->consumeMany(new RateLimitBatch($a, $b));
        expect($accepted->accepted)->toBeTrue();
        expect(array_map(static fn ($s) => $s->remaining, $accepted->snapshots))->toBe([2, 2]);
    } finally {
        cleanLogBudget($transport, $space, $charges);
    }
});


/**
 * Deterministic isolated traces for targeted log-budget mutants. A test
 * must distinguish accepted/denied/capacity outcomes and actual state
 * changes. Unexpected execution failures must not count as killed mutants.
 */
function logBudgetMutationTrace(string $scenario, ?array $mutation = null): array
{
    [$perLog, $aggregate] = match ($scenario) {
        'fresh' => [2, 2],
        'prune' => [4, 4],
        'read', 'expired', 'coalesce', 'append' => [3, 3],
        default => throw new LogicException('Unknown journal-budget trace.'),
    };
    [$backend, $clock, $transport, $space] = logBudgetFixture($perLog, $aggregate, $mutation);
    $policy = new SlidingWindowLogPolicy($perLog, 100);
    $a = RateLimitCharge::from('log-mutation', 'a', $policy);
    $b = RateLimitCharge::from('log-mutation', 'b', $policy);
    $charges = [$a, $b];
    if ($scenario === 'fresh') {
        $charges[] = RateLimitCharge::from('log-mutation', 'c', $policy);
    }
    try {
        $setup = static function (RateLimitCharge $charge, int $cost = 1) use ($backend): void {
            if (!$backend->consume($charge->key, $charge->policy, $cost)->accepted) {
                throw new LogicException('Mutation trace fixture failed.');
            }
        };
        switch ($scenario) {
            case 'fresh':
                break;
            case 'read':
            case 'expired':
                $setup($a);
                $setup($b);
                ++$clock->ms;
                $setup($a, 2);
                $setup($b, 2);
                if ($scenario === 'expired') {
                    $clock->ms += 100;
                }
                break;
            case 'coalesce':
            case 'append':
                $setup($a);
                ++$clock->ms;
                $setup($a);
                $setup($b);
                if ($scenario === 'append') {
                    ++$clock->ms;
                }
                break;
            case 'prune':
                $setup($a);
                $setup($b);
                ++$clock->ms;
                $setup($a);
                $setup($b);
                $clock->ms += 99;
                break;
        }
        $before = logBudgetState($transport, $space, $charges);
        try {
            $result = $backend->consumeMany(new RateLimitBatch(...$charges));
            $outcome = $result->accepted ? 'accepted' : 'denied';
        } catch (\Componenta\RateLimiter\Exception\BackendCapacityException) {
            $outcome = 'capacity';
        }
        return [$outcome, logBudgetState($transport, $space, $charges) !== $before];
    } finally {
        cleanLogBudget($transport, $space, $charges);
    }
}

test('targeted Lua journal budget mutations change an independently asserted trace', function (
    string $scenario,
    string $expected,
    string $needle,
    string $replacement,
): void {
    $reference = [$expected, $expected === 'accepted'];
    expect(logBudgetMutationTrace($scenario))->toBe($reference);
    expect(logBudgetMutationTrace($scenario, [$needle, $replacement]))->not->toBe($reference);
})->with([
    ['read', 'capacity', 'if count>=logBudget then', 'if false and count>=logBudget then'],
    ['read', 'capacity', 'totalLogRead=totalLogRead+count', 'totalLogRead=totalLogRead'],
    ['expired', 'capacity', 'if now >= s.expiry then return nil,n,count,nil end', 'if now >= s.expiry then return nil,n,0,nil end'],
    ['fresh', 'capacity', 'if count>maxLog or count>maxBatchLog-totalLogWrite then', 'if count>maxLog then'],
    ['fresh', 'capacity', 'totalLogWrite=totalLogWrite+count', 'totalLogWrite=totalLogWrite'],
    ['coalesce', 'accepted', 'local count=(s and s.liveCount or 0)+(merged and 0 or 1)', 'local count=(s and s.liveCount or 0)+1'],
    ['append', 'capacity', 'local count=(s and s.liveCount or 0)+(merged and 0 or 1)', 'local count=(s and s.liveCount or 0)'],
    ['prune', 'accepted', 'local count=(s and s.liveCount or 0)+(merged and 0 or 1)', 'local count=(s and s.logCount or 0)+(merged and 0 or 1)'],
]);

test('exhausted read budget never examines an invalid journal suffix or changes either bucket', function (): void {
    [$backend, $clock, $transport, $space] = logBudgetFixture(3, 3);
    $policy = new SlidingWindowLogPolicy(3, 1000);
    $a = RateLimitCharge::from('log-budget', 'a', $policy);
    $b = RateLimitCharge::from('log-budget', 'b', $policy);
    $charges = [$a, $b];
    $keyB = $space->key($b->key->digest);
    try {
        foreach ($charges as $charge) {
            expect($backend->consume($charge->key, $policy, 1)->accepted)->toBeTrue();
        }
        ++$clock->ms;
        foreach ($charges as $charge) {
            expect($backend->consume($charge->key, $policy, 1)->accepted)->toBeTrue();
        }
        $raw = executeFixtureScript($transport, 'return {redis.call("GET",KEYS[1])}', [$keyB], [], false)[0];
        $fields = explode('|', $raw);
        $corruptions = [
            implode('|', array_replace($fields, [11 => '0'])),
            implode('|', array_replace($fields, [10 => 'bad' . $fields[10]])),
            implode('|', array_replace($fields, [10 => ''])),
            implode('|', array_slice($fields, 0, -1)),
            implode('|', array_replace($fields, [11 => ''])),
        ];
        foreach ($corruptions as $invalid) {
            expect(executeFixtureScript($transport, 
                'redis.call("SET",KEYS[1],ARGV[1],"KEEPTTL"); return {"ok"}',
                [$keyB], [$invalid], true,
            ))->toBe(['ok']);
            // Reading B alone has enough budget to detect the malformed pair.
            expect(fn () => $backend->inspect($b->key, $policy))
                ->toThrow(\Componenta\RateLimiter\Exception\InvalidStoredStateException::class);
            $before = logBudgetState($transport, $space, $charges);
            // After A, only one pair remains in the aggregate read budget.
            // Malformed or truncated bytes beyond that budget are not read.
            expect(fn () => $backend->consumeMany(new RateLimitBatch($a, $b)))
                ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
            expect(logBudgetState($transport, $space, $charges))->toBe($before);
        }
    } finally {
        cleanLogBudget($transport, $space, $charges);
    }
});


test('retained old policies are checked against their own invariants before current-policy admission', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $clock = new TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $transport = new RedisSocketExecutor($endpoint);
    $executor = new ControlledRedisClock($transport, $clock);
    $space = new RedisKeyspace('changed-bounds:' . bin2hex(random_bytes(12)), 'test');
    $original = new RedisBackend($executor, $space, new RedisBackendOptions(maxLogEntries: 8));
    $restricted = new RedisBackend($executor, $space, new RedisBackendOptions(
        maxLogEntries: 2, maxRecoveryHorizonMilliseconds: 20, maxBatchLogEntries: 4,
    ));
    $replacement = new FixedWindowPolicy(3, 20);
    $oldPolicies = [
        new FixedWindowPolicy(4, 100),
        new SlidingWindowLogPolicy(8, 100),
        new SlidingWindowCounterPolicy(4, 100),
        new TokenBucketPolicy(4, 1, 100),
        new GcraPolicy(4, 1, 100),
    ];
    $charges = [];
    try {
        foreach ($oldPolicies as $index => $oldPolicy) {
            $key = BucketKey::from('changed-bounds', (string) $index);
            $charge = new RateLimitCharge($key, $oldPolicy);
            $charges[] = $charge;
            expect($original->consume($key, $oldPolicy, 1)->accepted)->toBeTrue();
            if ($oldPolicy instanceof SlidingWindowLogPolicy) {
                // Three actual entries exceed the new requested-policy
                // bound of two, but fit the actual read budget of four.
                ++$clock->ms;
                expect($original->consume($key, $oldPolicy, 1)->accepted)->toBeTrue();
                ++$clock->ms;
                expect($original->consume($key, $oldPolicy, 1)->accepted)->toBeTrue();
            }
            $before = logBudgetState($transport, $space, [$charge]);
            expect(fn () => $restricted->inspect($key, $oldPolicy))
                ->toThrow(\Componenta\RateLimiter\Exception\UnsupportedPolicyException::class);
            // The new policy is supported, but must not overwrite live
            // quota merely because the old policy exceeds new options.
            expect(fn () => $restricted->inspect($key, $replacement))
                ->toThrow(\Componenta\RateLimiter\Exception\PolicyMismatchException::class);
            expect(fn () => $restricted->consume($key, $replacement, 1))
                ->toThrow(\Componenta\RateLimiter\Exception\PolicyMismatchException::class);
            expect(fn () => $restricted->reset($key, $replacement))
                ->toThrow(\Componenta\RateLimiter\Exception\PolicyMismatchException::class);
            expect(logBudgetState($transport, $space, [$charge]))->toBe($before);

            $clock->ms += $original->inspect($key, $oldPolicy)->resetAfterMilliseconds;
            // Physical TTL is still in the future: only logical expiry
            // made this record absent.
            expect(logBudgetState($transport, $space, [$charge]))->toBe($before);
            expect($restricted->inspect($key, $replacement)->remaining)->toBe(3);
            $restricted->reset($key, $replacement);
            expect(logBudgetState($transport, $space, [$charge]))->toBe($before);
            expect($restricted->consume($key, $replacement, 1)->snapshot->remaining)->toBe(2);
            $restricted->reset($key, $replacement);
        }
    } finally {
        if ($charges !== []) {
            cleanLogBudget($transport, $space, $charges);
        }
    }
});

test('historical log state beyond the actual read budget fails without discarding quota', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $clock = new TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $transport = new RedisSocketExecutor($endpoint);
    $executor = new ControlledRedisClock($transport, $clock);
    $space = new RedisKeyspace('historical-log:' . bin2hex(random_bytes(12)));
    $original = new RedisBackend($executor, $space, new RedisBackendOptions(maxLogEntries: 4));
    $restricted = new RedisBackend($executor, $space, new RedisBackendOptions(maxLogEntries: 2, maxBatchLogEntries: 2));
    $key = BucketKey::from('historical', 'a');
    $old = new SlidingWindowLogPolicy(4, 100);
    $replacement = new FixedWindowPolicy(3, 100);
    $charges = [new RateLimitCharge($key, $old)];
    try {
        for ($i = 0; $i < 3; ++$i) {
            expect($original->consume($key, $old, 1)->accepted)->toBeTrue();
            ++$clock->ms;
        }
        $before = logBudgetState($transport, $space, $charges);
        foreach ([0, 100] as $advance) {
            $clock->ms += $advance;
            expect(fn () => $restricted->inspect($key, $replacement))
                ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
            expect(fn () => $restricted->consume($key, $replacement, 1))
                ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
            expect(fn () => $restricted->reset($key, $replacement))
                ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
            expect(logBudgetState($transport, $space, $charges))->toBe($before);
        }
        // A sufficiently provisioned reader can certify expiration.
        expect($original->inspect($key, $replacement)->remaining)->toBe(3);
        expect($original->consume($key, $replacement, 1)->accepted)->toBeTrue();
        expect($restricted->inspect($key, $replacement)->remaining)->toBe(2);
    } finally {
        cleanLogBudget($transport, $space, $charges);
    }
});


test('historical record byte admission is independent of structural validity and policy mismatch', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $clock = new TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $transport = new RedisSocketExecutor($endpoint);
    $executor = new ControlledRedisClock($transport, $clock);
    $space = new RedisKeyspace('historical-bytes:' . bin2hex(random_bytes(12)), 'bytes');
    $writer = new RedisAtomicBackend($executor, $space, new RedisBackendOptions(maxLogEntries:64));
    $old = new SlidingWindowLogPolicy(64,10000);
    $replacement = new FixedWindowPolicy(3,10000);
    $log = RateLimitCharge::from('historical-bytes','log',$old);
    $fixed = RateLimitCharge::from('historical-bytes','exhausted',new FixedWindowPolicy(1,60000));
    $charges = [$log,$fixed];
    $key = $space->key($log->key->digest);
    $capture = static fn (): array => logBudgetState($transport,$space,$charges);
    try {
        expect($writer->consume($fixed->key,$fixed->policy,1)->accepted)->toBeTrue();
        for ($i=0;$i<40;++$i) {
            ++$clock->ms;
            expect($writer->consume($log->key,$old,1)->accepted)->toBeTrue();
        }
        $reply=executeFixtureScript($transport, 'return {tostring(redis.call("STRLEN",KEYS[1]))}',[$key],[],false);
        $bytes=(int)$reply[0];
        expect($bytes)->toBeGreaterThan(512);
        $restricted = new RedisAtomicBackend($executor,$space,new RedisBackendOptions(
            maxLogEntries:64,maxRecordBytes:$bytes-1,maxBatchBytes:1048576,
        ));
        $exact = new RedisAtomicBackend($executor,$space,new RedisBackendOptions(
            maxLogEntries:64,maxRecordBytes:$bytes,maxBatchBytes:1048576,
        ));
        $before=$capture();

        // The exact-bound reader proves the state is valid and preserved.
        expect($exact->inspect($log->key,$old)->remaining)->toBe(24);
        expect(fn()=> $exact->inspect($log->key,$replacement))
            ->toThrow(\Componenta\RateLimiter\Exception\PolicyMismatchException::class);
        foreach ([$old,$replacement] as $policy) {
            expect(fn()=> $restricted->inspect($log->key,$policy))
                ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
            expect(fn()=> $restricted->consume($log->key,$policy,1))
                ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
            expect(fn()=> $restricted->reset($log->key,$policy))
                ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
            expect($capture())->toBe($before);
        }
        if (getenv('REDIS_ATOMIC')==='1') {
            // The first member denies, but the second member must still
            // be examined up to the configured resource boundary.
            expect(fn()=> $restricted->consumeMany(new RateLimitBatch($fixed,$log)))
                ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
            expect($capture())->toBe($before);
        }

        // Expiration alone cannot justify treating an unexamined record
        // as absent. Controlled logical time keeps its physical TTL alive.
        $clock->ms += 10000;
        expect(fn()=> $restricted->inspect($log->key,$replacement))
            ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
        expect($capture())->toBe($before);
        expect($exact->inspect($log->key,$replacement)->remaining)->toBe(3);
        expect($exact->consume($log->key,$replacement,1)->accepted)->toBeTrue();
        expect($restricted->inspect($log->key,$replacement)->remaining)->toBe(2);
        expect($restricted->inspect($fixed->key,$fixed->policy)->remaining)->toBe(0);
    } finally {
        cleanLogBudget($transport,$space,$charges);
    }
});


test('atomic counter snapshots observe the same aligned boundary across window rollover', function (): void {
    [$backend, $clock, $transport, $space] = logBudgetFixture(1024, 4096);
    $a = RateLimitCharge::from('aligned', 'a', new SlidingWindowCounterPolicy(4, 100), 4);
    $b = RateLimitCharge::from('aligned', 'b', new SlidingWindowCounterPolicy(5, 100), 2);
    $charges = [$a, $b];

    try {
        $clock->ms += (100 - $clock->ms % 100) % 100;
        expect($backend->consume($a->key, $a->policy, 2)->accepted)->toBeTrue();
        $clock->ms += 120;
        expect($backend->consume($b->key, $b->policy, 2)->accepted)->toBeTrue();

        $before = logBudgetState($transport, $space, $charges);
        $result = $backend->consumeMany(new RateLimitBatch($a, $b));
        expect($result->accepted)->toBeFalse()
            ->and($result->retryAfterMilliseconds)->toBe(80)
            ->and(array_map(static fn ($s) => [$s->remaining, $s->resetAfterMilliseconds], $result->snapshots))
            ->toBe([[2, 80], [3, 180]]);
        expect(logBudgetState($transport, $space, $charges))->toBe($before);

        $clock->ms += 80;
        $result = $backend->consumeMany(new RateLimitBatch($a, $b));
        expect($result->accepted)->toBeTrue()
            ->and(array_map(static fn ($s) => [$s->remaining, $s->resetAfterMilliseconds], $result->snapshots))
            ->toBe([[0, 200], [1, 200]]);
    } finally {
        cleanLogBudget($transport, $space, $charges);
    }
});


test('optimized exact-log transitions preserve canonical bytes and deadlines across weighted expiry and coalescing', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $clock = new TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $transport = new RedisSocketExecutor($endpoint);
    $executor = new ControlledRedisClock($transport, $clock);
    $space = new RedisKeyspace('log-wire-equivalence:' . bin2hex(random_bytes(12)));
    $backend = new RedisBackend($executor, $space);
    $policy = new SlidingWindowLogPolicy(100, 31);
    $key = BucketKey::from('log-wire', 'weighted');
    $redisKey = $space->key($key->digest);
    $capture = static fn (): array => executeFixtureScript($transport, 
        'local raw=redis.call("GET",KEYS[1]); return {raw and redis.sha1hex(raw) or "absent",string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}',
        [$redisKey], [], false,
    );
    $random = new Random\Randomizer(new Random\Engine\Mt19937(617799));
    $journal = [];
    try {
        for ($i = 0; $i < 700; ++$i) {
            $clock->ms += $i % 5 === 0 ? 0 : $random->getInt(0, 12);
            $cost = $random->getInt(1, 100);
            $before = $capture();
            // The reference keeps an independent map of timestamp => cost.
            // Expired entries affect neither quota nor retry, but inspection
            // and rejection must leave the physical record untouched.
            $live = array_filter($journal, static fn (int $at): bool => $clock->ms - $at < 31, ARRAY_FILTER_USE_KEY);
            $remaining = 100 - array_sum($live);
            $reset = $live === [] ? 0 : array_key_last($live) + 31 - $clock->ms;
            $snapshot = $backend->inspect($key, $policy);
            expect([$snapshot->remaining, $snapshot->resetAfterMilliseconds])->toBe([$remaining, $reset]);
            expect($capture())->toBe($before);

            $result = $backend->consume($key, $policy, $cost);
            if ($cost > $remaining) {
                $needed = $cost - $remaining;
                $retry = 0;
                foreach ($live as $at => $weight) {
                    $needed -= $weight;
                    if ($needed <= 0) {
                        $retry = $at + 31 - $clock->ms;
                        break;
                    }
                }
                expect([$result->accepted, $result->snapshot->remaining, $result->snapshot->resetAfterMilliseconds, $result->retryAfterMilliseconds])
                    ->toBe([false, $remaining, $reset, $retry]);
                expect($capture())->toBe($before);
            } else {
                $journal = $live;
                $journal[$clock->ms] = ($journal[$clock->ms] ?? 0) + $cost;
                $fields = ['1', 'log', $policy->fingerprint, '100', '31', '0', (string) $clock->ms, (string) ($clock->ms + 31)];
                foreach ($journal as $at => $weight) {
                    $fields[] = (string) $at;
                    $fields[] = (string) $weight;
                }
                expect([$result->accepted, $result->snapshot->remaining, $result->snapshot->resetAfterMilliseconds, $result->retryAfterMilliseconds])
                    ->toBe([true, $remaining - $cost, 31, 0]);
                expect($capture())->toBe([sha1(implode('|', $fields)), (string) ($clock->ms + 31)]);
            }
        }
        // Reset validates the record without materializing its journal.
        $backend->reset($key, $policy);
        expect($capture())->toBe(['absent', '-2']);
    } finally {
        executeFixtureScript($transport, 'return {tostring(redis.call("DEL",KEYS[1]))}', [$redisKey], [], true);
    }
});


test('weighted prefix retry search preserves exact deadlines for unit, intermediate and full charges', function (): void {
    [$backend, $clock] = controlledFixture();
    $key = BucketKey::from('log-prefix', 'weighted');
    $weights = array_map(static fn (int $i): int => 1 + $i % 7, range(0, 128));
    $capacity = array_sum($weights) + 2;
    $window = 256;
    $policy = new SlidingWindowLogPolicy($capacity, $window);
    $history = [];
    $assertDenied = static function (array $journal, array $costs) use ($backend, $clock, $key, $policy, $capacity, $window): void {
        $remaining = $capacity - array_sum($journal);
        $reset = array_key_last($journal) + $window - $clock->ms;
        foreach ($costs as $cost) {
            $deficit = $cost - $remaining;
            if ($deficit <= 0) {
                throw new LogicException('Expected a denial fixture.');
            }
            $retry = 0;
            foreach ($journal as $at => $weight) {
                $deficit -= $weight;
                if ($deficit <= 0) {
                    $retry = $at + $window - $clock->ms;
                    break;
                }
            }
            $result = $backend->consume($key, $policy, $cost);
            expect([$result->accepted, $result->snapshot->remaining, $result->snapshot->resetAfterMilliseconds, $result->retryAfterMilliseconds])
                ->toBe([false, $remaining, $reset, $retry]);
        }
    };
    try {
        foreach ($weights as $weight) {
            ++$clock->ms;
            expect($backend->consume($key, $policy, $weight)->accepted)->toBeTrue();
            $history[$clock->ms] = $weight;
        }
        // Unit charges merge into the last pair without a numeric index.
        for ($i = 0; $i < 2; ++$i) {
            expect($backend->consume($key, $policy, 1)->accepted)->toBeTrue();
            ++$history[$clock->ms];
        }
        $prefix = 0;
        $costs = [1, $capacity - 1, $capacity];
        foreach ($history as $weight) {
            $prefix += $weight;
            $costs[] = $prefix;
            if ($prefix < $capacity) {
                $costs[] = $prefix + 1;
            }
        }
        $assertDenied($history, array_unique($costs));

        // Expire exactly 64 entries. Prefixes must be relative to the live
        // suffix, not the physical history that remains in Redis.
        $clock->ms = array_keys($history)[63] + $window;
        $history = array_filter($history, static fn (int $at): bool => $at + $window > $clock->ms, ARRAY_FILTER_USE_KEY);
        $free = $capacity - array_sum($history);
        $assertDenied($history, [$free + 1, $free + 2, $capacity - 1, $capacity]);
        expect($backend->consume($key, $policy, $free)->accepted)->toBeTrue();
        $history[$clock->ms] = $free;
        $assertDenied($history, [1, 2, 3, intdiv($capacity, 2), $capacity - 1, $capacity]);
        expect($backend->inspect($key, $policy)->remaining)->toBe(0);
    } finally {
        $backend->reset($key, $policy);
    }
});


test('weighted retry index retains only the necessary prefix and still validates every physical pair', function (): void {
    [$backend, $clock, $transport, $space] = logBudgetFixture(1024, 4096);
    $source = file_get_contents(__DIR__ . '/../resources/lua/transition.lua');
    if ($source === false || ($end = strpos($source, 'local requests, seen = {}, {}')) === false) {
        throw new LogicException('Missing production decoder boundary.');
    }
    // Read-only probe of the actual decoder. Inspect its memory-relevant
    // invariant without returning arbitrary journal bytes through RESP.
    $probe = substr($source, 0, $end) . <<<'LUA'
local p=policy(ARGV[7],ARGV[8],number(ARGV[9]),number(ARGV[10]),number(ARGV[11]))
local cost=number(ARGV[12])
local s,e=decode(redis.call("GET",KEYS[1]),maxBatchLog,p,cost,true)
if not s then return {"error",e} end
local entries=s.entries
return {"ok",dec(s.logCount),dec(s.liveCount),dec(entries and #entries/2 or 0),
    dec(entries and entries[#entries] or 0),s.reverseRetry and "1" or "0"}
LUA;
    $executor = new ControlledRedisClock($transport, $clock);
    $weights = array_map(static fn (int $i): int => 1 + $i % 7, range(0, 511));
    $capacity = array_sum($weights);
    $window = 1024;
    $policy = new SlidingWindowLogPolicy($capacity, $window);
    $charge = RateLimitCharge::from('bounded-prefix', 'weighted', $policy);
    $redisKey = $space->key($charge->key->digest);
    $last = $clock->ms;
    $first = $last - count($weights) + 1;
    $fields = ['1', 'log', $policy->fingerprint, (string) $capacity, (string) $window, '0', (string) $last, (string) ($last + $window)];
    foreach ($weights as $i => $weight) {
        $fields[] = (string) ($first + $i);
        $fields[] = (string) $weight;
    }
    $write = static function (array $fields) use ($transport, $redisKey, $last, $window): void {
        expect(executeFixtureScript($transport, 'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}',
            [$redisKey], [implode('|', $fields), (string) ($last + $window)], true))->toBe(['ok']);
    };
    try {
        $write($fields);
        foreach ([0, 100, 511] as $expired) {
            $clock->ms = $expired === 0 ? $last : $first + $expired - 1 + $window;
            $live = array_slice($weights, $expired);
            $remaining = $capacity - array_sum($live);
            foreach (array_unique([1, 2, 8, 64, intdiv($capacity, 2), $capacity - 33, $capacity - 32,
                $capacity - 8, $capacity - 1, $capacity,
                min($capacity, $remaining + 1), min($capacity, $remaining + 2)]) as $cost) {
                $sum = $count = 0;
                $reverse = $cost >= 256 && $cost < $capacity && $capacity - $cost <= 32;
                if ($cost > 1 && $cost < $capacity && !$reverse) {
                    foreach ($live as $weight) {
                        ++$count;
                        $sum += $weight;
                        if ($sum >= $cost) {
                            break;
                        }
                    }
                }
                $args = ['consume', '1024', '65536', '1048576', '86400000', '4096',
                    'log', $policy->fingerprint, (string) $capacity, (string) $window, '0', (string) $cost];
                expect(executeFixtureScript($executor, $probe, [$redisKey], $args, false))->toBe([
                    'ok', '512', (string) count($live), (string) $count, (string) $sum, $reverse ? '1' : '0',
                ]);
                if ($cost > $remaining) {
                    $deficit = $cost - $remaining;
                    $retry = 0;
                    foreach ($live as $i => $weight) {
                        $deficit -= $weight;
                        if ($deficit <= 0) {
                            $retry = $first + $expired + $i + $window - $clock->ms;
                            break;
                        }
                    }
                    $result = $backend->consume($charge->key, $policy, $cost);
                    expect([$result->accepted, $result->snapshot->remaining, $result->retryAfterMilliseconds])
                        ->toBe([false, $remaining, $retry]);
                }
            }
        }
        // Neither the bounded prefix nor a short reverse search can
        // bypass validation of any physical entry.
        $clock->ms = $last;
        foreach ([9, array_key_last($fields)] as $corruptAt) {
            $damaged = $fields;
            $damaged[$corruptAt] = '0';
            $write($damaged);
            $before = logBudgetState($transport, $space, [$charge]);
            foreach ([2, $capacity - 1] as $cost) {
                expect(fn () => $backend->consume($charge->key, $policy, $cost))
                    ->toThrow(\Componenta\RateLimiter\Exception\InvalidStoredStateException::class);
                expect(logBudgetState($transport, $space, [$charge]))->toBe($before);
            }
        }
    } finally {
        cleanLogBudget($transport, $space, [$charge]);
    }
});


test('a denied mixed batch releases debit plans but continues validating and computing retry', function (): void {
    [$backend, $clock, $transport, $space] = logBudgetFixture(1024, 4096);
    $source = file_get_contents(__DIR__ . '/../resources/lua/transition.lua');
    if ($source === false) {
        throw new LogicException('Missing production Lua script.');
    }
    // Probe the actual production path before the final response/write stage.
    // These are resource/ownership assertions, not a second implementation.
    $needle = 'local accepted=maxRetry==0';
    if (substr_count($source, $needle) !== 1) {
        throw new LogicException('Missing production planning boundary.');
    }
    $probe = str_replace($needle, <<<'LUA'
if maxRetry>0 then
    for _,p in ipairs(plans) do
        if p.payload~=nil or p.after~=nil or p.afterReset~=nil then
            return {"error","state"}
        end
    end
end
local accepted=maxRetry==0
LUA, $source);
    $executor = new ControlledRedisClock($transport, $clock);
    $clock->ms += (20 - $clock->ms % 20) % 20;
    $policies = [
        new FixedWindowPolicy(1, 100),
        new FixedWindowPolicy(10, 100),
        new SlidingWindowLogPolicy(10, 100),
        new SlidingWindowCounterPolicy(10, 20),
        new TokenBucketPolicy(10, 1, 10),
        new GcraPolicy(10, 1, 10),
        new SlidingWindowLogPolicy(4, 200),
    ];
    $charges = [];
    foreach ($policies as $i => $policy) {
        $charges[] = new RateLimitCharge(BucketKey::from('discard-plan', (string) $i), $policy, $i === 6 ? 4 : 1);
    }
    try {
        expect($backend->consume($charges[0]->key, $policies[0], 1)->accepted)->toBeTrue();
        expect($backend->consume($charges[2]->key, $policies[2], 2)->accepted)->toBeTrue();
        expect($backend->consume($charges[6]->key, $policies[6], 4)->accepted)->toBeTrue();
        $clock->ms += 1;
        $before = logBudgetState($transport, $space, $charges);
        foreach ([
            $charges,
            array_reverse($charges),
            [$charges[1], $charges[2], $charges[0], ...array_slice($charges, 3)],
        ] as $ordered) {
            $keys = [];
            $args = ['consume', '1024', '65536', '1048576', '86400000', '4096'];
            $expected = ['ok', '0', '199'];
            foreach ($ordered as $charge) {
                $p = $charge->policy;
                $keys[] = $space->key($charge->key->digest);
                $snapshot = $backend->inspect($charge->key, $p);
                $expected[] = (string) $snapshot->remaining;
                $expected[] = (string) $snapshot->resetAfterMilliseconds;
                [$algorithm, $period, $rate] = match (true) {
                    $p instanceof FixedWindowPolicy => ['fixed', $p->windowMilliseconds, 0],
                    $p instanceof SlidingWindowLogPolicy => ['log', $p->windowMilliseconds, 0],
                    $p instanceof SlidingWindowCounterPolicy => ['counter', $p->windowMilliseconds, 0],
                    $p instanceof TokenBucketPolicy => ['token', $p->refillTokens, $p->refillPeriodMilliseconds],
                    $p instanceof GcraPolicy => ['gcra', $p->refillTokens, $p->refillPeriodMilliseconds],
                };
                array_push($args, $algorithm, $p->fingerprint, (string) $p->capacity, (string) $period, (string) $rate, (string) $charge->cost);
            }
            expect(executeFixtureScript($executor, $probe, $keys, $args, true))->toBe($expected);
            $result = $backend->consumeMany(new RateLimitBatch(...$ordered));
            expect([$result->accepted, $result->retryAfterMilliseconds])->toBe([false, 199]);
            expect(logBudgetState($transport, $space, $charges))->toBe($before);
        }

        // A corrupt late journal is still validated after an earlier denial.
        $logKey = $space->key($charges[2]->key->digest);
        expect(executeFixtureScript($transport, 'local raw=redis.call("GET",KEYS[1]); redis.call("SET",KEYS[1],string.sub(raw,1,-2).."0","KEEPTTL"); return {"ok"}', [$logKey], [], true))->toBe(['ok']);
        $damaged = logBudgetState($transport, $space, $charges);
        expect(fn () => $backend->consumeMany(new RateLimitBatch(...$charges)))
            ->toThrow(\Componenta\RateLimiter\Exception\InvalidStoredStateException::class);
        expect(logBudgetState($transport, $space, $charges))->toBe($damaged);
    } finally {
        cleanLogBudget($transport, $space, $charges);
    }
});


test('near-full exact log retries cover maximum decimal fields and threshold boundaries', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $clock = new TestClock();
    $transport = new RedisSocketExecutor($endpoint);
    $executor = new ControlledRedisClock($transport, $clock);
    $space = new RedisKeyspace('suffix-boundary:' . bin2hex(random_bytes(12)));
    $backend = new RedisBackend($executor, $space);
    $maximum = 4503599627370495;
    $last = $maximum - 4096;
    $window = 1024;
    $policy = new SlidingWindowLogPolicy($maximum, $window);
    $key = BucketKey::from('suffix', 'ceiling');
    $redisKey = $space->key($key->digest);
    $capture = static fn (): array => executeFixtureScript($transport, 
        'local raw=redis.call("GET",KEYS[1]); return {redis.sha1hex(raw),string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}',
        [$redisKey], [], false,
    );
    try {
        foreach ([1, 2, 33, 34, 256] as $count) {
            // The first weight and all timestamps can be 16-digit numbers.
            // Many unit weights make the reverse threshold+1 bound exact.
            $first = $last - $count + 1;
            $journal = [];
            $fields = ['1', 'log', $policy->fingerprint, (string) $maximum, (string) $window, '0',
                (string) $last, (string) ($last + $window)];
            for ($i = 0; $i < $count; ++$i) {
                $weight = $i === 0 ? $maximum - $count + 1 : 1;
                $journal[$first + $i] = $weight;
                array_push($fields, (string) ($first + $i), (string) $weight);
            }
            $raw = implode('|', $fields);
            $ttl = (string) ($last + $window);
            expect(executeFixtureScript($transport, 'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}',
                [$redisKey], [$raw, $ttl], true))->toBe(['ok']);
            $before = [sha1($raw), $ttl];
            foreach (array_unique([0, min(1, $count - 1), $count - 1]) as $expired) {
                $clock->ms = $expired === 0 ? $last : $first + $expired - 1 + $window;
                $live = array_filter($journal, static fn (int $at): bool => $at + $window > $clock->ms, ARRAY_FILTER_USE_KEY);
                $remaining = $maximum - array_sum($live);
                foreach ([0, 1, 8, 31, 32, 33] as $threshold) {
                    $cost = $maximum - $threshold;
                    if ($cost <= $remaining) {
                        continue;
                    }
                    $deficit = $cost - $remaining;
                    $retry = 0;
                    foreach ($live as $at => $weight) {
                        $deficit -= $weight;
                        if ($deficit <= 0) {
                            $retry = $at + $window - $clock->ms;
                            break;
                        }
                    }
                    $result = $backend->consume($key, $policy, $cost);
                    expect([$result->accepted, $result->snapshot->remaining, $result->snapshot->resetAfterMilliseconds, $result->retryAfterMilliseconds])
                        ->toBe([false, $remaining, $last + $window - $clock->ms, $retry]);
                    expect($capture())->toBe($before);
                }
            }
        }
        // Once the very large first debit expires, a near-full debit
        // can accept and reuse the validated live bytes without an index.
        $clock->ms = $last - 255 + $window;
        $cost = $maximum - 32;
        // The last 255 entries still consume 255, so this must deny.
        expect($backend->consume($key, $policy, $cost)->accepted)->toBeFalse();
        $clock->ms = $last + $window - 32;
        $accepted = $backend->consume($key, $policy, $cost);
        expect([$accepted->accepted, $accepted->snapshot->remaining])->toBe([true, 0]);
        expect($backend->inspect($key, $policy)->remaining)->toBe(0);
    } finally {
        executeFixtureScript($transport, 'return {tostring(redis.call("DEL",KEYS[1]))}', [$redisKey], [], true);
    }
});


test('near-full suffix retries preserve atomic denial, read budgets and exact accepted bytes after earlier denials', function (): void {
    [$backend, $clock, $transport, $space] = logBudgetFixture(128, 129);
    $last = $clock->ms;
    $policy = new SlidingWindowLogPolicy(512, 128);
    $near = RateLimitCharge::from('suffix-batch', 'near', $policy, 504);
    $early = RateLimitCharge::from('suffix-batch', 'early', new FixedWindowPolicy(1, 10));
    $small = RateLimitCharge::from('suffix-batch', 'small', new SlidingWindowLogPolicy(4, 128));
    $fresh = RateLimitCharge::from('suffix-batch', 'fresh', new FixedWindowPolicy(3, 30));
    $charges = [$early, $fresh, $small, $near];
    $redisKey = $space->key($near->key->digest);
    $fields = ['1', 'log', $policy->fingerprint, '512', '128', '0', (string) $last, (string) ($last + 128)];
    for ($i = 127; $i >= 0; --$i) {
        array_push($fields, (string) ($last - $i), '4');
    }
    $write = static function (array $fields) use ($transport, $redisKey, $last): void {
        expect(executeFixtureScript($transport, 
            'redis.call("SET",KEYS[1],ARGV[1],"PXAT",ARGV[2]); return {"ok"}',
            [$redisKey], [implode('|', $fields), (string) ($last + 128)], true,
        ))->toBe(['ok']);
    };
    $restricted = new RedisAtomicBackend(new ControlledRedisClock($transport, $clock), $space,
        new RedisBackendOptions(maxLogEntries: 128, maxBatchLogEntries: 128));
    $snapshot = static fn ($s): array => [$s->limit, $s->remaining, $s->resetAfterMilliseconds];

    try {
        $write($fields);
        expect($backend->consume($early->key, $early->policy, 1)->accepted)->toBeTrue();
        expect($backend->consume($small->key, $small->policy, 1)->accepted)->toBeTrue();
        $clock->ms = $last + 1;
        $before = logBudgetState($transport, $space, $charges);

        // A physically retained expired prefix still counts toward read
        // work. The exact 129-pair budget permits an ordinary denial;
        // the smaller budget must fail even after the first fixed denial.
        expect(fn () => $restricted->consumeMany(new RateLimitBatch(...$charges)))
            ->toThrow(\Componenta\RateLimiter\Exception\BackendCapacityException::class);
        expect(logBudgetState($transport, $space, $charges))->toBe($before);

        $expected = [
            $early->key->digest => [1, 0, 9],
            $fresh->key->digest => [3, 3, 0],
            $small->key->digest => [4, 3, 127],
            $near->key->digest => [512, 4, 127],
        ];
        foreach ([$charges, array_reverse($charges), [$fresh, $early, $near, $small]] as $ordered) {
            $result = $backend->consumeMany(new RateLimitBatch(...$ordered));
            expect([$result->accepted, $result->retryAfterMilliseconds])->toBe([false, 125]);
            expect(array_map($snapshot, $result->snapshots))->toBe(
                array_map(static fn (RateLimitCharge $c): array => $expected[$c->key->digest], $ordered),
            );
            expect(logBudgetState($transport, $space, $charges))->toBe($before);
        }

        // Even when a prior bucket denied and no write payload is needed,
        // both an expired first pair and the last pair must be validated.
        foreach ([9, array_key_last($fields)] as $position) {
            $corrupt = $fields;
            $corrupt[$position] = '0';
            $write($corrupt);
            $damaged = logBudgetState($transport, $space, $charges);
            expect(fn () => $backend->consumeMany(new RateLimitBatch(...$charges)))
                ->toThrow(\Componenta\RateLimiter\Exception\InvalidStoredStateException::class);
            expect(logBudgetState($transport, $space, $charges))->toBe($damaged);
        }
        $write($fields);
        expect(logBudgetState($transport, $space, $charges))->toBe($before);

        // The near-full charge is still ineligible one millisecond before
        // its exact retry. All other eligible debits must remain unspent.
        $clock->ms = $last + 125;
        $result = $backend->consumeMany(new RateLimitBatch(...$charges));
        expect([$result->accepted, $result->retryAfterMilliseconds])->toBe([false, 1]);
        expect(array_map($snapshot, $result->snapshots))->toBe([
            [1, 1, 0], [3, 3, 0], [4, 3, 3], [512, 500, 3],
        ]);
        expect(logBudgetState($transport, $space, $charges))->toBe($before);

        $clock->ms = $last + 126;
        $result = $backend->consumeMany(new RateLimitBatch(...$charges));
        expect([$result->accepted, $result->retryAfterMilliseconds])->toBe([true, 0]);
        expect(array_map($snapshot, $result->snapshots))->toBe([
            [1, 0, 10], [3, 2, 30], [4, 2, 128], [512, 0, 128],
        ]);

        // The exact validated surviving suffix must be reused, not the
        // original physical prefix or a reconstructed retry index.
        $now = $clock->ms;
        $deadline = (string) ($now + 128);
        $expectedNear = implode('|', [
            '1', 'log', $policy->fingerprint, '512', '128', '0', (string) $now, $deadline,
            (string) ($last - 1), '4', (string) $last, '4', (string) $now, '504',
        ]);
        $state = logBudgetState($transport, $space, $charges);
        expect(array_slice($state, -2))->toBe([sha1($expectedNear), $deadline]);
        foreach ([1, 3, 5, 7] as $at) {
            expect($state[$at])->toBe($deadline);
        }
    } finally {
        cleanLogBudget($transport, $space, $charges);
    }
});


test('different aligned windows share one actual Redis observation across repeated rollovers', function (): void {
    [$backend, $clock, $transport, $space] = logBudgetFixture(1024, 4096);
    $windows = [7, 60, 100, 101, 128, 240];
    $charges = array_map(static fn (int $window): RateLimitCharge => RateLimitCharge::from(
        'mixed-clock-phase', (string) $window, new SlidingWindowCounterPolicy(3, $window), 2,
    ), $windows);
    $memory = new InMemoryBackend($clock, count($charges), 1024);
    try {
        foreach ([0, 0, 1, 6, 53, 40, 1, 27, 112, 240, 1, 300, 0, 701] as $advance) {
            $clock->ms += $advance;
            $ordered = $advance % 2 === 0 ? $charges : array_reverse($charges);
            $batch = new RateLimitBatch(...$ordered);
            $before = logBudgetState($transport, $space, $charges);
            $expected = $memory->consumeMany($batch);
            $actual = $backend->consumeMany($batch);
            expect(serialize($actual))->toBe(serialize($expected));
            foreach ($ordered as $i => $charge) {
                $s = $actual->snapshots[$i];
                $window = $charge->policy->windowMilliseconds;
                if ($s->resetAfterMilliseconds > 0) {
                    $boundary = $window - $clock->ms % $window;
                    expect($s->resetAfterMilliseconds === $boundary || $s->resetAfterMilliseconds === $window + $boundary)->toBeTrue();
                }
            }
            if (!$actual->accepted) {
                expect(logBudgetState($transport, $space, $charges))->toBe($before);
            }
        }
    } finally {
        cleanLogBudget($transport, $space, $charges);
    }
});


test('real single counter observations remain valid at both feasible time boundaries', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $m = 4503599627370495;
    $transport = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('phase-range-real:' . bin2hex(random_bytes(12)));
    $options = new RedisBackendOptions(maxRecoveryHorizonMilliseconds: $m);

    foreach ([intdiv($m, 2), 1000000000000000] as $i => $window) {
        $clock = new TestClock();
        $executor = new ControlledRedisClock($transport, $clock);
        $redis = new RedisBackend($executor, $space, $options);
        $memory = new InMemoryBackend($clock, 1, 1);
        $policy = new SlidingWindowCounterPolicy(1, $window);
        $key = BucketKey::from('phase-range-real', (string) $i);
        $charge = new RateLimitCharge($key, $policy);
        $maximum = $m - 2 * $window;
        $first = $i === 0 ? 0 : $window - 1;
        try {
            // These huge recovery horizons keep physical TTLs safely in
            // the future even when the controlled observation is near epoch.
            $clock->ms = $first;
            expect(serialize($redis->consume($key, $policy, 1)))
                ->toBe(serialize($memory->consume($key, $policy, 1)));
            $times = $i === 0
                ? [0, 1]
                : [$window, 2 * $window - 1, 2 * $window, $maximum];
            foreach ($times as $now) {
                $clock->ms = $now;
                expect(serialize($redis->inspect($key, $policy)))
                    ->toBe(serialize($memory->inspect($key, $policy)));
                expect(serialize($redis->consume($key, $policy, 1)))
                    ->toBe(serialize($memory->consume($key, $policy, 1)));
            }
            $before = logBudgetState($transport, $space, [$charge]);
            $clock->ms = $maximum + 1;
            expect(fn () => $redis->consume($key, $policy, 1))
                ->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
            expect(fn () => $redis->inspect($key, $policy))
                ->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
            expect(logBudgetState($transport, $space, [$charge]))->toBe($before);
            $clock->ms = $maximum;
            expect(serialize($redis->inspect($key, $policy)))
                ->toBe(serialize($memory->inspect($key, $policy)));
        } finally {
            cleanLogBudget($transport, $space, [$charge]);
        }
    }
});

test('real atomic counter batch admits its exact largest shared horizon and rejects the next tick', function (): void {
    if (getenv('REDIS_ATOMIC') !== '1') {
        test()->markTestSkipped('Requires Redis 8.4+.');
    }
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $m = 4503599627370495;
    $clock = new TestClock();
    $transport = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('phase-range-atomic:' . bin2hex(random_bytes(12)), 'test');
    $redis = new RedisAtomicBackend(new ControlledRedisClock($transport, $clock), $space,
        new RedisBackendOptions(maxRecoveryHorizonMilliseconds: $m));
    $memory = new InMemoryBackend($clock, 3, 1);

    // Use large coprime counter windows plus an even larger fixed horizon.
    // The true upper bound must come from the entire request, not just
    // the counters that expose an aligned phase.
    $maximum = 2000000000123;
    $a = RateLimitCharge::from('phase-range-atomic', 'a', new SlidingWindowCounterPolicy(2, 1000000000039));
    $b = RateLimitCharge::from('phase-range-atomic', 'b', new SlidingWindowCounterPolicy(2, 1000000000061));
    $c = RateLimitCharge::from('phase-range-atomic', 'c', new FixedWindowPolicy(1, $m - $maximum));
    $charges = [$a, $b, $c];
    try {
        $clock->ms = $maximum;
        foreach ([$charges, array_reverse($charges)] as $ordered) {
            $batch = new RateLimitBatch(...$ordered);
            $expected = $memory->consumeMany($batch);
            $actual = $redis->consumeMany($batch);
            expect(serialize($actual))->toBe(serialize($expected));
        }
        $before = logBudgetState($transport, $space, $charges);
        $clock->ms = $maximum + 1;
        expect(fn () => $redis->consumeMany(new RateLimitBatch(...$charges)))
            ->toThrow(\Componenta\RateLimiter\Exception\ClockRegressionException::class);
        expect(logBudgetState($transport, $space, $charges))->toBe($before);
        $clock->ms = $maximum;
        foreach ($charges as $charge) {
            expect(serialize($redis->inspect($charge->key, $charge->policy)))
                ->toBe(serialize($memory->inspect($charge->key, $charge->policy)));
        }
    } finally {
        cleanLogBudget($transport, $space, $charges);
    }
});
