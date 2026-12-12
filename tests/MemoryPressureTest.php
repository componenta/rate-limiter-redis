<?php

declare(strict_types=1);

use Componenta\RateLimiter\{RateLimitBatch,RateLimitCharge};
use Componenta\RateLimiter\Exception\BackendCapacityException;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\RedisAtomicBackend;
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\Internal\RespConnection;
use Componenta\Redis\Transport\RedisSocketExecutor;

test('noeviction memory pressure rejects writes without modifying active quotas', function (): void {
    $endpoint=getenv('REDIS_ENDPOINT');
    if ($endpoint===false || $endpoint==='' || getenv('REDIS_TEST_ADMIN')!=='1') {
        test()->markTestSkipped('Requires disposable Redis and explicit admin opt-in.');
    }
    $admin=new RespConnection('tcp://' . $endpoint,1.0,2.0);
    $memory=$admin->request(['CONFIG','GET','maxmemory']);
    $eviction=$admin->request(['CONFIG','GET','maxmemory-policy']);
    expect(is_array($memory) && is_string($memory[1]))->toBeTrue();
    expect(is_array($eviction) && is_string($eviction[1]))->toBeTrue();
    $space=new RedisKeyspace('pressure:' . bin2hex(random_bytes(8)));
    $backend=new RedisAtomicBackend(new RedisSocketExecutor($endpoint),$space);
    $a=RateLimitCharge::from('pressure','a',new FixedWindowPolicy(3,60000));
    $b=RateLimitCharge::from('pressure','b',new FixedWindowPolicy(3,60000));
    $keyA=$space->key($a->key->digest);
    $keyB=$space->key($b->key->digest);
    try {
        expect($admin->request(['CONFIG','SET','maxmemory-policy','noeviction']))->toBe('OK');
        expect($backend->consume($a->key,$a->policy,1)->accepted)->toBeTrue();
        expect($backend->consume($b->key,$b->policy,1)->accepted)->toBeTrue();
        $beforeA=$admin->request(['GET',$keyA]);
        $beforeB=$admin->request(['GET',$keyB]);
        expect($admin->request(['CONFIG','SET','maxmemory','1']))->toBe('OK');
        expect(fn()=> $backend->consume($a->key,$a->policy,1))->toThrow(BackendCapacityException::class);
        expect(fn()=> $backend->inspect($a->key,$a->policy))->toThrow(BackendCapacityException::class);
        if (getenv('REDIS_ATOMIC')==='1') {
            expect(fn()=> $backend->consumeMany(new RateLimitBatch($a,$b)))->toThrow(BackendCapacityException::class);
        }
        expect($admin->request(['GET',$keyA]))->toBe($beforeA);
        expect($admin->request(['GET',$keyB]))->toBe($beforeB);
    } finally {
        $admin->request(['CONFIG','SET','maxmemory',$memory[1]]);
        $admin->request(['CONFIG','SET','maxmemory-policy',$eviction[1]]);
        $backend->reset($a->key,$a->policy);
        $backend->reset($b->key,$b->policy);
    }
});
