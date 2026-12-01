<?php

declare(strict_types=1);

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Exception\BackendFailureException;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\{RedisBackend,RedisKeyspace};
use Componenta\RateLimiter\Redis\Internal\RespConnection;
use Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor;

test('read-only replica refuses every quota operation and promotion preserves replicated debits', function (): void {
    $configured=getenv('REDIS_REPLICATION_NODES');
    if ($configured===false || $configured==='' || getenv('REDIS_TEST_ADMIN')!=='1') {
        test()->markTestSkipped('Requires disposable primary and replica with admin tests enabled.');
    }
    [$primaryNode,$replicaNode]=explode(',',$configured);
    $primary=new RespConnection('tcp://' . $primaryNode,1.0,2.0);
    $replica=new RespConnection('tcp://' . $replicaNode,1.0,2.0);
    $space=new RedisKeyspace('replication:' . bin2hex(random_bytes(8)));
    $leader=new RedisBackend(new RedisSocketExecutor($primaryNode),$space);
    $follower=new RedisBackend(new RedisSocketExecutor($replicaNode),$space);
    $key=BucketKey::from('replica','subject');
    $redisKey=$space->key($key);
    $policy=new FixedWindowPolicy(3,60000);
    expect($leader->consume($key,$policy,2)->accepted)->toBeTrue();
    $state=$primary->request(['GET',$redisKey]);
    expect(is_string($state))->toBeTrue();
    $deadline=hrtime(true)+5_000_000_000;
    do {
        $copied=$replica->request(['GET',$redisKey]);
        if ($copied===$state) { break; }
        usleep(10000);
    } while (hrtime(true)<$deadline);
    expect($copied)->toBe($state);
    expect(fn()=> $follower->inspect($key,$policy))->toThrow(BackendFailureException::class);
    expect(fn()=> $follower->consume($key,$policy,2))->toThrow(BackendFailureException::class);
    expect(fn()=> $follower->consume($key,$policy,1))->toThrow(BackendFailureException::class);
    expect(fn()=> $follower->reset($key,$policy))->toThrow(BackendFailureException::class);
    expect($replica->request(['GET',$redisKey]))->toBe($state);
    // Controlled role reversal only after exact state replication was observed.
    // No application writes are sent during the role transition.
    expect($replica->request(['REPLICAOF','NO','ONE']))->toBe('OK');
    $colon=strrpos($replicaNode,':');
    expect($primary->request(['REPLICAOF',substr($replicaNode,0,$colon),substr($replicaNode,$colon+1)]))->toBe('OK');
    expect(fn()=> $leader->inspect($key,$policy))->toThrow(BackendFailureException::class);
    expect($follower->inspect($key,$policy)->remaining)->toBe(1);
    expect($follower->consume($key,$policy,1)->accepted)->toBeTrue();
    expect($follower->consume($key,$policy,1)->accepted)->toBeFalse();
    expect($follower->inspect($key,$policy)->remaining)->toBe(0);
    $follower->reset($key,$policy);
});
