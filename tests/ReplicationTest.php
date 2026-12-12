<?php

declare(strict_types=1);

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Exception\BackendFailureException;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\RedisBackend;
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\Internal\RespConnection;
use Componenta\Redis\Transport\RedisSocketExecutor;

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
    $redisKey=$space->key($key->digest);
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


test('a debit acknowledged by an isolated primary can be lost when a stale replica is promoted', function (): void {
    $configured=getenv('REDIS_REPLICATION_NODES');
    if ($configured===false || $configured==='' || getenv('REDIS_TEST_ADMIN')!=='1') {
        test()->markTestSkipped('Requires disposable primary and replica with admin tests enabled.');
    }
    [$oldPrimary,$oldReplica]=explode(',',$configured);
    // Previous controlled role reversal may have run; establish the role
    // order explicitly and isolate the follower before submitting the debit.
    $primary=new RespConnection('tcp://' . $oldPrimary,1.0,2.0);
    $replica=new RespConnection('tcp://' . $oldReplica,1.0,2.0);
    expect($primary->request(['REPLICAOF','NO','ONE']))->toBe('OK');
    // Keep the replica read-only but unable to receive the new write.
    expect($replica->request(['REPLICAOF','127.0.0.1','1']))->toBe('OK');
    $space=new RedisKeyspace('unreplicated:' . bin2hex(random_bytes(8)));
    $key=BucketKey::from('replica','lost-debit');
    $policy=new FixedWindowPolicy(2,60000);
    $leader=new RedisBackend(new RedisSocketExecutor($oldPrimary),$space);
    $follower=new RedisBackend(new RedisSocketExecutor($oldReplica),$space);
    expect($leader->consume($key,$policy,2)->accepted)->toBeTrue();
    expect($leader->inspect($key,$policy)->remaining)->toBe(0);
    expect($replica->request(['GET',$space->key($key->digest)]))->toBeNull();
    // Fence the old primary by demoting it, then promote the stale replica.
    // This is a deterministic model of lost replication, not automatic
    // Sentinel/Cluster failover or a guarantee against split-brain.
    $colon=strrpos($oldReplica,':');
    expect($primary->request(['REPLICAOF',substr($oldReplica,0,$colon),substr($oldReplica,$colon+1)]))->toBe('OK');
    expect($replica->request(['REPLICAOF','NO','ONE']))->toBe('OK');
    expect(fn()=> $leader->inspect($key,$policy))->toThrow(BackendFailureException::class);
    expect($follower->inspect($key,$policy)->remaining)->toBe(2);
    expect($follower->consume($key,$policy,2)->accepted)->toBeTrue();
    $follower->reset($key,$policy);
});
