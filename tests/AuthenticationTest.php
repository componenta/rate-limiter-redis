<?php

declare(strict_types=1);

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Exception\BackendFailureException;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\{RedisBackend,RedisKeyspace};
use Componenta\RateLimiter\Redis\Internal\RespConnection;
use Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor;

test('authenticated restricted Redis users cannot modify unauthorized quotas', function (): void {
    $endpoint=getenv('REDIS_ENDPOINT');
    if ($endpoint===false || $endpoint==='' || getenv('REDIS_TEST_ADMIN')!=='1') {
        test()->markTestSkipped('Requires disposable Redis and admin opt-in.');
    }
    $admin=new RespConnection('tcp://' . $endpoint,1.0,2.0);
    $user='rl-' . bin2hex(random_bytes(8));
    $password=bin2hex(random_bytes(16));
    $space=new RedisKeyspace($user);
    $key=BucketKey::from('acl','user');
    $policy=new FixedWindowPolicy(3,60000);
    try {
        expect($admin->request(['ACL','SETUSER',$user,'on','>' . $password,'~' . $user . ':*',
            '+eval','+evalsha','+time','+strlen','+get','+pexpiretime','+set','+del']))->toBe('OK');
        $executor=new RedisSocketExecutor($endpoint,username:$user,password:$password);
        $backend=new RedisBackend($executor,$space);
        expect($backend->consume($key,$policy,1)->accepted)->toBeTrue();
        expect($backend->inspect($key,$policy)->remaining)->toBe(2);
        $unauthorized=new RedisBackend($executor,new RedisKeyspace('foreign-' . $user));
        expect(fn()=> $unauthorized->consume($key,$policy,1))->toThrow(BackendFailureException::class);
        expect($admin->request(['ACL','SETUSER',$user,'-set','-del']))->toBe('OK');
        expect(fn()=> $backend->consume($key,$policy,1))->toThrow(BackendFailureException::class);
        expect(fn()=> $backend->reset($key,$policy))->toThrow(BackendFailureException::class);
        expect($backend->inspect($key,$policy)->remaining)->toBe(2);
        $executor->close();
        expect($backend->inspect($key,$policy)->remaining)->toBe(2);
        $wrong=new RedisBackend(new RedisSocketExecutor($endpoint,username:$user,password:'wrong-password'),$space);
        expect(fn()=> $wrong->consume($key,$policy,1))->toThrow(BackendFailureException::class);
    } finally {
        $admin->request(['DEL',$space->key($key)]);
        $admin->request(['ACL','DELUSER',$user]);
    }
});
